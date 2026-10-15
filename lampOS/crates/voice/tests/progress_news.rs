//! Progress news end to end on a real bus of the test's own (#752): the
//! tasks part says a change on `tasks/status`, the policy decides
//! `say_now` and acts, and the voice's task news offers one note to tell,
//! with the words fetched from a stand-in tasks socket. No model, no Harness,
//! no lamp: the policy's judge is a stand-in that answers at once.
use lamp_bus::{Bus, Publisher};
use lamp_msgs::{AgentState, Decision, Sign, TaskProgress, TaskStatus, Voice, VoiceState};
use lamp_policy::{
    decide::{Answer, Asked, Decider, Failed, Question},
    policy::{self, Options},
    progress,
};
use lamp_voice::task_news::{News, TaskNews, progress_on};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    io::{BufRead, BufReader, Write},
    os::unix::net::UnixListener,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

const STORE: &str = "0123456789abcdef0123456789abcdef";
const WAIT: Duration = Duration::from_secs(5);
const ABOUT: &str = "Fixed the tokenizer's end index / all 118 tests pass";

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// A place of the test's own: a bus, a tasks socket that answers as
/// `lamp-tasks serve --progress` would, and a file of what was told.
struct Place {
    root: PathBuf,
    bus: Bus,
    told: PathBuf,
    /// Every operation the tasks socket was asked.
    asked: Arc<Mutex<Vec<String>>>,
    status: Publisher,
    decisions: Publisher,
}

impl Place {
    fn new(name: &str) -> Self {
        let root = PathBuf::from(format!("/tmp/lvp-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("tasks")).unwrap();
        let bus = Bus::new(root.join("b")).unwrap().rescan_every(ms(20));
        let asked = Arc::new(Mutex::new(Vec::new()));
        serve_tasks(&root.join("tasks/request.sock"), asked.clone());
        Self {
            told: root.join("told"),
            status: bus
                .publisher_declared(TaskStatus::TOPIC, &TaskStatus::declaration(), "tasks")
                .unwrap(),
            decisions: bus
                .publisher_declared(Decision::TOPIC, &Decision::declaration(), "policy")
                .unwrap(),
            asked,
            root,
            bus,
        }
    }

    fn news(&self, bus: Option<&Bus>) -> TaskNews {
        TaskNews::start(&self.root.join("tasks"), self.told.clone(), bus).unwrap()
    }

    /// The tasks part says task 3 is at `changes`.
    fn work(&mut self, changes: u32) {
        let status = TaskStatus {
            store_id: STORE.into(),
            tasks: vec![TaskProgress {
                task: 3,
                engine: "claude".into(),
                state: AgentState::Working,
                working_s: Some(600),
                last_active_unix_ms: None,
                read_unix_ms: 1_792_022_712_345,
                changes,
                changed: changes > 0,
                new_share: 0.6,
                signs: vec![Sign::TestsPass, Sign::Fixed],
                signs_seen: vec![Sign::TestsPass, Sign::Fixed],
            }],
        };
        status.check().unwrap();
        self.status.publish_json(0, &status).unwrap();
    }

    /// A progress decision, as the policy publishes one.
    fn decide(&mut self, choice: &str, shadow: bool, task: &str) {
        let decision = Decision {
            about: "progress".into(),
            choice: choice.into(),
            probability: 0.8,
            answers: BTreeMap::new(),
            by: "stand-in".into(),
            took_ms: 1,
            shadow,
            request: None,
            task: Some(task.into()),
            arrival: None,
        };
        self.decisions.publish_json(0, &decision).unwrap();
    }

    fn asked(&self, op: &str) -> usize {
        self.asked
            .lock()
            .unwrap()
            .iter()
            .filter(|o| *o == op)
            .count()
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// The tasks part's request socket: no settled news, and task 3 at work
/// with its progress line.
fn serve_tasks(socket: &Path, asked: Arc<Mutex<Vec<String>>>) {
    let listener = UnixListener::bind(socket).unwrap();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else {
                return;
            };
            let mut line = String::new();
            if BufReader::new(&stream).read_line(&mut line).is_err() {
                continue;
            }
            let request: Value = serde_json::from_str(&line).unwrap();
            let op = request["op"].as_str().unwrap_or_default().to_owned();
            asked.lock().unwrap().push(op.clone());
            let base = json!({"ok":true,"store_id":STORE,"revision":7,"completion":"unverified"});
            let mut answer = base.clone();
            match (op.as_str(), request["id"].as_u64()) {
                ("list", _) => {
                    answer["items"] = json!([]);
                    answer["next_after_id"] = Value::Null;
                }
                ("get_progress", Some(3)) => {
                    answer["id"] = json!(3);
                    answer["progress"] = json!({"engine":"claude","state":"working","about":ABOUT,
                        "changes":1,"signs_seen":["tests_pass","fixed"],"last_active_unix_ms":null,"read_unix_ms":0});
                }
                ("get_task", Some(3)) => {
                    answer["text"] = json!("Fix the quoted string bug in the parser");
                    answer["target"] = json!({"engine":"claude"});
                }
                _ => answer = json!({"ok":false,"error":"not_found"}),
            }
            let _ = writeln!(stream, "{answer}");
        }
    });
}

/// The news offered within `time`, if any.
fn offered(news: &mut TaskNews, time: Duration) -> Option<News> {
    let until = Instant::now() + time;
    while Instant::now() < until {
        if let Some(waiting) = news.waiting() {
            return Some(waiting.clone());
        }
        thread::sleep(ms(10));
    }
    None
}

/// The policy's judge: yes to everything.
struct Yes;
impl Decider for Yes {
    fn ask(
        &mut self,
        _: &str,
        questions: &[(String, Question)],
        _: Duration,
    ) -> Result<Asked, Failed> {
        Ok(Asked {
            answers: questions
                .iter()
                .map(|(name, _)| {
                    let yes = if name == "too_much" { 0.0 } else { 1.0 };
                    (name.clone(), Answer::Noul(yes))
                })
                .collect(),
            model: "stand-in".into(),
            took: Duration::ZERO,
            usage: None,
            connection: None,
        })
    }
    fn name(&self) -> &str {
        "stand-in"
    }
}

#[test]
fn a_change_then_a_say_now_from_the_acting_policy_then_one_note_to_tell() {
    let mut place = Place::new("chain");
    let mut news = place.news(Some(&place.bus));
    // The policy, acting for progress, with a judge that says yes.
    let stop = Arc::new(AtomicBool::new(false));
    let log_dir = place.root.join("log");
    let running = {
        let (bus, stop) = (place.bus.clone(), stop.clone());
        let options = Options {
            log_dir: log_dir.clone(),
            deadline: ms(900),
            pause: ms(300),
        };
        let progress = progress::Options {
            act: true,
            ..progress::Options::new(ms(900), None)
        };
        thread::spawn(move || {
            policy::run_with_progress(&bus, Yes, &options, &stop, &mut |_| {}, Yes, progress)
        })
    };
    let started = Instant::now();
    while !place
        .bus
        .subscribers(TaskStatus::TOPIC)
        .unwrap()
        .iter()
        .any(|listener| listener.socket.starts_with("policy.") && listener.listening)
    {
        assert!(started.elapsed() < WAIT, "the policy did not subscribe");
        thread::sleep(ms(5));
    }
    let mut voice = place
        .bus
        .publisher_declared(VoiceState::TOPIC, &VoiceState::declaration(), "voice")
        .unwrap();
    voice
        .publish_json(
            0,
            &VoiceState {
                state: Voice::Resting,
            },
        )
        .unwrap();
    // What the work said before is where judging begins; then a change.
    place.work(0);
    thread::sleep(ms(200));
    place.work(1);
    let told = offered(&mut news, WAIT).expect("a note to tell");
    assert_eq!(told.key, format!("{STORE}:3:progress-1"));
    let note = &told.note;
    for part in [
        "Claude Code is still working on the task they gave it: \"Fix the quoted string bug in the parser\"",
        &format!("Its latest progress line: \"{ABOUT}\""),
        "Signs of a step forward in it: the tests pass, something was fixed.",
        "about 10 minutes",
        "No question at the end.)",
    ] {
        assert!(note.contains(part), "{part:?} not in {note}");
    }
    lamp_gemini::wire::encode_written_turn(note, None).unwrap();
    assert!(told.until.is_some());
    // Told once: taken, kept as told, and nothing more offered.
    assert_eq!(news.tell().map(|told| told.key), Some(told.key.clone()));
    assert!(offered(&mut news, ms(500)).is_none());
    let until = Instant::now() + WAIT;
    while !fs::read_to_string(&place.told).is_ok_and(|kept| kept.contains(&told.key)) {
        assert!(Instant::now() < until, "the told key was not kept");
        thread::sleep(ms(20));
    }
    assert_eq!(place.asked("get_progress"), 1);
    stop.store(true, Ordering::Relaxed);
    running.join().unwrap().unwrap();
}

#[test]
fn stale_shadow_other_store_and_older_change_decisions_are_let_go() {
    let mut place = Place::new("dropped");
    let mut news = place.news(Some(&place.bus));
    place.work(2);
    thread::sleep(ms(100));
    // In shadow, a wait, another store, an older change, no task: let go.
    place.decide("say_now", true, &format!("{STORE}:3:2"));
    place.decide("wait", false, &format!("{STORE}:3:2"));
    place.decide("say_now", false, &format!("{}:3:2", "f".repeat(32)));
    place.decide("say_now", false, &format!("{STORE}:3:1"));
    place.decide("say_now", false, "");
    assert!(offered(&mut news, ms(600)).is_none());
    assert_eq!(place.asked("get_progress"), 0);
    // The newest change, acting: taken (the reader was listening all along).
    place.decide("say_now", false, &format!("{STORE}:3:2"));
    let told = offered(&mut news, WAIT).expect("the newest change");
    assert_eq!(told.key, format!("{STORE}:3:progress-2"));
    assert_eq!(place.asked("get_progress"), 1);
}

#[test]
fn without_the_switch_nothing_is_subscribed_asked_or_kept() {
    // Only `on` turns it on.
    for value in [
        None,
        Some(""),
        Some("off"),
        Some("1"),
        Some("true"),
        Some("ON"),
    ] {
        assert!(!progress_on(value), "{value:?}");
    }
    assert!(progress_on(Some("on")));
    let mut place = Place::new("off");
    let mut news = place.news(None);
    place.work(1);
    place.decide("say_now", false, &format!("{STORE}:3:1"));
    assert!(offered(&mut news, ms(600)).is_none());
    // No socket of the voice's on either topic, nothing but the settled
    // news' own reads on the tasks socket, and no file of what was told.
    for topic in [Decision::TOPIC, TaskStatus::TOPIC] {
        assert!(
            place
                .bus
                .subscribers(topic)
                .unwrap_or_default()
                .iter()
                .all(|listener| !listener.socket.starts_with("voice.")),
            "{topic}"
        );
    }
    let asked = place.asked.lock().unwrap().clone();
    assert!(asked.iter().all(|op| op == "list"), "{asked:?}");
    assert!(!place.told.exists());
}
