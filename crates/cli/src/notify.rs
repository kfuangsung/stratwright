//! Operator notifications: halts, warnings, start and stop.
//!
//! Every notification is appended to `<journal>.notify.log`. Nothing leaves
//! the machine unless *both* `STRATWRIGHT_TELEGRAM_TOKEN` and
//! `STRATWRIGHT_TELEGRAM_CHAT` are set: until then the log says `dry-run`.
//! Only these two variables are read; no other bot's settings are.
//!
//! A storm cannot spam: the same text is sent at most once per 10 minutes,
//! and at most 30 messages per hour (the rest are logged as `suppressed`).

use std::{
    collections::BTreeMap,
    fmt,
    io::Write as _,
    path::PathBuf,
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};

const SAME_TEXT_EVERY: Duration = Duration::from_secs(600);
const PER_HOUR: usize = 30;

enum Sink {
    DryRun,
    /// `api` is the Bot API base with the token in it: secret.
    Telegram {
        api: String,
        chat: String,
    },
}

impl fmt::Debug for Sink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DryRun => f.write_str("DryRun"),
            Self::Telegram { .. } => f.write_str("Telegram { .. }"),
        }
    }
}

/// Telegram when both the token and the chat are set and not blank, else
/// a dry run.
fn sink(token: Option<String>, chat: Option<String>, api_base: Option<&str>) -> Sink {
    let set = |v: Option<String>| v.filter(|v| !v.trim().is_empty());
    match (set(token), set(chat)) {
        (Some(token), Some(chat)) => Sink::Telegram {
            api: format!(
                "{}/bot{token}",
                api_base.unwrap_or("https://api.telegram.org")
            ),
            chat,
        },
        _ => Sink::DryRun,
    }
}

#[derive(Debug)]
pub struct Notifier {
    sink: Sink,
    log: PathBuf,
    /// Text → when it was last sent.
    last: Mutex<BTreeMap<String, Instant>>,
    /// Send times in the last hour.
    window: Mutex<Vec<Instant>>,
}

static NOTIFIER: OnceLock<Notifier> = OnceLock::new();

/// What happened to one notification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    DryRun,
    Sent,
    Suppressed,
}

impl Notifier {
    /// From the environment; `api_base` overrides Telegram's for tests.
    pub fn from_env(log: PathBuf, api_base: Option<&str>) -> Self {
        let var = |k: &str| std::env::var(k).ok();
        let sink = sink(
            var("STRATWRIGHT_TELEGRAM_TOKEN"),
            var("STRATWRIGHT_TELEGRAM_CHAT"),
            api_base,
        );
        Self {
            sink,
            log,
            last: Mutex::new(BTreeMap::new()),
            window: Mutex::new(Vec::new()),
        }
    }

    pub fn is_dry_run(&self) -> bool {
        matches!(self.sink, Sink::DryRun)
    }

    /// Whether `text` may go out now, recording it if so.
    fn admit(&self, text: &str, now: Instant) -> bool {
        let mut last = self.last.lock().expect("notify lock");
        if last
            .get(text)
            .is_some_and(|t| now.duration_since(*t) < SAME_TEXT_EVERY)
        {
            return false;
        }
        let mut w = self.window.lock().expect("notify lock");
        w.retain(|t| now.duration_since(*t) < Duration::from_secs(3600));
        if w.len() >= PER_HOUR {
            return false;
        }
        w.push(now);
        last.insert(text.to_owned(), now);
        true
    }

    fn append(&self, tag: &str, text: &str) {
        if let Ok(mut f) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log)
        {
            #[allow(clippy::disallowed_methods)] // a log line's wall time
            let now = jiff::Timestamp::now();
            let _ = writeln!(f, "{now} [{tag}] {text}");
        }
    }

    /// Notifies, or logs why not. Sending happens on a spawned task when a
    /// tokio runtime is running, else not at all (logged as dry-run).
    pub fn notify(&'static self, text: &str) -> Outcome {
        if !self.admit(text, Instant::now()) {
            self.append("suppressed", text);
            return Outcome::Suppressed;
        }
        let Sink::Telegram { api, chat } = &self.sink else {
            self.append("dry-run", text);
            return Outcome::DryRun;
        };
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            self.append("dry-run", text);
            return Outcome::DryRun;
        };
        let (url, chat, body) = (format!("{api}/sendMessage"), chat.clone(), text.to_owned());
        rt.spawn(async move { self.post(url, chat, body).await });
        Outcome::Sent
    }

    /// As [`Notifier::notify`], but waits for the send (at most 10 s): for
    /// the last message before the runtime shuts down.
    pub async fn notify_wait(&'static self, text: &str) -> Outcome {
        if !self.admit(text, Instant::now()) {
            self.append("suppressed", text);
            return Outcome::Suppressed;
        }
        let Sink::Telegram { api, chat } = &self.sink else {
            self.append("dry-run", text);
            return Outcome::DryRun;
        };
        self.post(format!("{api}/sendMessage"), chat.clone(), text.to_owned())
            .await;
        Outcome::Sent
    }

    async fn post(&self, url: String, chat: String, body: String) {
        let res = reqwest::Client::new()
            .post(url)
            .timeout(Duration::from_secs(10))
            .json(&serde_json::json!({ "chat_id": chat, "text": body }))
            .send()
            .await;
        match res {
            Ok(r) if r.status().is_success() => self.append("sent", &body),
            // The error text may hold the URL, and the URL the token.
            Ok(r) => self.append(&format!("failed {}", r.status().as_u16()), &body),
            Err(_) => self.append("failed (transport)", &body),
        }
    }
}

/// Installs the process notifier (once; later calls keep the first).
pub fn init(log: PathBuf) -> &'static Notifier {
    NOTIFIER.get_or_init(|| Notifier::from_env(log, None))
}

/// Notifies and waits for the send, through the process notifier.
pub async fn notify_wait(text: &str) {
    if let Some(n) = NOTIFIER.get() {
        n.notify_wait(text).await;
    }
}

/// Notifies through the process notifier, if one is installed.
pub fn notify(text: &str) {
    if let Some(n) = NOTIFIER.get() {
        n.notify(text);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn leak(n: Notifier) -> &'static Notifier {
        Box::leak(Box::new(n))
    }

    #[test]
    fn without_both_settings_it_only_logs() {
        let dir = tempfile::tempdir().unwrap();
        let n = leak(Notifier {
            sink: Sink::DryRun,
            log: dir.path().join("n.log"),
            last: Mutex::default(),
            window: Mutex::default(),
        });
        assert!(n.is_dry_run());
        assert_eq!(n.notify("halted: test"), Outcome::DryRun);
        assert_eq!(
            n.notify("halted: test"),
            Outcome::Suppressed,
            "same text within 10 min"
        );
        let log = std::fs::read_to_string(dir.path().join("n.log")).unwrap();
        assert!(log.contains("[dry-run] halted: test"), "{log}");
        assert!(log.contains("[suppressed] halted: test"), "{log}");
    }

    #[test]
    fn at_most_thirty_an_hour() {
        let dir = tempfile::tempdir().unwrap();
        let n = leak(Notifier {
            sink: Sink::DryRun,
            log: dir.path().join("n.log"),
            last: Mutex::default(),
            window: Mutex::default(),
        });
        let out: Vec<Outcome> = (0..35).map(|i| n.notify(&format!("m{i}"))).collect();
        assert_eq!(out.iter().filter(|o| **o == Outcome::DryRun).count(), 30);
        assert_eq!(out.iter().filter(|o| **o == Outcome::Suppressed).count(), 5);
    }

    fn dry(dir: &std::path::Path) -> &'static Notifier {
        leak(Notifier {
            sink: Sink::DryRun,
            log: dir.join("n.log"),
            last: Mutex::default(),
            window: Mutex::default(),
        })
    }

    #[test]
    fn it_posts_only_with_a_token_and_a_chat() {
        let s = |t: Option<&str>, c: Option<&str>, base| {
            sink(t.map(str::to_owned), c.map(str::to_owned), base)
        };
        let Sink::Telegram { api, chat } = s(Some("T"), Some("42"), Some("http://x")) else {
            panic!()
        };
        assert_eq!((api.as_str(), chat.as_str()), ("http://x/botT", "42"));
        let Sink::Telegram { api, .. } = s(Some("T"), Some("42"), None) else {
            panic!()
        };
        assert_eq!(api, "https://api.telegram.org/botT");
        for (t, c) in [
            (Some("T"), None),
            (None, Some("42")),
            (Some(" "), Some("42")),
            (Some("T"), Some("")),
        ] {
            assert!(matches!(s(t, c, None), Sink::DryRun), "{t:?} {c:?}");
        }
        assert_eq!(format!("{:?}", Sink::DryRun), "DryRun");
    }

    #[test]
    fn the_same_text_waits_ten_minutes_and_the_hour_rolls() {
        let dir = tempfile::tempdir().unwrap();
        let t0 = Instant::now();
        let at = |s: u64| t0 + Duration::from_secs(s);
        let n = dry(dir.path());
        assert!(n.admit("a", t0));
        assert!(!n.admit("a", at(599)));
        assert!(n.admit("a", at(600)), "ten minutes on");
        let n = dry(dir.path());
        assert!((0..30).all(|i| n.admit(&format!("m{i}"), t0)));
        assert!(!n.admit("late", at(3599)));
        assert!(n.admit("late", at(3600)), "an hour on, the window is empty");
    }

    #[tokio::test]
    async fn waiting_sends_are_suppressed_alike_and_failures_logged() {
        use axum::{Router, http::StatusCode, routing::post};
        let dir = tempfile::tempdir().unwrap();
        let n = dry(dir.path());
        assert_eq!(n.notify_wait("x").await, Outcome::DryRun);
        assert_eq!(n.notify_wait("x").await, Outcome::Suppressed);
        // A bot API that refuses: logged with its status, never the URL.
        let app = Router::new().route(
            "/botTOKEN/sendMessage",
            post(|| async { StatusCode::INTERNAL_SERVER_ERROR }),
        );
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
        let n = leak(Notifier {
            sink: Sink::Telegram {
                api: format!("http://{addr}/botTOKEN"),
                chat: "42".into(),
            },
            log: dir.path().join("t.log"),
            last: Mutex::default(),
            window: Mutex::default(),
        });
        assert_eq!(n.notify_wait("halted").await, Outcome::Sent);
        let log = std::fs::read_to_string(dir.path().join("t.log")).unwrap();
        assert!(log.contains("[failed 500] halted"), "{log}");
        assert!(!log.contains("TOKEN"), "{log}");
    }

    /// The process notifier: nothing before it is installed, then the
    /// first one installed, through `notify` and `notify_wait`. (The only
    /// test that installs it.)
    #[tokio::test]
    async fn the_process_notifier_is_the_first_installed() {
        // With a real bot configured here, this would post to it.
        let set = |k: &str| std::env::var(k).is_ok_and(|v| !v.trim().is_empty());
        if set("STRATWRIGHT_TELEGRAM_TOKEN") && set("STRATWRIGHT_TELEGRAM_CHAT") {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        notify("before");
        notify_wait("before").await;
        let n = init(dir.path().join("p.log"));
        assert!(n.is_dry_run());
        let again = init(dir.path().join("other.log"));
        assert!(std::ptr::eq(n, again), "later calls keep the first");
        notify("one");
        notify_wait("two").await;
        let log = std::fs::read_to_string(dir.path().join("p.log")).unwrap();
        let tags: Vec<&str> = log.lines().map(|l| l.split_once(' ').unwrap().1).collect();
        assert_eq!(tags, ["[dry-run] one", "[dry-run] two"], "{log}");
        assert!(!log.contains("before"), "{log}");
        assert!(!dir.path().join("other.log").exists());
    }

    #[test]
    fn the_token_never_shows_in_debug() {
        let s = Sink::Telegram {
            api: "https://x/botSECRET123".into(),
            chat: "1".into(),
        };
        assert!(!format!("{s:?}").contains("SECRET"));
    }

    #[tokio::test]
    async fn with_both_settings_it_posts_to_the_bot_api() {
        use axum::{Json, Router, routing::post};
        let got = std::sync::Arc::new(Mutex::new(Vec::<serde_json::Value>::new()));
        let app = {
            let got = got.clone();
            Router::new().route(
                "/botTOKEN/sendMessage",
                post(move |Json(v): Json<serde_json::Value>| {
                    let got = got.clone();
                    async move {
                        got.lock().unwrap().push(v);
                        Json(serde_json::json!({"ok": true}))
                    }
                }),
            )
        };
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
        let dir = tempfile::tempdir().unwrap();
        let n = leak(Notifier {
            sink: Sink::Telegram {
                api: format!("http://{addr}/botTOKEN"),
                chat: "42".into(),
            },
            log: dir.path().join("n.log"),
            last: Mutex::default(),
            window: Mutex::default(),
        });
        assert!(!n.is_dry_run());
        assert_eq!(n.notify("kill switch"), Outcome::Sent);
        for _ in 0..50 {
            if !got.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let v = got.lock().unwrap().clone();
        assert_eq!(
            v,
            vec![serde_json::json!({"chat_id": "42", "text": "kill switch"})]
        );
        // The log line follows the reply.
        let log = dir.path().join("n.log");
        for _ in 0..50 {
            if std::fs::read_to_string(&log).is_ok_and(|l| l.contains("[sent] kill switch")) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("{:?}", std::fs::read_to_string(&log));
    }
}
