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
        let var = |k: &str| std::env::var(k).ok().filter(|v| !v.trim().is_empty());
        let sink = match (
            var("STRATWRIGHT_TELEGRAM_TOKEN"),
            var("STRATWRIGHT_TELEGRAM_CHAT"),
        ) {
            (Some(token), Some(chat)) => Sink::Telegram {
                api: format!(
                    "{}/bot{token}",
                    api_base.unwrap_or("https://api.telegram.org")
                ),
                chat,
            },
            _ => Sink::DryRun,
        };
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
    }
}
