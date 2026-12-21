//! Session events from a mock Alpaca clock and calendar: an Open carries
//! the session's scheduled open as well as its close. At the open itself
//! that is the open the clock gave while the market was shut; started
//! mid-session, today's calendar says it, and if the calendar cannot be
//! read the Open still comes, without it.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Router,
    extract::State,
    http::{StatusCode, Uri},
    response::{IntoResponse, Response},
};
use rust_decimal_macros::dec;
use serde_json::json;
use stratwright_alpaca::{
    AdapterConfig, AlpacaVenue, CLOCK_WARN_AFTER, Credentials, PaperGuard, SessionClock,
};
use stratwright_core::{
    EventKind, Instruments, LogLevel, Money, SessionEvent, SessionPhase, Timestamp,
};
use stratwright_live::{LiveConfig, channels};
use tokio::sync::mpsc;

#[derive(Debug, Default)]
struct Mock {
    /// Clock replies, in turn; the last one repeats.
    clocks: Vec<(bool, jiff::Timestamp, jiff::Timestamp)>,
    /// The clock's own time, else now.
    stamp: Option<jiff::Timestamp>,
    served: usize,
    /// The calendar fails.
    no_calendar: bool,
    /// The clock fails.
    no_clock: bool,
    /// Each calendar request's query.
    calendar: Vec<String>,
}

type Shared = Arc<Mutex<Mock>>;

async fn handler(State(m): State<Shared>, uri: Uri) -> Response {
    let ok = |v| (StatusCode::OK, axum::Json(v)).into_response();
    let mut m = m.lock().unwrap();
    match uri.path() {
        "/v2/account" => ok(json!({
            "id": "11111111-1111-4111-8111-111111111111",
            "account_number": "PA0MOCK",
            "status": "ACTIVE",
            "cash": "50000",
            "equity": "50000"
        })),
        "/v2/clock" if m.no_clock => (
            StatusCode::SERVICE_UNAVAILABLE,
            axum::Json(json!({"message": "clock down"})),
        )
            .into_response(),
        "/v2/clock" => {
            let i = m.served.min(m.clocks.len() - 1);
            m.served += 1;
            let (is_open, next_open, next_close) = m.clocks[i];
            #[allow(clippy::disallowed_methods)] // a mock venue's clock
            let now = m.stamp.unwrap_or_else(jiff::Timestamp::now);
            ok(json!({"timestamp": now.to_string(), "is_open": is_open,
                      "next_open": next_open.to_string(), "next_close": next_close.to_string()}))
        }
        "/v2/calendar" => {
            let q = uri.query().unwrap_or("").to_owned();
            m.calendar.push(q.clone());
            if m.no_calendar {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    axum::Json(json!({"message": "down"})),
                )
                    .into_response();
            }
            let date: jiff::civil::Date = q
                .split('&')
                .find_map(|kv| kv.strip_prefix("start="))
                .unwrap_or("")
                .parse()
                .unwrap();
            // The day before too, first: only the date asked for counts.
            let before = date.yesterday().unwrap();
            ok(
                json!([{"date": before.to_string(), "open": "10:00", "close": "16:00"},
                      {"date": date.to_string(), "open": "09:30", "close": "16:00"}]),
            )
        }
        p => (StatusCode::NOT_FOUND, axum::Json(json!({"message": p}))).into_response(),
    }
}

/// The sessions loop against `mock`, until an Open (or 5 s): every session
/// event it sent, and the mock as it ended.
async fn sessions(mock: Mock) -> (Vec<SessionEvent>, Shared) {
    let (seen, mock, _) = run_sessions(mock, |seen, _| {
        seen.iter().any(|s| s.phase == SessionPhase::Open)
    })
    .await;
    (seen, mock)
}

/// The sessions loop against `mock` until `done` (or 5 s): every session
/// event it sent, the mock as it ended, and what the adapter last made of
/// the clock.
async fn run_sessions(
    mock: Mock,
    done: impl Fn(&[SessionEvent], &SessionClock) -> bool,
) -> (Vec<SessionEvent>, Shared, SessionClock) {
    run_sessions_with(mock, |_| {}, done).await
}

/// [`run_sessions`], with the adapter set up by `setup` first.
async fn run_sessions_with(
    mock: Mock,
    setup: impl FnOnce(&AlpacaVenue),
    done: impl Fn(&[SessionEvent], &SessionClock) -> bool,
) -> (Vec<SessionEvent>, Shared, SessionClock) {
    let mock: Shared = Arc::new(Mutex::new(mock));
    let app = Router::new().fallback(handler).with_state(mock.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let (tx, _rx) = mpsc::unbounded_channel();
    let (h, mut inputs) = channels(&LiveConfig::new(
        0,
        std::env::temp_dir().join("unused.jsonl"),
    ));
    let cfg = AdapterConfig {
        guard: PaperGuard {
            max_order_notional: Money(dec!(1000)),
            blocked: Default::default(),
        },
        stock_feed: alpacars::data::enums::DataFeed::Iex,
        trading_url: Some(url.clone()),
        trading_stream_url: None,
        data_stream_url: None,
        market_data: false,
        data_url: Some(url),
        bar_adjustment: None,
    };
    let v = AlpacaVenue::connect_paper(
        Credentials::new("PKMOCKMOCKMOCK", "mock-secret"),
        cfg,
        Instruments::new(),
        tx,
        h.market.clone(),
    )
    .await
    .unwrap();
    setup(&v);
    let task = v.spawn_sessions();
    let mut seen = vec![];
    for _ in 0..500 {
        seen.extend(inputs.drain_market().into_iter().filter_map(|k| match k {
            EventKind::Session(s) => Some(s),
            _ => None,
        }));
        if done(&seen, &v.session_clock()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    task.abort();
    (seen, mock, v.session_clock())
}

fn now() -> jiff::Timestamp {
    #[allow(clippy::disallowed_methods)] // the test's clock, as the mock's
    let t = jiff::Timestamp::now();
    // Whole seconds, so it reads back exactly.
    jiff::Timestamp::from_second(t.as_second()).unwrap()
}

fn ts(t: jiff::Timestamp) -> Timestamp {
    Timestamp::from_jiff(t).unwrap()
}

fn hours(h: i64) -> jiff::SignedDuration {
    jiff::SignedDuration::from_hours(h)
}

/// 09:30 in New York on `at`'s New York date, and that date.
fn open_on(at: jiff::Timestamp) -> (Timestamp, String) {
    let ny = jiff::tz::TimeZone::get("America/New_York").unwrap();
    let today = ny.to_datetime(at).date();
    let open = ny
        .to_timestamp(today.to_datetime(jiff::civil::time(9, 30, 0, 0)))
        .unwrap();
    (ts(open), today.to_string())
}

#[tokio::test]
async fn started_mid_session_the_open_comes_at_once_with_todays_scheduled_open() {
    // 02:00 UTC: still the day before in New York, whose open it is.
    let stamp: jiff::Timestamp = "2026-12-18T02:00:00Z".parse().unwrap();
    let t = now();
    let (seen, mock) = sessions(Mock {
        clocks: vec![(true, t + hours(20), t + hours(3))],
        stamp: Some(stamp),
        ..Mock::default()
    })
    .await;
    let (open, today) = open_on(stamp);
    assert_eq!(today, "2026-12-17");
    assert_eq!(
        seen,
        [SessionEvent {
            phase: SessionPhase::Open,
            closes_at: Some(ts(t + hours(3))),
            opens_at: Some(open),
        }]
    );
    let asked = &mock.lock().unwrap().calendar;
    assert_eq!(asked.len(), 1);
    assert!(
        asked[0].contains(&format!("start={today}")) && asked[0].contains(&format!("end={today}")),
        "{asked:?}"
    );
}

#[tokio::test]
async fn started_mid_session_without_a_calendar_the_open_still_comes() {
    let t = now();
    let (seen, mock) = sessions(Mock {
        clocks: vec![(true, t + hours(20), t + hours(3))],
        no_calendar: true,
        ..Mock::default()
    })
    .await;
    assert_eq!(
        seen,
        [SessionEvent {
            phase: SessionPhase::Open,
            closes_at: Some(ts(t + hours(3))),
            opens_at: None,
        }]
    );
    assert_eq!(mock.lock().unwrap().calendar.len(), 1);
}

#[tokio::test]
async fn at_the_open_it_is_the_open_the_clock_gave_while_shut() {
    let t = now();
    let open = t + jiff::SignedDuration::from_secs(1);
    let (seen, mock) = sessions(Mock {
        clocks: vec![
            (false, open, t + hours(3)),
            (true, open + hours(24), t + hours(3)),
        ],
        ..Mock::default()
    })
    .await;
    assert_eq!(
        seen,
        [
            SessionEvent::new(SessionPhase::PreOpen),
            SessionEvent {
                phase: SessionPhase::Open,
                closes_at: Some(ts(t + hours(3))),
                opens_at: Some(ts(open)),
            }
        ]
    );
    assert!(
        mock.lock().unwrap().calendar.is_empty(),
        "no calendar needed"
    );
}

/// A close within the hour is slept to, then announced.
#[tokio::test]
async fn a_close_within_the_hour_is_announced_when_it_comes() {
    let t = now();
    let close = t + jiff::SignedDuration::from_secs(1);
    let (seen, _, _) = run_sessions(
        Mock {
            clocks: vec![(true, t + hours(20), close)],
            ..Mock::default()
        },
        |seen, _| seen.iter().any(|s| s.phase == SessionPhase::Close),
    )
    .await;
    let phases: Vec<SessionPhase> = seen.iter().map(|s| s.phase).collect();
    assert_eq!(phases, [SessionPhase::Open, SessionPhase::Close]);
}

/// An open the clock gave long ago (the clock unread since) is not this
/// session's: today's calendar is.
#[tokio::test]
async fn an_open_the_clock_gave_long_ago_is_not_this_sessions() {
    let t = now();
    let stale = t - hours(72);
    let (seen, mock) = sessions(Mock {
        clocks: vec![
            (false, stale, t + hours(3)),
            (true, t + hours(20), t + hours(3)),
        ],
        ..Mock::default()
    })
    .await;
    let open = seen.iter().find(|s| s.phase == SessionPhase::Open).unwrap();
    assert_eq!(open.opens_at, Some(open_on(now()).0));
    assert_eq!(mock.lock().unwrap().calendar.len(), 1);
}

/// What the clock said, for a status page: open with its close, or shut
/// with its next open, and when it was read.
#[tokio::test]
async fn the_session_clock_says_what_alpaca_said_and_when() {
    let t = now();
    let before = ts(now());
    let (_, _, c) = run_sessions(
        Mock {
            clocks: vec![(false, t + hours(5), t + hours(12))],
            ..Mock::default()
        },
        |_, c| c.clock_at.is_some(),
    )
    .await;
    assert!(!c.open);
    assert_eq!(
        (c.closes_at, c.next_open, c.failing_since),
        (None, Some(ts(t + hours(5))), None)
    );
    assert!(
        c.clock_at.unwrap() >= before,
        "this machine's time of the read"
    );
    let (_, _, c) = run_sessions(
        Mock {
            clocks: vec![(true, t + hours(20), t + hours(3))],
            ..Mock::default()
        },
        |_, c| c.clock_at.is_some(),
    )
    .await;
    assert!(c.open);
    assert_eq!(
        (c.closes_at, c.next_open),
        (Some(ts(t + hours(3))), Some(ts(t + hours(20))))
    );
}

/// A clock that cannot be read announces nothing, and says since when.
#[tokio::test]
async fn an_unreadable_clock_announces_nothing_and_says_since_when() {
    let before = ts(now());
    let (seen, mock, c) = run_sessions(
        Mock {
            clocks: vec![(true, now(), now())],
            no_clock: true,
            ..Mock::default()
        },
        |_, c| c.failing_since.is_some(),
    )
    .await;
    assert!(seen.is_empty());
    assert_eq!(mock.lock().unwrap().served, 0);
    assert_eq!((c.open, c.clock_at, c.next_open), (false, None, None));
    assert!(c.failing_since.unwrap() >= before);
}

/// The warning goes to the operator's note hook.
#[tokio::test]
async fn a_clock_failing_past_the_limit_warns_the_operator() {
    let notes: Arc<Mutex<Vec<(LogLevel, String)>>> = Arc::default();
    let sink = notes.clone();
    let (_, _, c) = run_sessions_with(
        Mock {
            clocks: vec![(true, now(), now())],
            no_clock: true,
            ..Mock::default()
        },
        move |v| {
            v.warn_clock_after(Duration::ZERO);
            v.on_note(Box::new(move |level, msg| {
                sink.lock().unwrap().push((level, msg.to_owned()));
            }));
        },
        |_, c| c.failing_since.is_some(),
    )
    .await;
    assert!(c.failing_since.is_some());
    let notes = notes.lock().unwrap();
    assert_eq!(notes.len(), 1, "{notes:?}");
    assert_eq!(notes[0].0, LogLevel::Warn);
    assert!(
        notes[0]
            .1
            .starts_with("Alpaca's clock has not been read for 0 minutes ("),
        "{notes:?}"
    );
    assert!(notes[0].1.contains("clock down"), "{notes:?}");
}

fn at(mins: u64) -> Timestamp {
    Timestamp::from_secs(1_800_000_000).saturating_add(Duration::from_secs(mins * 60))
}

/// Failures warn once, when they have lasted ten minutes, and keep what
/// the clock said before; the next read says so, and starts afresh.
#[test]
fn a_clock_failing_for_ten_minutes_warns_once_and_its_return_is_noted() {
    let mut c = SessionClock::default();
    assert_eq!(c.read(at(0), false, at(60), at(70)), None);
    let read = c.clone();
    assert_eq!(
        (read.open, read.closes_at, read.next_open, read.clock_at),
        (false, None, Some(at(60)), Some(at(0)))
    );
    for m in [1, 5, 10] {
        assert_eq!(c.failed(at(m), "503"), None, "{m} min");
    }
    assert_eq!(c.failing_since, Some(at(1)));
    assert_eq!(c.clock_at, Some(at(0)), "what it said before stays");
    assert_eq!(c.next_open, Some(at(60)));
    assert_eq!(CLOCK_WARN_AFTER, Duration::from_secs(600));
    assert_eq!(
        c.failed(at(11), "503 Service Unavailable"),
        Some((
            LogLevel::Warn,
            "Alpaca's clock has not been read for 10 minutes (503 Service Unavailable): no \
             session events until it is"
                .into()
        ))
    );
    assert_eq!(c.failed(at(12), "503"), None, "once");
    assert_eq!(c.failed(at(50), "503"), None);
    assert_eq!(
        c.read(at(61), true, at(1500), at(450)),
        Some((
            LogLevel::Info,
            "Alpaca's clock reads again, after 60 minutes".into()
        ))
    );
    assert_eq!(
        (
            c.open,
            c.closes_at,
            c.next_open,
            c.clock_at,
            c.failing_since
        ),
        (true, Some(at(450)), Some(at(1500)), Some(at(61)), None)
    );
    // Short failures, then a read: nothing to say either time.
    assert_eq!(c.failed(at(62), "503"), None);
    assert_eq!(c.read(at(63), true, at(1500), at(450)), None);
    // And a new long failure warns again.
    assert_eq!(c.failed(at(64), "503"), None);
    assert!(c.failed(at(74), "503").is_some(), "ten minutes exactly");

    // Another limit, kept across reads.
    let mut c = SessionClock::default().warn_after(Duration::from_secs(120));
    assert_eq!(c.failed(at(0), "503"), None);
    assert!(c.failed(at(2), "503").is_some());
    c.read(at(3), false, at(60), at(70));
    assert_eq!(c.failed(at(4), "503"), None);
    assert!(c.failed(at(6), "503").is_some(), "still two minutes");
}
