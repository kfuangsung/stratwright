//! The order-report stream's life against a mock: credentials it refuses
//! stop the adapter (the fatal hook, once, and no retry); a session that
//! ends cleanly is resumed a second later; failures are retried after
//! doubling waits. Each (re)connect is followed, two seconds in, by the
//! catch-up on open orders, so a cycle is two seconds plus the wait.

use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use axum::{
    Router,
    extract::{
        State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::get,
};
use rust_decimal_macros::dec;
use serde_json::json;
use stratwright_alpaca::{AdapterConfig, AlpacaVenue, Credentials, PaperGuard};
use stratwright_core::{Instrument, InstrumentId, Instruments, Money};
use stratwright_live::{LiveConfig, channels};
use tokio::sync::mpsc;

#[derive(Debug, Clone, Copy)]
enum Mode {
    /// Answers the login with "unauthorized".
    Refuse,
    /// Takes the login, then closes the session cleanly.
    Close,
    /// Fails the upgrade with a 503.
    Fail,
}

#[derive(Debug)]
struct Ex {
    mode: Mode,
    connects: Vec<Instant>,
}

type Shared = Arc<Mutex<Ex>>;

async fn rest(uri: Uri) -> Response {
    let body = match uri.path() {
        "/v2/account" => json!({
            "id": "11111111-1111-4111-8111-111111111111",
            "account_number": "PA0MOCK",
            "status": "ACTIVE",
            "cash": "100000",
            "equity": "100000"
        }),
        _ => json!([]),
    };
    (StatusCode::OK, axum::Json(body)).into_response()
}

async fn stream(State(ex): State<Shared>, ws: WebSocketUpgrade) -> Response {
    let mode = {
        let mut ex = ex.lock().unwrap();
        ex.connects.push(Instant::now());
        ex.mode
    };
    match mode {
        Mode::Fail => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        _ => ws.on_upgrade(move |s| session(mode, s)),
    }
}

async fn session(mode: Mode, mut s: WebSocket) {
    let Some(Ok(_auth)) = s.recv().await else {
        return;
    };
    let status = match mode {
        Mode::Refuse => "unauthorized",
        _ => "authorized",
    };
    let msg =
        json!({"stream": "authorization", "data": {"status": status, "action": "authenticate"}});
    if s.send(Message::Text(msg.to_string().into())).await.is_err() {
        return;
    }
    if let Mode::Close = mode {
        let _ = s.recv().await; // listen
        let _ = s.send(Message::Close(None)).await;
    }
    // Refused: hold the socket until the client leaves.
    while let Some(Ok(_)) = s.recv().await {}
}

struct Rig {
    ex: Shared,
    fatal: Arc<Mutex<Vec<String>>>,
    _venue: Arc<AlpacaVenue>,
    _tasks: Vec<tokio::task::JoinHandle<()>>,
}

async fn start(mode: Mode) -> Rig {
    let ex: Shared = Arc::new(Mutex::new(Ex {
        mode,
        connects: vec![],
    }));
    let app = Router::new()
        .route("/stream", get(stream))
        .fallback(rest)
        .with_state(ex.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });

    let mut instruments = Instruments::new();
    instruments.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    let (tx, _reports) = mpsc::unbounded_channel();
    let (h, _inputs) = channels(&LiveConfig::new(
        0,
        std::env::temp_dir().join("unused.jsonl"),
    ));
    let cfg = AdapterConfig {
        guard: PaperGuard {
            max_order_notional: Money(dec!(1_000)),
            blocked: Default::default(),
        },
        stock_feed: alpacars::data::enums::DataFeed::Iex,
        trading_url: Some(format!("http://{addr}")),
        trading_stream_url: Some(format!("ws://{addr}/stream")),
        data_stream_url: None,
        market_data: false,
        data_url: None,
        bar_adjustment: None,
    };
    let venue = AlpacaVenue::connect_paper(
        Credentials::new("PKMOCKMOCKMOCK", "mock-secret"),
        cfg,
        instruments,
        tx,
        h.market.clone(),
    )
    .await
    .unwrap();
    let fatal: Arc<Mutex<Vec<String>>> = Arc::default();
    let f = fatal.clone();
    venue.on_fatal(Box::new(move |why| f.lock().unwrap().push(why)));
    let tasks = venue.spawn_order_reports();
    Rig {
        ex,
        fatal,
        _venue: venue,
        _tasks: tasks,
    }
}

impl Rig {
    /// Waits for the `n`th connection, then gives the gaps between them.
    async fn gaps(&self, n: usize) -> Vec<Duration> {
        tokio::time::timeout(Duration::from_secs(15), async {
            while self.ex.lock().unwrap().connects.len() < n {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no connection {n}"));
        let at = self.ex.lock().unwrap().connects.clone();
        at.windows(2).map(|w| w[1] - w[0]).collect()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refused_credentials_stop_the_adapter_without_a_retry() {
    let r = start(Mode::Refuse).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while r.fatal.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the fatal hook");
    // Past the first retry's second.
    tokio::time::sleep(Duration::from_millis(1600)).await;
    assert_eq!(
        *r.fatal.lock().unwrap(),
        ["trading stream refused the credentials"]
    );
    assert_eq!(r.ex.lock().unwrap().connects.len(), 1, "no retry");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_that_ends_cleanly_is_resumed_a_second_later() {
    let r = start(Mode::Close).await;
    let gaps = r.gaps(3).await;
    // Two seconds and a one-second wait, each time: the wait starts over.
    for g in &gaps {
        assert!(
            *g > Duration::from_millis(2800) && *g < Duration::from_millis(3500),
            "{gaps:?}"
        );
    }
    assert!(r.fatal.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failures_are_retried_after_doubling_waits() {
    let r = start(Mode::Fail).await;
    let gaps = r.gaps(3).await;
    // Two seconds and a wait of one, then two.
    assert!(
        gaps[0] > Duration::from_millis(2800) && gaps[0] < Duration::from_millis(3500),
        "{gaps:?}"
    );
    assert!(
        gaps[1] > Duration::from_millis(3700) && gaps[1] < Duration::from_millis(4500),
        "{gaps:?}"
    );
    assert!(r.fatal.lock().unwrap().is_empty());
}
