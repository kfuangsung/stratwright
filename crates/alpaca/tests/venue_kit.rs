//! The Alpaca adapter passes the venue kit against a mock Alpaca: a small
//! matching engine behind Alpaca's REST paths and trade-update stream.

use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Router,
    body::Bytes,
    extract::{
        State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{Method, StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::get,
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use stratwright_alpaca::{AdapterConfig, AlpacaVenue, Credentials, PaperGuard};
use stratwright_core::{EventKind, Money};
use stratwright_live::{LiveConfig, channels};
use stratwright_venue_tests::{Harness, instruments, run_all};
use tokio::sync::mpsc;

#[derive(Debug, Clone)]
struct MOrder {
    id: String,
    cid: String,
    buy: bool,
    qty: Decimal,
    limit: Option<Decimal>,
    filled: Decimal,
    value: Decimal,
    status: &'static str,
    replaced_by: Option<String>,
}

impl MOrder {
    fn open(&self) -> bool {
        matches!(self.status, "new" | "accepted" | "partially_filled")
    }

    fn json(&self) -> Value {
        let avg = (self.filled > Decimal::ZERO)
            .then(|| (self.value / self.filled).normalize().to_string());
        json!({
            "id": self.id,
            "client_order_id": self.cid,
            "created_at": "2026-12-10T15:00:00Z",
            "asset_class": "us_equity",
            "symbol": "SPY",
            "qty": self.qty.to_string(),
            "filled_qty": self.filled.to_string(),
            "filled_avg_price": avg,
            "order_class": "simple",
            "type": if self.limit.is_some() { "limit" } else { "market" },
            "side": if self.buy { "buy" } else { "sell" },
            "time_in_force": "day",
            "limit_price": self.limit.map(|l| l.to_string()),
            "status": self.status,
            "replaced_by": self.replaced_by,
            "extended_hours": false
        })
    }
}

#[derive(Debug, Default)]
struct Ex {
    orders: Vec<MOrder>,
    bid: f64,
    ask: f64,
    size: f64,
    ws: Vec<mpsc::UnboundedSender<String>>,
    ws_down: bool,
    next_id: u64,
}

type Shared = Arc<Mutex<Ex>>;

impl Ex {
    fn id(&mut self) -> String {
        self.next_id += 1;
        format!("00000000-0000-4000-8000-{:012x}", self.next_id)
    }

    fn emit(&mut self, event: &str, o: &MOrder) {
        let msg = json!({"stream": "trade_updates", "data": {"event": event, "order": o.json()}})
            .to_string();
        self.ws.retain(|tx| tx.send(msg.clone()).is_ok());
    }

    /// Fills order `i` against the touch, up to the displayed size (all of
    /// it for a market order).
    fn match_one(&mut self, i: usize) {
        let o = &self.orders[i];
        if !o.open() {
            return;
        }
        let touch = if o.buy { self.ask } else { self.bid };
        let Ok(touch) = Decimal::try_from(touch) else {
            return;
        };
        // A market order takes the touch in full; a crossing limit fills at
        // its own price, up to the displayed size.
        let (px, cap) = match o.limit {
            None => (touch, o.qty),
            Some(l) => {
                let crosses = if o.buy { touch <= l } else { touch >= l };
                if !crosses {
                    return;
                }
                (l, Decimal::try_from(self.size.floor()).unwrap_or_default())
            }
        };
        let q = (o.qty - o.filled).min(cap);
        if q <= Decimal::ZERO {
            return;
        }
        let o = &mut self.orders[i];
        o.filled += q;
        o.value += q * px;
        o.status = if o.filled == o.qty {
            "filled"
        } else {
            "partially_filled"
        };
        let ev = if o.status == "filled" {
            "fill"
        } else {
            "partial_fill"
        };
        let snap = o.clone();
        self.emit(ev, &snap);
    }

    fn create(
        &mut self,
        cid: String,
        buy: bool,
        qty: Decimal,
        limit: Option<Decimal>,
    ) -> Result<usize, (StatusCode, Value)> {
        if self.orders.iter().any(|o| o.cid == cid) {
            return Err((
                StatusCode::UNPROCESSABLE_ENTITY,
                json!({"code": 40010001, "message": "client_order_id must be unique"}),
            ));
        }
        if limit.is_some_and(|l| l.scale() > 2 && l.normalize().scale() > 2) {
            return Err((
                StatusCode::UNPROCESSABLE_ENTITY,
                json!({"code": 42210000, "message": "invalid limit_price 450.001. sub-penny increment does not fulfill minimum pricing criteria"}),
            ));
        }
        let id = self.id();
        self.orders.push(MOrder {
            id,
            cid,
            buy,
            qty,
            limit,
            filled: Decimal::ZERO,
            value: Decimal::ZERO,
            status: "new",
            replaced_by: None,
        });
        let i = self.orders.len() - 1;
        let snap = self.orders[i].clone();
        self.emit("new", &snap);
        self.match_one(i);
        Ok(i)
    }
}

fn dec(v: &Value) -> Option<Decimal> {
    v.as_str().and_then(|s| s.parse().ok())
}

fn not_found() -> Response {
    (
        StatusCode::NOT_FOUND,
        axum::Json(json!({"code": 40410000, "message": "order not found"})),
    )
        .into_response()
}

async fn rest(State(ex): State<Shared>, method: Method, uri: Uri, body: Bytes) -> Response {
    let path = uri.path().to_owned();
    let query = uri.query().unwrap_or("").to_owned();
    let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let mut ex = ex.lock().unwrap();
    let ok = |v: Value| (StatusCode::OK, axum::Json(v)).into_response();
    match (method.as_str(), path.as_str()) {
        ("GET", "/v2/account") => ok(json!({
            "id": "11111111-1111-4111-8111-111111111111",
            "account_number": "PA0MOCK",
            "status": "ACTIVE",
            "cash": "100000",
            "equity": "100000"
        })),
        ("GET", "/v2/positions") => ok(json!([])),
        ("POST", "/v2/orders") => {
            let buy = body["side"] == "buy";
            let (Some(qty), Some(cid)) = (dec(&body["qty"]), body["client_order_id"].as_str())
            else {
                return (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    axum::Json(json!({"code": 40010000, "message": "bad request"})),
                )
                    .into_response();
            };
            match ex.create(cid.to_owned(), buy, qty, dec(&body["limit_price"])) {
                Ok(i) => ok(ex.orders[i].json()),
                Err((s, v)) => (s, axum::Json(v)).into_response(),
            }
        }
        ("GET", "/v2/orders:by_client_order_id") => {
            let cid = query.strip_prefix("client_order_id=").unwrap_or("");
            match ex.orders.iter().find(|o| o.cid == cid) {
                Some(o) => ok(o.json()),
                None => not_found(),
            }
        }
        ("GET", "/v2/orders") => ok(Value::Array(
            ex.orders
                .iter()
                .filter(|o| o.open())
                .map(MOrder::json)
                .collect(),
        )),
        (m, p) if p.starts_with("/v2/orders/") => {
            let id = p.trim_start_matches("/v2/orders/").to_owned();
            let Some(i) = ex.orders.iter().position(|o| o.id == id) else {
                return not_found();
            };
            match m {
                "GET" => ok(ex.orders[i].json()),
                "DELETE" => {
                    if !ex.orders[i].open() {
                        return (
                            StatusCode::UNPROCESSABLE_ENTITY,
                            axum::Json(
                                json!({"code": 42210000, "message": "order is not cancelable"}),
                            ),
                        )
                            .into_response();
                    }
                    ex.orders[i].status = "canceled";
                    let snap = ex.orders[i].clone();
                    ex.emit("canceled", &snap);
                    StatusCode::NO_CONTENT.into_response()
                }
                "PATCH" => {
                    if !ex.orders[i].open() {
                        return (
                            StatusCode::UNPROCESSABLE_ENTITY,
                            axum::Json(
                                json!({"code": 42210000, "message": "order is not replaceable"}),
                            ),
                        )
                            .into_response();
                    }
                    let old = ex.orders[i].clone();
                    let cid = body["client_order_id"].as_str().unwrap_or("").to_owned();
                    let qty = dec(&body["qty"]).unwrap_or(old.qty);
                    let limit = dec(&body["limit_price"]).or(old.limit);
                    match ex.create(cid, old.buy, qty, limit) {
                        Ok(n) => {
                            let new_id = ex.orders[n].id.clone();
                            ex.orders[i].status = "replaced";
                            ex.orders[i].replaced_by = Some(new_id);
                            let snap = ex.orders[i].clone();
                            ex.emit("replaced", &snap);
                            ok(ex.orders[n].json())
                        }
                        Err((s, v)) => (s, axum::Json(v)).into_response(),
                    }
                }
                _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
            }
        }
        _ => not_found(),
    }
}

async fn stream(State(ex): State<Shared>, ws: WebSocketUpgrade) -> Response {
    if ex.lock().unwrap().ws_down {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    ws.on_upgrade(move |s| session(ex, s))
}

async fn session(ex: Shared, mut s: WebSocket) {
    // auth, then listen.
    for reply in [
        json!({"stream": "authorization", "data": {"status": "authorized", "action": "authenticate"}}),
        json!({"stream": "listening", "data": {"streams": ["trade_updates"]}}),
    ] {
        if s.recv().await.is_none() {
            return;
        }
        if s.send(Message::Text(reply.to_string().into()))
            .await
            .is_err()
        {
            return;
        }
    }
    let (tx, mut rx) = mpsc::unbounded_channel();
    ex.lock().unwrap().ws.push(tx);
    loop {
        tokio::select! {
            m = rx.recv() => match m {
                Some(m) => if s.send(Message::Text(m.into())).await.is_err() { return },
                None => { let _ = s.send(Message::Close(None)).await; return; }
            },
            m = s.recv() => if m.is_none() { return },
        }
    }
}

struct AlpacaHarness {
    ex: Shared,
    addr: SocketAddr,
    venue: Arc<AlpacaVenue>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    rx: mpsc::UnboundedReceiver<EventKind>,
}

fn creds() -> Credentials {
    Credentials::new("PKMOCKMOCKMOCK", "mock-secret")
}

async fn adapter(
    addr: SocketAddr,
) -> (
    Arc<AlpacaVenue>,
    Vec<tokio::task::JoinHandle<()>>,
    mpsc::UnboundedReceiver<EventKind>,
) {
    let (tx, rx) = mpsc::unbounded_channel();
    let lc = LiveConfig::new(0, std::env::temp_dir().join("unused.jsonl"));
    let (h, _inputs) = channels(&lc);
    let cfg = AdapterConfig {
        guard: PaperGuard {
            max_order_notional: Money(Decimal::from(1_000_000)),
            blocked: Default::default(),
        },
        stock_feed: alpacars::data::enums::DataFeed::Iex,
        trading_url: Some(format!("http://{addr}")),
        trading_stream_url: Some(format!("ws://{addr}/stream")),
        market_data: false,
        data_url: None,
        bar_adjustment: None,
    };
    let v = AlpacaVenue::connect_paper(creds(), cfg, instruments(), tx, h.market.clone())
        .await
        .unwrap();
    let tasks = v.spawn();
    // Let the stream connect before the first order.
    tokio::time::sleep(Duration::from_millis(300)).await;
    (v, tasks, rx)
}

impl AlpacaHarness {
    async fn start() -> Self {
        let ex: Shared = Arc::default();
        let app = Router::new()
            .route("/stream", get(stream))
            .fallback(rest)
            .with_state(ex.clone());
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
        let (venue, tasks, rx) = adapter(addr).await;
        Self {
            ex,
            addr,
            venue,
            tasks,
            rx,
        }
    }
}

impl Harness for AlpacaHarness {
    type V = AlpacaVenue;
    fn venue(&self) -> Arc<AlpacaVenue> {
        self.venue.clone()
    }
    fn reports(&mut self) -> &mut mpsc::UnboundedReceiver<EventKind> {
        &mut self.rx
    }
    async fn quote(&mut self, bid: f64, ask: f64, size: f64) {
        self.venue
            .note_touch(stratwright_venue_tests::SPY, bid, ask);
        let mut ex = self.ex.lock().unwrap();
        (ex.bid, ex.ask, ex.size) = (bid, ask, size);
        for i in 0..ex.orders.len() {
            ex.match_one(i);
        }
    }
    async fn disconnect(&mut self) {
        let mut ex = self.ex.lock().unwrap();
        ex.ws_down = true;
        ex.ws.clear();
    }
    async fn reconnect(&mut self) {
        self.ex.lock().unwrap().ws_down = false;
    }
    async fn restart(&mut self) {
        for t in self.tasks.drain(..) {
            t.abort();
        }
        let (venue, tasks, rx) = adapter(self.addr).await;
        (self.venue, self.tasks, self.rx) = (venue, tasks, rx);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn alpaca_adapter_passes_the_kit() {
    let mut h = AlpacaHarness::start().await;
    let failed = run_all(&mut h).await;
    assert!(failed.is_empty(), "{failed:#?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refuses_live_keys_and_non_paper_accounts() {
    let ex: Shared = Arc::default();
    let app = Router::new().fallback(|| async {
        axum::Json(json!({"id": "11111111-1111-4111-8111-111111111111", "account_number": "LIVE123", "status": "ACTIVE"}))
    });
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let _ = ex;
    let (tx, _rx) = mpsc::unbounded_channel();
    let (h, _i) = channels(&LiveConfig::new(
        0,
        std::env::temp_dir().join("unused.jsonl"),
    ));
    let cfg = AdapterConfig {
        guard: PaperGuard {
            max_order_notional: Money(Decimal::from(50)),
            blocked: Default::default(),
        },
        stock_feed: alpacars::data::enums::DataFeed::Iex,
        trading_url: Some(format!("http://{addr}")),
        trading_stream_url: None,
        market_data: false,
        data_url: None,
        bar_adjustment: None,
    };
    let e = AlpacaVenue::connect_paper(creds(), cfg, instruments(), tx, h.market.clone())
        .await
        .unwrap_err();
    assert!(e.contains("not a paper account"), "{e}");
}

/// A mock that answers every request with an account numbered `number`.
async fn account_server(number: &'static str) -> String {
    let app = Router::new().fallback(move || async move {
        axum::Json(json!({"id": "11111111-1111-4111-8111-111111111111", "account_number": number, "status": "ACTIVE", "equity": "1234.56"}))
    });
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    format!("http://{addr}")
}

fn live_cfg(url: Option<String>) -> AdapterConfig {
    AdapterConfig {
        guard: PaperGuard {
            max_order_notional: Money(Decimal::from(50)),
            blocked: Default::default(),
        },
        stock_feed: alpacars::data::enums::DataFeed::Iex,
        trading_url: url,
        trading_stream_url: None,
        market_data: false,
        data_url: None,
        bar_adjustment: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_mode_refuses_paper_keys_paper_accounts_and_no_confirmation() {
    let (h, _i) = channels(&LiveConfig::new(
        0,
        std::env::temp_dir().join("unused.jsonl"),
    ));
    let live_key = || Credentials::new("AKTEST", "s");
    let connect = |creds, url: Option<String>, yes: bool| {
        let (tx, _rx) = mpsc::unbounded_channel();
        let m = h.market.clone();
        async move {
            let mut shown = None;
            let r =
                AlpacaVenue::connect_live(creds, live_cfg(url), instruments(), tx, m, |n, e| {
                    shown = Some((n.to_owned(), e.to_owned()));
                    yes
                })
                .await
                .map(|_| ());
            (r, shown)
        }
    };
    // A paper key never gets as far as a request.
    let (r, shown) = connect(creds(), Some(account_server("LIVE123").await), true).await;
    assert!(r.unwrap_err().contains("not a live key"));
    assert_eq!(shown, None);
    // The paper host is refused before any request.
    let (r, _) = connect(
        live_key(),
        Some("https://paper-api.alpaca.markets".into()),
        true,
    )
    .await;
    assert!(r.unwrap_err().contains("paper trading URL"));
    // A paper account is refused before confirmation is asked.
    let (r, shown) = connect(live_key(), Some(account_server("PA0MOCK").await), true).await;
    assert!(r.unwrap_err().contains("paper account"));
    assert_eq!(shown, None);
    // A live account: the confirmation sees the number and equity, and "no" refuses.
    let url = account_server("LIVE123").await;
    let (r, shown) = connect(live_key(), Some(url.clone()), false).await;
    assert!(r.unwrap_err().contains("not confirmed"));
    assert_eq!(shown, Some(("LIVE123".into(), "1234.56".into())));
    // Only "yes" connects (to the mock).
    let (r, _) = connect(live_key(), Some(url), true).await;
    r.unwrap();
}
