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
    /// The account's SPY position (signed), for `/v2/positions/SPY`.
    position: Option<Decimal>,
    /// Requests for one position.
    position_gets: usize,
    /// Each replace's request body, in turn.
    patches: Vec<Value>,
    /// Trade updates go unsent: the adapter learns of them only by asking.
    quiet: bool,
}

type Shared = Arc<Mutex<Ex>>;

impl Ex {
    fn id(&mut self) -> String {
        self.next_id += 1;
        format!("00000000-0000-4000-8000-{:012x}", self.next_id)
    }

    fn emit(&mut self, event: &str, o: &MOrder) {
        if self.quiet {
            return;
        }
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
        ("GET", p) if p.starts_with("/v2/positions/") => {
            ex.position_gets += 1;
            let Some(q) = ex.position.filter(|_| p == "/v2/positions/SPY") else {
                return (
                    StatusCode::NOT_FOUND,
                    axum::Json(json!({"code": 40410000, "message": "position does not exist"})),
                )
                    .into_response();
            };
            // Alpaca's qty_available: the position less what working
            // orders on the closing side still hold.
            let short = q < Decimal::ZERO;
            let held: Decimal = ex
                .orders
                .iter()
                .filter(|o| o.open() && o.buy == short)
                .map(|o| o.qty - o.filled)
                .sum();
            let avail = q.abs() - held;
            ok(json!({
                "asset_id": "b28f4066-5c6d-479b-a2af-85dc1a8f16fb",
                "symbol": "SPY", "exchange": "ARCA", "asset_class": "us_equity",
                "avg_entry_price": "450", "qty": q.to_string(),
                "side": if short { "short" } else { "long" },
                "qty_available": (if short { -avail } else { avail }).to_string(),
                "market_value": "0", "cost_basis": "0", "unrealized_pl": "0",
                "unrealized_plpc": "0", "current_price": "450"
            }))
        }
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
                    ex.patches.push(body.clone());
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

type Adapter = (
    Arc<AlpacaVenue>,
    Vec<tokio::task::JoinHandle<()>>,
    mpsc::UnboundedReceiver<EventKind>,
);

async fn adapter(addr: SocketAddr) -> Adapter {
    adapter_capped(addr, Decimal::from(1_000_000)).await
}

async fn adapter_capped(addr: SocketAddr, cap: Decimal) -> Adapter {
    adapter_guarded(
        addr,
        PaperGuard {
            max_order_notional: Money(cap),
            blocked: Default::default(),
        },
    )
    .await
}

async fn adapter_guarded(addr: SocketAddr, guard: PaperGuard) -> Adapter {
    let (tx, rx) = mpsc::unbounded_channel();
    let lc = LiveConfig::new(0, std::env::temp_dir().join("unused.jsonl"));
    let (h, _inputs) = channels(&lc);
    let cfg = AdapterConfig {
        guard,
        stock_feed: alpacars::data::enums::DataFeed::Iex,
        trading_url: Some(format!("http://{addr}")),
        trading_stream_url: Some(format!("ws://{addr}/stream")),
        data_stream_url: None,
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
        data_stream_url: None,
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
        data_stream_url: None,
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
    // Nor does a key that is neither paper nor live.
    let (r, shown) = connect(
        Credentials::new("CKTEST", "s"),
        Some(account_server("LIVE123").await),
        true,
    )
    .await;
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

/// The paper guard's notional cap binds every order but a close the
/// account's live position covers: on the side it closes, within what
/// working orders (less the one a replace takes over) leave available.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closes_the_live_position_covers_skip_the_notional_cap() {
    use stratwright_core::{
        ClientOrderId, Command, OrderIntent, OrderKind, OrderUpdate, PositionIntent, Price, Qty,
        Side, StrategyId, TimeInForce,
    };
    use stratwright_live::Venue;
    let ex: Shared = Arc::default();
    ex.lock().unwrap().position = Some(Decimal::from(100));
    let app = Router::new()
        .route("/stream", get(stream))
        .fallback(rest)
        .with_state(ex.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    // $50 a order; every order here is $500 a share.
    let (v, _tasks, mut rx) = adapter_capped(addr, Decimal::from(50)).await;
    let s = StrategyId(0);
    let order = |side: Side, qty: i64, pi: PositionIntent| {
        OrderIntent {
            sym: stratwright_venue_tests::SPY,
            side,
            qty: Qty(Decimal::from(qty)),
            kind: OrderKind::Limit {
                limit: Price(Decimal::from(500)),
            },
            tif: TimeInForce::Day,
            extended_hours: false,
            position_intent: None,
        }
        .with_position_intent(pi)
    };
    let mut n = 0;
    let mut submit = async |intent: OrderIntent| {
        n += 1;
        let cid = ClientOrderId::from_random_bits(n);
        let r = v
            .execute(&Command::Submit {
                strategy: s,
                cid,
                intent,
            })
            .await;
        (cid, r)
    };
    let refused = |r: Result<(), stratwright_live::VenueError>| {
        let e = format!("{:?}", r.expect_err("the guard must refuse"));
        assert!(e.contains("paper guard: notional"), "{e}");
    };
    let gets = || ex.lock().unwrap().position_gets;

    // An open is held to the cap, and costs no position lookup.
    refused(
        submit(order(Side::Sell, 10, PositionIntent::SellToOpen))
            .await
            .1,
    );
    assert_eq!(gets(), 0);
    // Closes within the long 100: through, whatever the notional.
    let (a, r) = submit(order(Side::Sell, 10, PositionIntent::SellToClose)).await;
    r.unwrap();
    // 90 left available: 91 is not covered.
    refused(
        submit(order(Side::Sell, 91, PositionIntent::SellToClose))
            .await
            .1,
    );
    submit(order(Side::Sell, 90, PositionIntent::SellToClose))
        .await
        .1
        .unwrap();
    assert_eq!(gets(), 3);

    // `a` fills 4 of its 10; the position is 96, all of it held by
    // working orders.
    {
        let mut e = ex.lock().unwrap();
        (e.bid, e.ask, e.size) = (500.0, 501.0, 4.0);
        let mine = stratwright_live::render_cid(a);
        let i = e.orders.iter().position(|o| o.cid == mine).unwrap();
        e.match_one(i);
        (e.bid, e.ask, e.size) = (0.0, 0.0, 0.0);
        e.position = Some(Decimal::from(96));
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(k) = rx.recv().await {
            if let EventKind::Order(o) = k
                && o.cid == a
                && matches!(o.update, OrderUpdate::Fill { .. })
            {
                return;
            }
        }
    })
    .await
    .expect("a's fill");
    // A replace takes over what `a` still holds, 6, and no more.
    let replace = |new: u128, qty: i64| Command::Replace {
        strategy: s,
        cid: a,
        new_cid: ClientOrderId::from_random_bits(new),
        qty: Qty(Decimal::from(qty)),
        kind: OrderKind::Limit {
            limit: Price(Decimal::from(501)),
        },
    };
    refused(v.execute(&replace(100, 7)).await);
    v.execute(&replace(101, 6)).await.unwrap();
    assert_eq!(gets(), 5);

    // A buy does not close a long position; no position covers nothing.
    refused(
        submit(order(Side::Buy, 1, PositionIntent::BuyToClose))
            .await
            .1,
    );
    ex.lock().unwrap().position = None;
    refused(
        submit(order(Side::Sell, 1, PositionIntent::SellToClose))
            .await
            .1,
    );
    assert_eq!(gets(), 7);

    // A blocked root is refused before any lookup, covered or not.
    ex.lock().unwrap().position = Some(Decimal::from(1000));
    let (b, _btasks, _brx) = adapter_guarded(
        addr,
        PaperGuard {
            max_order_notional: Money(Decimal::from(1_000_000)),
            blocked: ["SPY".to_owned()].into(),
        },
    )
    .await;
    let e = b
        .execute(&Command::Submit {
            strategy: s,
            cid: ClientOrderId::from_random_bits(200),
            intent: order(Side::Sell, 1, PositionIntent::SellToClose),
        })
        .await
        .unwrap_err();
    assert!(format!("{e:?}").contains("left to another bot"), "{e:?}");
    assert_eq!(gets(), 7);
}

/// A fill the adapter learns by asking, not from the stream, counts from
/// the moment the answer is back: a replace sized on it at once is held to
/// what the order still holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fill_found_by_asking_sizes_the_next_replace_at_once() {
    use stratwright_core::{
        ClientOrderId, Command, OrderIntent, OrderKind, OrderUpdate, PositionIntent, Price, Qty,
        Side, StrategyId, TimeInForce,
    };
    use stratwright_live::Venue;
    let ex: Shared = Arc::default();
    ex.lock().unwrap().position = Some(Decimal::from(100));
    let app = Router::new()
        .route("/stream", get(stream))
        .fallback(rest)
        .with_state(ex.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let (v, _tasks, _rx) = adapter_capped(addr, Decimal::from(50)).await;
    let s = StrategyId(0);
    let sell = |cid: u128, qty: i64| Command::Submit {
        strategy: s,
        cid: ClientOrderId::from_random_bits(cid),
        intent: OrderIntent {
            sym: stratwright_venue_tests::SPY,
            side: Side::Sell,
            qty: Qty(Decimal::from(qty)),
            kind: OrderKind::Limit {
                limit: Price(Decimal::from(500)),
            },
            tif: TimeInForce::Day,
            extended_hours: false,
            position_intent: None,
        }
        .with_position_intent(PositionIntent::SellToClose),
    };
    // Two closes hold all of the long 100.
    v.execute(&sell(1, 10)).await.unwrap();
    v.execute(&sell(2, 90)).await.unwrap();
    let a = ClientOrderId::from_random_bits(1);
    // `a` fills 4 of its 10 where the stream does not say so.
    {
        let mut e = ex.lock().unwrap();
        e.quiet = true;
        (e.bid, e.ask, e.size) = (500.0, 501.0, 4.0);
        let mine = stratwright_live::render_cid(a);
        let i = e.orders.iter().position(|o| o.cid == mine).unwrap();
        e.match_one(i);
        (e.bid, e.ask, e.size) = (0.0, 0.0, 0.0);
        e.position = Some(Decimal::from(96));
    }
    let st = v.order_state(a).await.unwrap().expect("known");
    assert!(
        st.updates.iter().any(
            |u| matches!(u, OrderUpdate::Fill { cum_qty, .. } if cum_qty.0 == Decimal::from(4))
        ),
        "{st:?}"
    );
    // `a` now holds 6: a replace of 7 is not covered (and over the cap).
    let replace = |new: u128, qty: i64| Command::Replace {
        strategy: s,
        cid: a,
        new_cid: ClientOrderId::from_random_bits(new),
        qty: Qty(Decimal::from(qty)),
        kind: OrderKind::Limit {
            limit: Price(Decimal::from(501)),
        },
    };
    let e = v.execute(&replace(100, 7)).await.expect_err("not covered");
    assert!(format!("{e:?}").contains("paper guard: notional"), "{e:?}");
    v.execute(&replace(101, 6)).await.unwrap();
}

/// A replace sends Alpaca the new quantity and limit under the
/// replacement's id (no stop for a limit order), and the guard judges it
/// by those new terms.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replace_sends_the_new_terms_and_is_guarded_by_them() {
    use stratwright_core::{
        ClientOrderId, Command, OrderIntent, OrderKind, Price, Qty, Side, StrategyId, TimeInForce,
    };
    use stratwright_live::{Venue, render_cid};
    let ex: Shared = Arc::default();
    let app = Router::new()
        .route("/stream", get(stream))
        .fallback(rest)
        .with_state(ex.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    // $300 an order.
    let (v, _tasks, _rx) = adapter_capped(addr, Decimal::from(300)).await;
    let limit = |px: &str| OrderKind::Limit {
        limit: Price(px.parse().unwrap()),
    };
    let old = ClientOrderId::from_random_bits(1);
    v.execute(&Command::Submit {
        strategy: StrategyId(0),
        cid: old,
        intent: OrderIntent {
            sym: stratwright_venue_tests::SPY,
            side: Side::Buy,
            qty: Qty(Decimal::from(3)),
            kind: limit("99"),
            tif: TimeInForce::Day,
            extended_hours: false,
            position_intent: None,
        },
    })
    .await
    .unwrap();
    let replace = |new: u128, qty: i64, px: &str| Command::Replace {
        strategy: StrategyId(0),
        cid: old,
        new_cid: ClientOrderId::from_random_bits(new),
        qty: Qty(Decimal::from(qty)),
        kind: limit(px),
    };

    // 3 at 101 is $303: refused, nothing sent.
    let e = format!("{:?}", v.execute(&replace(2, 3, "101")).await.unwrap_err());
    assert!(e.contains("paper guard: notional"), "{e}");
    assert!(ex.lock().unwrap().patches.is_empty());

    // 2 at 99.50: sent, as those terms.
    v.execute(&replace(3, 2, "99.50")).await.unwrap();
    let patches = ex.lock().unwrap().patches.clone();
    assert_eq!(patches.len(), 1);
    let p = &patches[0];
    assert_eq!(p["qty"], "2", "{p}");
    assert_eq!(p["limit_price"], "99.5", "{p}");
    assert!(p.get("stop_price").is_none_or(Value::is_null), "{p}");
    assert_eq!(
        p["client_order_id"],
        render_cid(ClientOrderId::from_random_bits(3)).as_str(),
        "{p}"
    );
    let o = ex.lock().unwrap().orders.last().cloned().unwrap();
    assert_eq!(
        (o.qty, o.limit),
        (Decimal::from(2), Some("99.5".parse().unwrap()))
    );
}
