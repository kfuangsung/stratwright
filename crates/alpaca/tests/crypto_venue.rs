//! The Alpaca adapter against a mock crypto account.
//!
//! - Alpaca keeps its crypto fee in the coin bought, so a buy of 1 BTC
//!   leaves a position of a little less. The adapter books that shortfall
//!   as an asset fee: per fill, across partial fills and sells, after
//!   failed lookups, and never when it is too large to be a fee or not yet
//!   explained by reported fills.
//! - After a restart it learns the orders it is asked about, and the fills
//!   it finds there.
//! - Lookups that fail are errors, not missing orders; orders it placed are
//!   cancelled by the id they came back with; registered instruments trade;
//!   a replace sends every price it names.

use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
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
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use stratwright_alpaca::{AdapterConfig, AlpacaVenue, Credentials, PaperGuard};
use stratwright_core::{
    AccountEvent, ClientOrderId, Command, EventKind, Instrument, InstrumentId, Instruments, Money,
    OrderIntent, OrderKind, OrderUpdate, Price, Qty, RejectReason, Side, StrategyId, SymbolId,
    TimeInForce,
};
use stratwright_live::{LiveConfig, Venue, VenueError, channels};
use tokio::sync::mpsc;

const BTC: SymbolId = SymbolId(0);

#[derive(Debug, Clone)]
struct MOrder {
    id: String,
    cid: String,
    buy: bool,
    qty: Decimal,
    filled: Decimal,
    status: &'static str,
    replaced_by: Option<String>,
}

impl MOrder {
    fn json(&self) -> Value {
        json!({
            "id": self.id,
            "client_order_id": self.cid,
            "created_at": "2026-12-10T15:00:00Z",
            "asset_class": "crypto",
            "symbol": "BTC/USD",
            "qty": self.qty.to_string(),
            "filled_qty": self.filled.to_string(),
            "filled_avg_price": (self.filled > Decimal::ZERO).then_some("50000"),
            "order_class": "simple",
            "order_type": "limit",
            "type": "limit",
            "side": if self.buy { "buy" } else { "sell" },
            "time_in_force": "gtc",
            "limit_price": "50000",
            "status": self.status,
            "replaced_by": self.replaced_by,
            "extended_hours": false
        })
    }
}

#[derive(Debug, Default)]
struct Ex {
    /// By client id.
    orders: BTreeMap<String, MOrder>,
    next_id: u64,
    ws: Vec<mpsc::UnboundedSender<String>>,
    /// Fills go unsent: the adapter learns of them only by asking.
    quiet: bool,
    /// The BTC position Alpaca shows; `None` answers 404.
    position: Option<Decimal>,
    /// Requests for it that fail with a 500 before it is shown.
    failures: usize,
    /// Requests for it, failed ones included.
    position_gets: usize,
    /// Lookups by client id that fail with a 500, and every such lookup.
    lookup_failures: usize,
    lookups: usize,
    /// The client id of the last order placed.
    last_client_id: String,
    /// Venue ids cancelled, and each replace's body, in turn.
    deletes: Vec<String>,
    patches: Vec<Value>,
}

type Shared = Arc<Mutex<Ex>>;

impl Ex {
    fn id(&mut self) -> String {
        self.next_id += 1;
        format!("00000000-0000-4000-8000-{:012x}", self.next_id)
    }

    fn position_json(q: Decimal) -> Value {
        json!({
            "asset_id": "64bbff51-59d6-4b3c-9351-13ad85e3c752",
            "symbol": "BTCUSD", "exchange": "CRYPTO", "asset_class": "crypto",
            "avg_entry_price": "50000", "qty": q.to_string(), "side": "long",
            "qty_available": q.to_string(), "market_value": "0",
            "cost_basis": "0", "unrealized_pl": "0", "unrealized_plpc": "0",
            "current_price": "50000"
        })
    }
}

fn ok(v: Value) -> Response {
    (StatusCode::OK, axum::Json(v)).into_response()
}

fn status(code: StatusCode, message: &str) -> Response {
    (
        code,
        axum::Json(json!({"code": 40010000, "message": message})),
    )
        .into_response()
}

async fn rest(State(ex): State<Shared>, method: Method, uri: Uri, body: Bytes) -> Response {
    let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let query = uri.query().unwrap_or("").to_owned();
    let mut ex = ex.lock().unwrap();
    match (method.as_str(), uri.path()) {
        ("GET", "/v2/account") => ok(json!({
            "id": "11111111-1111-4111-8111-111111111111",
            "account_number": "PA0MOCK",
            "status": "ACTIVE",
            "cash": "100000",
            "equity": "100000"
        })),
        ("GET", "/v2/positions") => ok(Value::Array(
            ex.position.map(Ex::position_json).into_iter().collect(),
        )),
        ("GET", "/v2/positions/BTCUSD") => {
            ex.position_gets += 1;
            if ex.failures > 0 {
                ex.failures -= 1;
                return status(StatusCode::INTERNAL_SERVER_ERROR, "try again");
            }
            match ex.position {
                Some(q) => ok(Ex::position_json(q)),
                None => status(StatusCode::NOT_FOUND, "position does not exist"),
            }
        }
        ("POST", "/v2/orders") => {
            let (Some(cid), Some(qty)) = (
                body["client_order_id"].as_str(),
                body["qty"].as_str().and_then(|q| q.parse().ok()),
            ) else {
                return status(StatusCode::UNPROCESSABLE_ENTITY, "bad request");
            };
            let o = MOrder {
                id: ex.id(),
                cid: cid.to_owned(),
                buy: body["side"] == "buy",
                qty,
                filled: Decimal::ZERO,
                status: "new",
                replaced_by: None,
            };
            ex.orders.insert(o.cid.clone(), o.clone());
            ex.last_client_id = o.cid.clone();
            ok(o.json())
        }
        ("GET", "/v2/orders:by_client_order_id") => {
            ex.lookups += 1;
            if ex.lookup_failures > 0 {
                ex.lookup_failures -= 1;
                return status(StatusCode::INTERNAL_SERVER_ERROR, "try again");
            }
            let cid = query.strip_prefix("client_order_id=").unwrap_or("");
            match ex.orders.get(cid) {
                Some(o) => ok(o.json()),
                None => status(StatusCode::NOT_FOUND, "order not found"),
            }
        }
        ("GET", "/v2/orders") => ok(json!([])),
        (m, p) if p.starts_with("/v2/orders/") => {
            let id = p.trim_start_matches("/v2/orders/").to_owned();
            let Some(key) = ex
                .orders
                .iter()
                .find(|(_, o)| o.id == id)
                .map(|(k, _)| k.clone())
            else {
                return status(StatusCode::NOT_FOUND, "order not found");
            };
            match m {
                "DELETE" => {
                    ex.deletes.push(id);
                    ex.orders.get_mut(&key).unwrap().status = "canceled";
                    StatusCode::NO_CONTENT.into_response()
                }
                "PATCH" => {
                    ex.patches.push(body.clone());
                    let new_id = ex.id();
                    let old = ex.orders.get_mut(&key).unwrap();
                    old.status = "replaced";
                    old.replaced_by = Some(new_id.clone());
                    let n = MOrder {
                        id: new_id,
                        cid: body["client_order_id"].as_str().unwrap_or("").to_owned(),
                        buy: old.buy,
                        qty: body["qty"]
                            .as_str()
                            .and_then(|q| q.parse().ok())
                            .unwrap_or(old.qty),
                        filled: Decimal::ZERO,
                        status: "new",
                        replaced_by: None,
                    };
                    ex.orders.insert(n.cid.clone(), n.clone());
                    ok(n.json())
                }
                _ => ok(ex.orders[&key].json()),
            }
        }
        _ => status(StatusCode::NOT_FOUND, "not found"),
    }
}

async fn stream(State(ex): State<Shared>, ws: WebSocketUpgrade) -> Response {
    ws.on_upgrade(move |s| session(ex, s))
}

async fn session(ex: Shared, mut s: WebSocket) {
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
                None => return,
            },
            m = s.recv() => if m.is_none() { return },
        }
    }
}

async fn mock() -> (Shared, SocketAddr) {
    let ex: Shared = Arc::default();
    let app = Router::new()
        .route("/stream", get(stream))
        .fallback(rest)
        .with_state(ex.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (ex, addr)
}

fn intent(sym: SymbolId, side: Side, qty: Decimal) -> OrderIntent {
    OrderIntent {
        sym,
        side,
        qty: Qty(qty),
        kind: OrderKind::Limit {
            limit: Price(dec!(50000)),
        },
        tif: TimeInForce::Gtc,
        extended_hours: false,
        position_intent: None,
    }
}

struct Rig {
    ex: Shared,
    venue: Arc<AlpacaVenue>,
    rx: mpsc::UnboundedReceiver<EventKind>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    next_cid: u128,
    /// Each order's client id as Alpaca holds it.
    client_ids: BTreeMap<ClientOrderId, String>,
}

impl Rig {
    async fn start() -> Self {
        let (ex, addr) = mock().await;
        Self::connect(ex, addr, 0).await
    }

    /// An adapter on the mock at `addr`; its order ids start after
    /// `first_cid`.
    async fn connect(ex: Shared, addr: SocketAddr, first_cid: u128) -> Self {
        let mut instruments = Instruments::new();
        let sym = instruments.intern(Instrument::with_defaults(InstrumentId::crypto(
            "BTC", "USD",
        )));
        assert_eq!(sym, BTC);
        let (tx, rx) = mpsc::unbounded_channel();
        let lc = LiveConfig::new(0, std::env::temp_dir().join("unused.jsonl"));
        let (h, _inputs) = channels(&lc);
        let cfg = AdapterConfig {
            guard: PaperGuard {
                max_order_notional: Money(dec!(1_000_000)),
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
        let tasks = venue.spawn();
        // Let the stream connect before the first order.
        tokio::time::sleep(Duration::from_millis(300)).await;
        Self {
            ex,
            venue,
            rx,
            tasks,
            next_cid: first_cid,
            client_ids: BTreeMap::new(),
        }
    }

    /// Places `intent` under a fresh id.
    async fn place(&mut self, intent: OrderIntent) -> Result<ClientOrderId, VenueError> {
        self.next_cid += 1;
        let cid = ClientOrderId::from_random_bits(self.next_cid);
        self.venue
            .execute(&Command::Submit {
                strategy: StrategyId(0),
                cid,
                intent,
            })
            .await?;
        let client_id = self.ex.lock().unwrap().last_client_id.clone();
        self.client_ids.insert(cid, client_id);
        Ok(cid)
    }

    /// Places a limit order for `qty` BTC at 50 000.
    async fn order(&mut self, side: Side, qty: Decimal) -> ClientOrderId {
        self.place(intent(BTC, side, qty)).await.unwrap()
    }

    /// Order `cid` has filled `cum` in all; the account now shows
    /// `position`. Unless the mock is quiet, the stream says so and this
    /// waits for the fill's report.
    async fn fill(&mut self, cid: ClientOrderId, cum: Decimal, position: Option<Decimal>) {
        let quiet = {
            let mut ex = self.ex.lock().unwrap();
            ex.position = position;
            let o = ex.orders.get_mut(&self.client_ids[&cid]).unwrap();
            o.filled = cum;
            o.status = if cum == o.qty {
                "filled"
            } else {
                "partially_filled"
            };
            let event = if cum == o.qty { "fill" } else { "partial_fill" };
            let msg =
                json!({"stream": "trade_updates", "data": {"event": event, "order": o.json()}})
                    .to_string();
            if !ex.quiet {
                ex.ws.retain(|tx| tx.send(msg.clone()).is_ok());
            }
            ex.quiet
        };
        if quiet {
            return;
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(EventKind::Order(r)) = self.rx.recv().await
                    && r.cid == cid
                    && matches!(r.update, OrderUpdate::Fill { .. })
                {
                    return;
                }
            }
        })
        .await
        .expect("the fill's report");
    }

    /// The next asset fee booked within `wait`, skipping order reports.
    async fn fee(&mut self, wait: Duration) -> Option<Decimal> {
        tokio::time::timeout(wait, async {
            loop {
                match self.rx.recv().await {
                    Some(EventKind::Account(AccountEvent::AssetFee { sym, qty })) => {
                        assert_eq!(sym, BTC);
                        return qty.0;
                    }
                    Some(_) => {}
                    None => std::future::pending::<()>().await,
                }
            }
        })
        .await
        .ok()
    }

    fn position_gets(&self) -> usize {
        self.ex.lock().unwrap().position_gets
    }

    /// No fee is booked for the fill just reported, once its lookup is done.
    async fn no_fee_after(&mut self, gets_before: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.position_gets() <= gets_before {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the position looked up");
        assert_eq!(self.fee(Duration::from_millis(300)).await, None);
    }

    async fn cancel(&self, cid: ClientOrderId) -> Result<(), VenueError> {
        self.venue
            .execute(&Command::Cancel {
                strategy: StrategyId(0),
                cid,
            })
            .await
    }

    fn stop(&mut self) {
        for t in self.tasks.drain(..) {
            t.abort();
        }
    }
}

const SOON: Duration = Duration::from_secs(5);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crypto_buys_book_the_coin_alpaca_kept_and_nothing_else() {
    let mut r = Rig::start().await;

    // 1 BTC bought, 0.9975 held: 0.25% kept as the fee.
    let a = r.order(Side::Buy, dec!(1)).await;
    r.fill(a, dec!(1), Some(dec!(0.9975))).await;
    assert_eq!(r.fee(SOON).await, Some(dec!(0.0025)));

    // Two partial fills: each books the fee on what it added.
    let b = r.order(Side::Buy, dec!(1)).await;
    r.fill(b, dec!(0.4), Some(dec!(1.3965))).await;
    assert_eq!(r.fee(SOON).await, Some(dec!(0.0010)));
    r.fill(b, dec!(1), Some(dec!(1.995))).await;
    assert_eq!(r.fee(SOON).await, Some(dec!(0.0015)));

    // A sell is not looked up: Alpaca takes its fee in dollars.
    let c = r.order(Side::Sell, dec!(0.5)).await;
    let gets = r.position_gets();
    r.fill(c, dec!(0.5), Some(dec!(1.495))).await;
    assert_eq!(r.fee(Duration::from_millis(300)).await, None);
    assert_eq!(r.position_gets(), gets, "no lookup for a sell");

    // The next buy counts the sell: 1.495 + 1 - 0.0025.
    let d = r.order(Side::Buy, dec!(1)).await;
    r.fill(d, dec!(1), Some(dec!(2.4925))).await;
    assert_eq!(r.fee(SOON).await, Some(dec!(0.0025)));

    // Nothing kept: no fee of zero.
    let e = r.order(Side::Buy, dec!(1)).await;
    let gets = r.position_gets();
    r.fill(e, dec!(1), Some(dec!(3.4925))).await;
    r.no_fee_after(gets).await;

    // 1.5% short is no fee, though it is under 1% of this buy and the
    // one before: the limit counts the buys since the venue last
    // agreed, which it did after the fee of zero. Nothing booked, and
    // the next buy starts from what the venue showed.
    let f = r.order(Side::Buy, dec!(1)).await;
    let gets = r.position_gets();
    r.fill(f, dec!(1), Some(dec!(4.4775))).await;
    r.no_fee_after(gets).await;
    let g = r.order(Side::Buy, dec!(1)).await;
    r.fill(g, dec!(1), Some(dec!(5.475))).await;
    assert_eq!(r.fee(SOON).await, Some(dec!(0.0025)));

    // The venue already shows a fill not yet reported: wait for it, then
    // book the fee on both.
    let h = r.order(Side::Buy, dec!(1.5)).await;
    let gets = r.position_gets();
    r.fill(h, dec!(1), Some(dec!(6.97125))).await;
    r.no_fee_after(gets).await;
    r.fill(h, dec!(1.5), Some(dec!(6.97125))).await;
    assert_eq!(r.fee(SOON).await, Some(dec!(0.00375)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_lookup_is_retried_after_growing_waits() {
    let mut r = Rig::start().await;
    r.ex.lock().unwrap().failures = 2;
    let a = r.order(Side::Buy, dec!(1)).await;
    let t = Instant::now();
    r.fill(a, dec!(1), Some(dec!(0.9975))).await;
    assert_eq!(r.fee(Duration::from_secs(10)).await, Some(dec!(0.0025)));
    // Waits of 1 s, then 2 s.
    assert!(
        t.elapsed() >= Duration::from_millis(2900),
        "{:?}",
        t.elapsed()
    );
    assert_eq!(r.position_gets(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_position_at_the_venue_is_a_position_of_zero() {
    let mut r = Rig::start().await;
    // Bought 1, holds none: too large to be a fee, and the next buy starts
    // from zero.
    let a = r.order(Side::Buy, dec!(1)).await;
    let gets = r.position_gets();
    r.fill(a, dec!(1), None).await;
    r.no_fee_after(gets).await;
    assert_eq!(r.position_gets(), gets + 1, "404 is an answer, not retried");
    let b = r.order(Side::Buy, dec!(1)).await;
    r.fill(b, dec!(1), Some(dec!(0.9975))).await;
    assert_eq!(r.fee(SOON).await, Some(dec!(0.0025)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restarted_adapter_learns_an_order_and_books_the_rest_of_its_fee() {
    let (ex, addr) = mock().await;
    let mut old = Rig::connect(ex.clone(), addr, 0).await;
    let a = old.order(Side::Buy, dec!(1)).await;
    old.fill(a, dec!(0.4), Some(dec!(0.399))).await;
    assert_eq!(old.fee(SOON).await, Some(dec!(0.001)));
    old.stop();

    // A new process starts from the account's 0.399 and knows nothing of
    // the order until it is asked about it.
    let mut new = Rig::connect(ex, addr, 100).await;
    new.client_ids = old.client_ids.clone();
    let s = new.venue.order_state(a).await.unwrap().unwrap();
    assert!(s.open);
    new.fill(a, dec!(1), Some(dec!(0.9975))).await;
    assert_eq!(
        new.fee(SOON).await,
        Some(dec!(0.0015)),
        "the fee on the 0.6 filled since, not the 0.4 before"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fills_found_by_asking_are_booked_and_close_the_order() {
    let mut r = Rig::start().await;
    r.ex.lock().unwrap().quiet = true;
    let a = r.order(Side::Buy, dec!(1)).await;
    r.fill(a, dec!(1), Some(dec!(0.9975))).await;
    let s = r.venue.order_state(a).await.unwrap().unwrap();
    assert!(!s.open);
    assert!(
        s.updates
            .iter()
            .any(|u| matches!(u, OrderUpdate::Fill { .. }))
    );
    // Its fee follows its fill.
    assert_eq!(r.fee(SOON).await, Some(dec!(0.0025)));
    // Closed: the stream's catch-up two seconds in does not ask again.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(r.ex.lock().unwrap().lookups, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_catch_up_reports_fills_nothing_streamed() {
    let mut r = Rig::start().await;
    r.ex.lock().unwrap().quiet = true;
    let a = r.order(Side::Buy, dec!(1)).await;
    r.fill(a, dec!(1), Some(dec!(0.9975))).await;
    r.venue.gap_fill().await;
    let filled = tokio::time::timeout(SOON, async {
        loop {
            match r.rx.recv().await {
                Some(EventKind::Order(o))
                    if o.cid == a && matches!(o.update, OrderUpdate::Fill { .. }) =>
                {
                    return;
                }
                Some(_) => {}
                None => std::future::pending::<()>().await,
            }
        }
    })
    .await;
    assert!(filled.is_ok(), "the open order's fill, asked for");
    assert_eq!(r.fee(SOON).await, Some(dec!(0.0025)));
    // Closed now: the next catch-up neither asks nor reports it again.
    let asked = r.ex.lock().unwrap().lookups;
    r.venue.gap_fill().await;
    assert_eq!(r.ex.lock().unwrap().lookups, asked);
    tokio::time::sleep(Duration::from_millis(100)).await;
    while let Ok(e) = r.rx.try_recv() {
        assert!(
            !matches!(&e, EventKind::Order(o) if o.cid == a),
            "reported twice: {e:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lookups_that_fail_are_errors_not_missing_orders() {
    let (ex, addr) = mock().await;
    let mut old = Rig::connect(ex.clone(), addr, 0).await;
    let a = old.order(Side::Buy, dec!(1)).await;
    old.stop();
    let new = Rig::connect(ex.clone(), addr, 100).await;

    ex.lock().unwrap().lookup_failures = 1;
    assert!(matches!(
        new.venue.order_state(a).await,
        Err(VenueError::Transient(_))
    ));
    ex.lock().unwrap().lookup_failures = 1;
    assert!(
        matches!(new.cancel(a).await, Err(VenueError::Transient(_))),
        "a cancel of an order whose id the lookup did not give"
    );

    // An order Alpaca does not know is unknown, not a 404 passed on.
    let never = ClientOrderId::from_random_bits(999);
    assert_eq!(new.venue.order_state(never).await, Ok(None));
    assert_eq!(
        new.cancel(never).await,
        Err(VenueError::Rejected(RejectReason::Other(
            "unknown order".into()
        )))
    );

    // Found by its client id, it is cancelled by its venue id.
    new.cancel(a).await.unwrap();
    let ex = ex.lock().unwrap();
    assert_eq!(ex.deletes, vec!["00000000-0000-4000-8000-000000000001"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn orders_placed_here_are_cancelled_without_a_lookup() {
    let mut r = Rig::start().await;
    let shown = format!("{:?}", r.venue);
    assert!(shown.starts_with("AlpacaVenue"), "{shown}");
    assert!(!shown.contains("PKMOCK") && !shown.contains("mock-secret"));
    let a = r.order(Side::Buy, dec!(1)).await;
    r.cancel(a).await.unwrap();
    let ex = r.ex.lock().unwrap();
    assert_eq!(ex.lookups, 0, "the id came back with the order");
    assert_eq!(ex.deletes, vec!["00000000-0000-4000-8000-000000000001"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registered_instruments_trade_under_the_id_they_were_given() {
    let mut r = Rig::start().await;
    let eth = Instrument::with_defaults(InstrumentId::crypto("ETH", "USD"));
    let refused = r
        .venue
        .execute(&Command::Register {
            sym: SymbolId(5),
            instrument: eth.clone(),
        })
        .await;
    assert!(
        matches!(refused, Err(VenueError::Rejected(_))),
        "ids must not diverge: {refused:?}"
    );
    // Interned by the refused attempt, ETH is id 1 here as in the engine.
    let sol = Instrument::with_defaults(InstrumentId::crypto("SOL", "USD"));
    r.venue
        .execute(&Command::Register {
            sym: SymbolId(2),
            instrument: sol,
        })
        .await
        .unwrap();
    assert!(
        r.place(intent(SymbolId(2), Side::Buy, dec!(1)))
            .await
            .is_ok()
    );
    assert!(matches!(
        r.place(intent(SymbolId(3), Side::Buy, dec!(1))).await,
        Err(VenueError::Rejected(_))
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replace_sends_its_stop_and_limit() {
    let mut r = Rig::start().await;
    let a = r.order(Side::Buy, dec!(1)).await;
    let new_cid = ClientOrderId::from_random_bits(77);
    r.venue
        .execute(&Command::Replace {
            strategy: StrategyId(0),
            cid: a,
            new_cid,
            qty: Qty(dec!(0.5)),
            kind: OrderKind::StopLimit {
                stop: Price(dec!(49000)),
                limit: Price(dec!(49500)),
            },
        })
        .await
        .unwrap();
    let ex = r.ex.lock().unwrap();
    let p = &ex.patches[0];
    assert_eq!(p["qty"], "0.5");
    assert_eq!(p["stop_price"], "49000");
    assert_eq!(p["limit_price"], "49500");
}
