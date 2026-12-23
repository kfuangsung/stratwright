//! Replacing an option order, against a mock Alpaca.
//!
//! Alpaca's paper account reports an option order's `replaced` but nothing
//! on its replacement (a crypto one gets a `new`, before the `replaced`).
//! The adapter then accepts the replacement itself, or the order could
//! never be replaced again. It must not do so for a replacement that was
//! already reported on: one may have filled or ended by then.
//!
//! Every report goes through core's [`Order`], as in the engine, and none
//! may be invalid there.

use std::{
    collections::BTreeMap,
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
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use stratwright_alpaca::{AdapterConfig, AlpacaVenue, Credentials, PaperGuard};
use stratwright_core::{
    AccountId, ClientOrderId, Command, EventKind, Instrument, InstrumentId, Instruments, Money,
    Order, OrderIntent, OrderKind, OrderStatus, OrderUpdate, Price, Qty, Side, StrategyId,
    SymbolId, TimeInForce, Timestamp, UpdateOutcome,
};
use stratwright_live::{LiveConfig, Venue, channels};
use tokio::sync::mpsc;

const PUT: &str = "SPY270108P00400000";

/// What the stream says of a replacement, around the old order's
/// `replaced`: `(event, the replacement's status)`.
#[derive(Debug, Clone, Copy, Default)]
struct Script {
    before: Option<(&'static str, &'static str)>,
    after: Option<(&'static str, &'static str)>,
}

#[derive(Debug, Clone)]
struct MOrder {
    id: String,
    cid: String,
    qty: String,
    limit: String,
    status: &'static str,
    replaced_by: Option<String>,
}

impl MOrder {
    fn json(&self) -> Value {
        let filled = self.status == "filled";
        json!({
            "id": self.id,
            "client_order_id": self.cid,
            "created_at": "2026-12-10T15:00:00Z",
            "asset_class": "us_option",
            "symbol": PUT,
            "qty": self.qty,
            "filled_qty": if filled { &self.qty } else { "0" },
            "filled_avg_price": filled.then_some(&self.limit),
            "order_class": "simple",
            "order_type": "limit",
            "type": "limit",
            "side": "sell",
            "time_in_force": "day",
            "limit_price": self.limit,
            "status": self.status,
            "replaced_by": self.replaced_by,
            "extended_hours": false
        })
    }
}

#[derive(Debug, Default)]
struct Ex {
    orders: Vec<MOrder>,
    script: Script,
    /// A new replacement's status until the script says otherwise.
    fresh: Option<&'static str>,
    /// Trade updates go unsent.
    quiet: bool,
    ws: Vec<mpsc::UnboundedSender<String>>,
    limits: Vec<String>,
}

type Shared = Arc<Mutex<Ex>>;

impl Ex {
    fn add(&mut self, body: &Value, status: &'static str) -> usize {
        let text = |k: &str| body[k].as_str().unwrap_or_default().to_owned();
        self.orders.push(MOrder {
            id: format!("00000000-0000-4000-8000-{:012x}", self.orders.len() + 1),
            cid: text("client_order_id"),
            qty: text("qty"),
            limit: text("limit_price"),
            status,
            replaced_by: None,
        });
        self.orders.len() - 1
    }

    fn emit(&mut self, event: &str, i: usize) {
        if self.quiet {
            return;
        }
        let msg = json!({"stream": "trade_updates",
            "data": {"event": event, "order": self.orders[i].json()}})
        .to_string();
        self.ws.retain(|tx| tx.send(msg.clone()).is_ok());
    }

    fn say(&mut self, what: Option<(&'static str, &'static str)>, i: usize) {
        if let Some((event, status)) = what {
            self.orders[i].status = status;
            self.emit(event, i);
        }
    }
}

async fn rest(State(ex): State<Shared>, method: Method, uri: Uri, body: Bytes) -> Response {
    let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let ok = |v: Value| (StatusCode::OK, axum::Json(v)).into_response();
    let missing = || {
        (
            StatusCode::NOT_FOUND,
            axum::Json(json!({"code": 40410000, "message": "order not found"})),
        )
            .into_response()
    };
    let mut ex = ex.lock().unwrap();
    match (method.as_str(), uri.path()) {
        ("GET", "/v2/account") => ok(json!({
            "id": "11111111-1111-4111-8111-111111111111",
            "account_number": "PA0MOCK",
            "status": "ACTIVE",
            "cash": "100000",
            "equity": "100000"
        })),
        ("POST", "/v2/orders") => {
            let i = ex.add(&body, "new");
            ex.emit("new", i);
            ok(ex.orders[i].json())
        }
        ("GET", "/v2/orders:by_client_order_id") => {
            let cid = uri
                .query()
                .and_then(|q| q.strip_prefix("client_order_id="))
                .unwrap_or("");
            match ex.orders.iter().find(|o| o.cid == cid) {
                Some(o) => ok(o.json()),
                None => missing(),
            }
        }
        (m, p) if p.starts_with("/v2/orders/") => {
            let id = p.trim_start_matches("/v2/orders/");
            let Some(old) = ex.orders.iter().position(|o| o.id == id) else {
                return missing();
            };
            if m == "PATCH" {
                ex.limits
                    .push(body["limit_price"].as_str().unwrap_or_default().to_owned());
                let fresh = ex.fresh.unwrap_or("new");
                let new = ex.add(&body, fresh);
                let script = ex.script;
                ex.say(script.before, new);
                ex.orders[old].status = "replaced";
                ex.orders[old].replaced_by = Some(ex.orders[new].id.clone());
                ex.emit("replaced", old);
                ex.say(script.after, new);
                return ok(ex.orders[new].json());
            }
            ok(ex.orders[old].json())
        }
        _ => ok(json!([])),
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
        let text = Message::Text(reply.to_string().into());
        if s.send(text).await.is_err() {
            return;
        }
    }
    let (tx, mut rx) = mpsc::unbounded_channel();
    ex.lock().unwrap().ws.push(tx);
    while let Some(m) = rx.recv().await {
        if s.send(Message::Text(m.into())).await.is_err() {
            return;
        }
    }
}

fn at(limit: Decimal) -> OrderKind {
    OrderKind::Limit {
        limit: Price(limit),
    }
}

fn cid(n: u128) -> ClientOrderId {
    ClientOrderId::from_random_bits(n)
}

struct Rig {
    ex: Shared,
    venue: Arc<AlpacaVenue>,
    rx: mpsc::UnboundedReceiver<EventKind>,
    /// Our side of each order, as the engine keeps it.
    book: BTreeMap<ClientOrderId, Order>,
}

impl Rig {
    async fn start(script: Script) -> Self {
        let ex: Shared = Arc::new(Mutex::new(Ex {
            script,
            ..Ex::default()
        }));
        let app = Router::new()
            .route("/stream", get(stream))
            .fallback(rest)
            .with_state(ex.clone());
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });

        let mut instruments = Instruments::new();
        instruments.intern(Instrument::with_defaults(
            InstrumentId::parse_occ(PUT).unwrap(),
        ));
        let (tx, rx) = mpsc::unbounded_channel();
        let (h, _inputs) = channels(&LiveConfig::new(
            0,
            std::env::temp_dir().join("unused.jsonl"),
        ));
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
        venue.spawn();
        // The stream must be up before the first order.
        tokio::time::timeout(Duration::from_secs(5), async {
            while ex.lock().unwrap().ws.is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the stream");
        let mut r = Self {
            ex,
            venue,
            rx,
            book: BTreeMap::new(),
        };
        // Order 1, working at 0.43.
        let intent = OrderIntent {
            sym: SymbolId(0),
            side: Side::Sell,
            qty: Qty(dec!(1)),
            kind: at(dec!(0.43)),
            tif: TimeInForce::Day,
            extended_hours: false,
            position_intent: None,
        };
        r.track(cid(1), intent);
        r.venue
            .execute(&Command::Submit {
                strategy: StrategyId(0),
                cid: cid(1),
                intent,
            })
            .await
            .unwrap();
        r.settle().await;
        assert_eq!(r.status(1), OrderStatus::Accepted);
        r
    }

    fn track(&mut self, c: ClientOrderId, intent: OrderIntent) {
        let o = Order::new(
            c,
            StrategyId(0),
            AccountId::default(),
            intent,
            Timestamp::default(),
        );
        self.book.insert(c, o);
    }

    fn status(&self, n: u128) -> OrderStatus {
        self.book[&cid(n)].status()
    }

    /// Replaces order `old` by `new` at `limit`, as the engine would: only
    /// an order it holds as working.
    async fn replace(&mut self, old: u128, new: u128, limit: Decimal) {
        let o = self.book.get_mut(&cid(old)).unwrap();
        o.request_replace(Timestamp::default())
            .expect("a working order");
        let intent = OrderIntent {
            kind: at(limit),
            ..o.intent
        };
        self.track(cid(new), intent);
        self.venue
            .execute(&Command::Replace {
                strategy: StrategyId(0),
                cid: cid(old),
                new_cid: cid(new),
                qty: intent.qty,
                kind: intent.kind,
            })
            .await
            .unwrap();
    }

    /// Books every report until none has come for a while, and returns
    /// them.
    async fn settle(&mut self) -> Vec<(ClientOrderId, OrderUpdate)> {
        let mut seen = vec![];
        while let Ok(Some(e)) =
            tokio::time::timeout(Duration::from_millis(400), self.rx.recv()).await
        {
            if let EventKind::Order(o) = e {
                self.book_one(o.cid, &o.update);
                seen.push((o.cid, o.update));
            }
        }
        seen
    }

    fn book_one(&mut self, c: ClientOrderId, u: &OrderUpdate) {
        let o = self.book.get_mut(&c).expect("an order of ours");
        let was = o.status();
        let r = o.apply(u, Timestamp::default());
        assert!(
            !matches!(r, UpdateOutcome::Invalid(_)),
            "{c} was {was:?}, then {u:?}: {r:?}"
        );
    }
}

/// How often order `n` was accepted in `seen`.
fn accepted(seen: &[(ClientOrderId, OrderUpdate)], n: u128) -> usize {
    seen.iter()
        .filter(|(c, u)| *c == cid(n) && *u == OrderUpdate::Accepted)
        .count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replacement_nothing_is_reported_on_can_be_replaced_again() {
    let mut r = Rig::start(Script::default()).await;
    for (old, limit) in [(1, dec!(0.42)), (2, dec!(0.41)), (3, dec!(0.40))] {
        r.replace(old, old + 1, limit).await;
        let seen = r.settle().await;
        assert_eq!(
            seen,
            vec![
                (
                    cid(old),
                    OrderUpdate::Replaced {
                        new_cid: cid(old + 1)
                    }
                ),
                (cid(old + 1), OrderUpdate::Accepted),
            ]
        );
        assert_eq!(r.status(old), OrderStatus::Replaced);
        assert_eq!(r.status(old + 1), OrderStatus::Accepted);
    }
    assert_eq!(r.ex.lock().unwrap().limits, ["0.42", "0.41", "0.4"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replacement_reported_new_is_accepted_whichever_comes_first() {
    let new = Some(("new", "new"));
    // As crypto does it: the stream's own `new` is the one acceptance.
    let mut r = Rig::start(Script {
        before: new,
        after: None,
    })
    .await;
    r.replace(1, 2, dec!(0.42)).await;
    assert_eq!(accepted(&r.settle().await, 2), 1);
    r.replace(2, 3, dec!(0.41)).await;
    r.settle().await;
    assert_eq!(r.status(3), OrderStatus::Accepted);

    // After the `replaced`, it repeats ours.
    let mut r = Rig::start(Script {
        before: None,
        after: new,
    })
    .await;
    r.replace(1, 2, dec!(0.42)).await;
    assert_eq!(accepted(&r.settle().await, 2), 2);
    r.replace(2, 3, dec!(0.41)).await;
    r.settle().await;
    assert_eq!(r.status(3), OrderStatus::Accepted);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replacement_that_already_ended_is_not_accepted() {
    for (event, status, want) in [
        ("fill", "filled", OrderStatus::Filled),
        ("canceled", "canceled", OrderStatus::Canceled),
        ("rejected", "rejected", OrderStatus::Rejected),
        ("expired", "expired", OrderStatus::Expired),
    ] {
        let mut r = Rig::start(Script {
            before: Some((event, status)),
            after: None,
        })
        .await;
        r.replace(1, 2, dec!(0.42)).await;
        assert_eq!(accepted(&r.settle().await, 2), 0, "{event}");
        assert_eq!(r.status(1), OrderStatus::Replaced, "{event}");
        assert_eq!(r.status(2), want, "{event}");
    }
}

/// Missed by the stream, a replace is found by the catch-up. Alpaca may
/// still show the replacement as pending then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_catch_up_accepts_a_replacement_still_shown_as_pending() {
    let mut r = Rig::start(Script::default()).await;
    {
        let mut ex = r.ex.lock().unwrap();
        ex.quiet = true;
        ex.fresh = Some("pending_new");
    }
    r.replace(1, 2, dec!(0.42)).await;
    r.venue.gap_fill().await;
    assert_eq!(accepted(&r.settle().await, 2), 1);
    assert_eq!(r.status(1), OrderStatus::Replaced);
    assert_eq!(r.status(2), OrderStatus::Accepted);
}

/// Asked about first (as after a call with an unknown outcome), a
/// replacement that has filled is not accepted by a `replaced` that comes
/// later. One that still works is: whoever asked may not have passed the
/// answer on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_that_closes_a_replacement_counts_as_a_report() {
    for (status, want) in [("filled", 0), ("new", 1)] {
        let mut r = Rig::start(Script::default()).await;
        {
            let mut ex = r.ex.lock().unwrap();
            ex.quiet = true;
            ex.fresh = Some(status);
        }
        r.replace(1, 2, dec!(0.42)).await;
        let s = r.venue.order_state(cid(2)).await.unwrap().unwrap();
        assert_eq!(s.open, status == "new");
        for u in &s.updates {
            r.book_one(cid(2), u);
        }
        {
            let mut ex = r.ex.lock().unwrap();
            ex.quiet = false;
            ex.emit("replaced", 0);
        }
        assert_eq!(accepted(&r.settle().await, 2), want, "{status}");
        assert_eq!(r.status(1), OrderStatus::Replaced, "{status}");
    }
}
