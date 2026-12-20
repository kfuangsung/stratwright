//! The Kraken adapter passes the venue kit against a mock Kraken: a small
//! matching engine behind Kraken's private REST methods and the WebSocket
//! v2 `executions` channel. The mock checks every request's signature and
//! nonce, so signing is tested over the wire too.
//!
//! The mock follows Kraken's documented formats; where the docs leave a
//! detail open (the exact duplicate-id error text), it is marked.

use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Router,
    body::Bytes,
    extract::{
        Path, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use stratwright_core::{
    EventKind, Instrument, InstrumentId, Instruments, Money, Price, TimeInForce,
};
use stratwright_kraken::{KrakenConfig, KrakenKey, KrakenVenue};
use stratwright_live::{LiveConfig, channels};
use stratwright_venue_tests::{Harness, SPY, run_all};
use tokio::sync::mpsc;

const SECRET: &str =
    "kQH5HW/8p1uGOVjbgWA7FunAmGO8lsSUXNsu3eow76sz84Q18fWxnyRzBHCd3pd5nE9qa99HAZtuZuj6F1huXg==";

fn key() -> KrakenKey {
    KrakenKey::new("mock-key", SECRET).unwrap()
}

fn num(d: Decimal) -> Value {
    json!(d.to_string().parse::<f64>().unwrap())
}

#[derive(Debug, Clone)]
struct MOrder {
    txid: String,
    cid: String,
    buy: bool,
    qty: Decimal,
    limit: Option<Decimal>,
    filled: Decimal,
    cost: Decimal,
    fee: Decimal,
    /// Kraken's REST status: open, closed (filled), canceled.
    status: &'static str,
    userref: i64,
}

impl MOrder {
    fn open(&self) -> bool {
        self.status == "open"
    }

    fn avg(&self) -> Decimal {
        if self.filled.is_zero() {
            Decimal::ZERO
        } else {
            (self.cost / self.filled).normalize()
        }
    }

    fn rest(&self) -> Value {
        json!({
            "refid": null, "userref": self.userref, "cl_ord_id": self.cid, "status": self.status,
            "opentm": 1796970000.0, "vol": self.qty.to_string(), "vol_exec": self.filled.to_string(),
            "cost": self.cost.to_string(), "fee": self.fee.to_string(), "price": self.avg().to_string(),
            "descr": {
                "pair": "XBTUSD", "type": if self.buy { "buy" } else { "sell" },
                "ordertype": if self.limit.is_some() { "limit" } else { "market" },
                "price": self.limit.unwrap_or_default().to_string(), "price2": "0"
            }
        })
    }

    fn ws_order_status(&self) -> &'static str {
        match self.status {
            "closed" => "filled",
            "canceled" => "canceled",
            _ if self.filled > Decimal::ZERO => "partially_filled",
            _ => "new",
        }
    }

    fn exec(&self, exec_type: &str) -> Value {
        json!({
            "order_id": self.txid, "cl_ord_id": self.cid, "order_userref": self.userref, "exec_type": exec_type,
            "order_status": self.ws_order_status(), "symbol": "BTC/USD",
            "side": if self.buy { "buy" } else { "sell" },
            "order_type": if self.limit.is_some() { "limit" } else { "market" },
            "order_qty": num(self.qty), "cum_qty": num(self.filled), "cum_cost": num(self.cost),
            "avg_price": num(self.avg()), "timestamp": "2026-12-11T07:00:00.000000Z"
        })
    }
}

#[derive(Debug, Default)]
struct Ex {
    orders: Vec<MOrder>,
    bid: Decimal,
    ask: Decimal,
    size: Decimal,
    ws: Vec<mpsc::UnboundedSender<String>>,
    ws_down: bool,
    next: u64,
    tokens: Vec<String>,
    last_nonce: BTreeMap<String, u64>,
    bad_signatures: u32,
}

type Shared = Arc<Mutex<Ex>>;

impl Ex {
    fn send(&mut self, kind: &str, data: Vec<Value>) {
        let m = json!({"channel": "executions", "type": kind, "data": data}).to_string();
        self.ws.retain(|tx| tx.send(m.clone()).is_ok());
    }

    /// Fills what the quote allows: buys at the ask (limit at or above
    /// it), sells at the bid, up to the quoted size.
    fn match_one(&mut self, i: usize) {
        let (bid, ask) = (self.bid, self.ask);
        let o = &self.orders[i];
        if !o.open() || ask.is_zero() {
            return;
        }
        let px = if o.buy { ask } else { bid };
        let ok = match o.limit {
            None => true,
            Some(l) => (o.buy && l >= px) || (!o.buy && l <= px),
        };
        let q = (o.qty - o.filled).min(self.size);
        if !ok || q <= Decimal::ZERO {
            return;
        }
        self.size -= q;
        self.next += 1;
        let exec_id = format!("T{}", self.next);
        let o = &mut self.orders[i];
        let fee = (q * px * Decimal::new(40, 4)).round_dp(4);
        o.filled += q;
        o.cost += q * px;
        o.fee += fee;
        if o.filled == o.qty {
            o.status = "closed";
        }
        let mut e = o.exec("trade");
        e["exec_id"] = json!(exec_id);
        e["last_qty"] = num(q);
        e["last_price"] = num(px);
        e["fees"] = json!([{"asset": "USD", "qty": num(fee)}]);
        self.send("update", vec![e]);
    }
}

fn fail(msg: &str) -> Response {
    axum::Json(json!({"error": [msg], "result": {}})).into_response()
}

fn ok(v: Value) -> Response {
    axum::Json(json!({"error": [], "result": v})).into_response()
}

fn form(body: &str) -> BTreeMap<String, String> {
    body.split('&')
        .filter_map(|kv| kv.split_once('='))
        .map(|(k, v)| {
            let mut out = String::new();
            let b = v.as_bytes();
            let mut i = 0;
            while i < b.len() {
                if b[i] == b'%' && i + 2 < b.len() + 1 {
                    let h = std::str::from_utf8(&b[i + 1..i + 3]).unwrap();
                    out.push(u8::from_str_radix(h, 16).unwrap() as char);
                    i += 3;
                } else {
                    out.push(b[i] as char);
                    i += 1;
                }
            }
            (k.to_string(), out)
        })
        .collect()
}

async fn private(
    State(ex): State<Shared>,
    Path(method): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let body = String::from_utf8(body.to_vec()).unwrap();
    let f = form(&body);
    let nonce: u64 = f.get("nonce").and_then(|n| n.parse().ok()).unwrap_or(0);
    let path = format!("/0/private/{method}");
    let sig = headers
        .get("API-Sign")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let mut ex = ex.lock().unwrap();
    if headers.get("API-Key").and_then(|v| v.to_str().ok()) != Some("mock-key")
        || sig != key().sign(&path, nonce, &body)
    {
        ex.bad_signatures += 1;
        return fail("EAPI:Invalid signature");
    }
    let last = ex.last_nonce.entry("mock-key".into()).or_insert(0);
    if nonce <= *last {
        return fail("EAPI:Invalid nonce");
    }
    *last = nonce;
    match method.as_str() {
        "GetWebSocketsToken" => {
            ex.next += 1;
            let t = format!("tok-{}", ex.next);
            ex.tokens.push(t.clone());
            ok(json!({"token": t, "expires": 900}))
        }
        "Balance" => ok(json!({"ZUSD": "100000.0000", "XXBT": "0.0000000000"})),
        "AddOrder" => {
            let (Some(cid), Some(qty)) = (
                f.get("cl_ord_id"),
                f.get("volume").and_then(|v| v.parse::<Decimal>().ok()),
            ) else {
                return fail("EGeneral:Invalid arguments");
            };
            if f.get("pair").map(String::as_str) != Some("XBTUSD") {
                return fail("EQuery:Unknown asset pair");
            }
            let limit = f.get("price").and_then(|p| p.parse::<Decimal>().ok());
            if limit.is_some_and(|l| l.scale() > 2) {
                return fail(
                    "EOrder:Invalid price:XBTUSD price can only be specified up to 2 decimals.",
                );
            }
            // [unverified] The exact text Kraken uses for a reused id.
            if ex.orders.iter().any(|o| o.cid == *cid && o.open()) {
                return fail("EOrder:Duplicate cl_ord_id");
            }
            ex.next += 1;
            let o = MOrder {
                txid: format!("O{:05}-MOCK-{:05}", ex.next, ex.next),
                cid: cid.clone(),
                buy: f.get("type").map(String::as_str) == Some("buy"),
                qty,
                limit,
                filled: Decimal::ZERO,
                cost: Decimal::ZERO,
                fee: Decimal::ZERO,
                status: "open",
                userref: f.get("userref").and_then(|u| u.parse().ok()).unwrap_or(0),
            };
            let txid = o.txid.clone();
            let (pending, new) = (o.exec("pending_new"), o.exec("new"));
            ex.orders.push(o);
            ex.send("update", vec![pending]);
            ex.send("update", vec![new]);
            let i = ex.orders.len() - 1;
            ex.match_one(i);
            ok(json!({"descr": {"order": "mock"}, "txid": [txid]}))
        }
        "CancelOrder" => {
            let want = f
                .get("txid")
                .or(f.get("cl_ord_id"))
                .cloned()
                .unwrap_or_default();
            let Some(i) = ex
                .orders
                .iter()
                .position(|o| o.txid == want || o.cid == want)
            else {
                return fail("EOrder:Unknown order");
            };
            if !ex.orders[i].open() {
                return fail("EOrder:Unknown order");
            }
            ex.orders[i].status = "canceled";
            let e = ex.orders[i].exec("canceled");
            ex.send("update", vec![e]);
            ok(json!({"count": 1}))
        }
        "QueryOrders" => {
            let mut out = serde_json::Map::new();
            for t in f
                .get("txid")
                .map(|s| s.split(',').collect::<Vec<_>>())
                .unwrap_or_default()
            {
                if let Some(o) = ex.orders.iter().find(|o| o.txid == t) {
                    out.insert(o.txid.clone(), o.rest());
                }
            }
            if out.is_empty() {
                return fail("EOrder:Invalid order");
            }
            ok(Value::Object(out))
        }
        "OpenOrders" | "ClosedOrders" => {
            let open = method == "OpenOrders";
            let mut out = serde_json::Map::new();
            for o in ex.orders.iter().filter(|o| o.open() == open) {
                if f.get("cl_ord_id").is_none_or(|c| *c == o.cid) {
                    out.insert(o.txid.clone(), o.rest());
                }
            }
            let n = out.len();
            if open {
                ok(json!({"open": out}))
            } else {
                ok(json!({"closed": out, "count": n}))
            }
        }
        _ => fail("EGeneral:Unknown method"),
    }
}

async fn ws(State(ex): State<Shared>, up: WebSocketUpgrade) -> Response {
    if ex.lock().unwrap().ws_down {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    up.on_upgrade(move |s| session(ex, s))
}

async fn session(ex: Shared, mut s: WebSocket) {
    // The subscribe must carry a token REST handed out.
    let Some(Ok(Message::Text(t))) = s.recv().await else {
        return;
    };
    let v: Value = serde_json::from_str(t.as_str()).unwrap_or(Value::Null);
    let p = &v["params"];
    let good = p["channel"] == "executions"
        && p["token"]
            .as_str()
            .is_some_and(|t| ex.lock().unwrap().tokens.iter().any(|x| x == t));
    let reply = json!({"method": "subscribe", "success": good, "result": {"channel": "executions"},
        "error": if good { Value::Null } else { json!("EAccount:Invalid token") }});
    if s.send(Message::Text(reply.to_string().into()))
        .await
        .is_err()
        || !good
    {
        return;
    }
    let (tx, mut rx) = mpsc::unbounded_channel();
    {
        let mut e = ex.lock().unwrap();
        let snap: Vec<Value> = e
            .orders
            .iter()
            .filter(|o| o.open())
            .map(|o| o.exec("new"))
            .collect();
        let m = json!({"channel": "executions", "type": "snapshot", "data": snap}).to_string();
        let _ = tx.send(m);
        e.ws.push(tx);
    }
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

fn instruments() -> Instruments {
    let mut i = Instruments::new();
    i.intern(Instrument {
        tick: Price(Decimal::new(1, 2)),
        ..Instrument::with_defaults(InstrumentId::crypto("BTC", "USD"))
    });
    i
}

struct KrakenHarness {
    ex: Shared,
    addr: SocketAddr,
    venue: Arc<KrakenVenue>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    rx: mpsc::UnboundedReceiver<EventKind>,
}

async fn adapter(
    addr: SocketAddr,
) -> (
    Arc<KrakenVenue>,
    Vec<tokio::task::JoinHandle<()>>,
    mpsc::UnboundedReceiver<EventKind>,
) {
    let (tx, rx) = mpsc::unbounded_channel();
    let lc = LiveConfig::new(0, std::env::temp_dir().join("unused.jsonl"));
    let (h, _inputs) = channels(&lc);
    let mut cfg = KrakenConfig::new(Money(Decimal::from(1_000_000)));
    cfg.rest_url = Some(format!("http://{addr}"));
    cfg.ws_auth_url = Some(format!("ws://{addr}/v2"));
    cfg.market_data = false;
    let v = KrakenVenue::new(key(), cfg, instruments(), tx, h.market.clone()).unwrap();
    let tasks = v.spawn();
    tokio::time::sleep(Duration::from_millis(300)).await;
    (v, tasks, rx)
}

impl KrakenHarness {
    async fn start() -> Self {
        let ex: Shared = Arc::default();
        let app = Router::new()
            .route("/v2", get(ws))
            .route("/0/private/{method}", post(private))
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

fn d(x: f64) -> Decimal {
    Decimal::from_f64_retain(x).unwrap().round_dp(8).normalize()
}

impl Harness for KrakenHarness {
    type V = KrakenVenue;
    const TIF: TimeInForce = TimeInForce::Gtc;

    fn venue(&self) -> Arc<KrakenVenue> {
        self.venue.clone()
    }

    fn reports(&mut self) -> &mut mpsc::UnboundedReceiver<EventKind> {
        &mut self.rx
    }

    async fn quote(&mut self, bid: f64, ask: f64, size: f64) {
        self.venue.note_touch(SPY, bid, ask);
        let mut ex = self.ex.lock().unwrap();
        (ex.bid, ex.ask, ex.size) = (d(bid), d(ask), d(size));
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
async fn kraken_adapter_passes_the_venue_kit() {
    let mut h = KrakenHarness::start().await;
    let failed = run_all(&mut h).await;
    assert!(failed.is_empty(), "{failed:#?}");
    assert_eq!(
        h.ex.lock().unwrap().bad_signatures,
        0,
        "every request was signed correctly"
    );
}

/// Another program on the same key places an order with a UUID client id
/// but without our `userref`: its reports never reach the engine, and the
/// snapshot names it by txid, while ours carries the `sw-` id the
/// reconciler parses.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreign_orders_are_left_alone() {
    use stratwright_core::{ClientOrderId, Command, OrderIntent, OrderKind, Qty, Side, StrategyId};
    use stratwright_live::{Venue, parse_cid};
    let mut h = KrakenHarness::start().await;
    h.quote(498.0, 500.0, 100.0).await;
    let mine = ClientOrderId::from_random_bits(0xA1);
    let intent = OrderIntent {
        sym: SPY,
        side: Side::Buy,
        qty: Qty(Decimal::ONE),
        kind: OrderKind::Limit {
            limit: Price(Decimal::from(480)),
        },
        tif: TimeInForce::Gtc,
        extended_hours: false,
        position_intent: None,
    };
    h.venue
        .execute(&Command::Submit {
            strategy: StrategyId(0),
            cid: mine,
            intent,
        })
        .await
        .unwrap();
    let foreign = ClientOrderId::from_random_bits(0xF0);
    {
        let mut ex = h.ex.lock().unwrap();
        let o = MOrder {
            txid: "OFOREIGN-0000-000001".into(),
            cid: foreign.to_string(),
            buy: true,
            qty: Decimal::ONE,
            limit: Some(Decimal::from(470)),
            filled: Decimal::ZERO,
            cost: Decimal::ZERO,
            fee: Decimal::ZERO,
            status: "open",
            userref: 0,
        };
        let e = o.exec("new");
        ex.orders.push(o);
        ex.send("update", vec![e]);
        let i = ex.orders.len() - 1;
        // It fills, and the stream says so.
        ex.orders[i].limit = Some(Decimal::from(600));
        ex.match_one(i);
    }
    // A reconnect replays a snapshot that also holds it.
    h.disconnect().await;
    h.reconnect().await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let mut seen_mine = false;
    while let Ok(k) = h.rx.try_recv() {
        if let EventKind::Order(o) = k {
            assert_ne!(o.cid, foreign, "a foreign order reached the engine: {o:?}");
            seen_mine |= o.cid == mine;
        }
    }
    assert!(seen_mine);
    assert_eq!(h.venue.order_state(foreign).await.unwrap(), None);
    let snap = h.venue.snapshot().await.unwrap();
    let ids: Vec<&str> = snap
        .open_orders
        .iter()
        .map(|o| o.client_id.as_str())
        .collect();
    assert!(ids.iter().any(|c| parse_cid(c) == Some(mine)), "{ids:?}");
    assert!(
        !ids.iter().any(|c| parse_cid(c) == Some(foreign)),
        "{ids:?}"
    );
}
