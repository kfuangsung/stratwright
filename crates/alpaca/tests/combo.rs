//! Combos go to Alpaca as one multi-leg (`mleg`) order, and come back as
//! each leg's own reports: against a mock Alpaca that keeps mleg orders,
//! nests their legs on request, and streams the parent's updates (without
//! legs, so the adapter must ask).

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
    ClientOrderId, Command, EventKind, Instrument, InstrumentId, Instruments, Money, OrderIntent,
    OrderKind, OrderUpdate, Price, Qty, RejectReason, Side, StrategyId, SymbolId, TimeInForce,
};
use stratwright_live::{LiveConfig, Venue, VenueError, channels, render_cid};
use tokio::sync::mpsc;

const LOW: &str = "SPY261218P00590000";
const HIGH: &str = "SPY261218P00600000";

#[derive(Debug, Clone)]
struct Mleg {
    id: String,
    cid: String,
    body: Value,
    status: &'static str,
    /// Per-leg fill price once filled, by symbol.
    fills: BTreeMap<String, String>,
}

impl Mleg {
    fn open(&self) -> bool {
        matches!(self.status, "new" | "accepted")
    }

    fn json(&self, nested: bool) -> Value {
        let qty = self.body["qty"].as_str().unwrap().to_owned();
        let filled = if self.status == "filled" {
            qty.clone()
        } else {
            "0".into()
        };
        let legs: Vec<Value> = self.body["legs"]
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
            .map(|(i, l)| {
                let sym = l["symbol"].as_str().unwrap();
                let ratio: Decimal = l["ratio_qty"].as_str().unwrap().parse().unwrap();
                let units: Decimal = qty.parse().unwrap();
                let lq = (ratio * units).to_string();
                json!({
                    "id": format!("{}{i}", &self.id[..35]),
                    "client_order_id": format!("alpaca-made-{i}"),
                    "created_at": "2026-12-10T15:00:00Z",
                    "symbol": sym, "asset_class": "us_option",
                    "qty": lq, "ratio_qty": l["ratio_qty"],
                    "filled_qty": if self.status == "filled" { lq.clone() } else { "0".into() },
                    "filled_avg_price": self.fills.get(sym),
                    "order_class": "mleg", "type": "market", "side": l["side"],
                    "time_in_force": "day", "status": self.status, "extended_hours": false
                })
            })
            .collect();
        // Alpaca lists legs in its own order: reversed here on purpose.
        let legs: Vec<Value> = legs.into_iter().rev().collect();
        json!({
            "id": self.id, "client_order_id": self.cid,
            "created_at": "2026-12-10T15:00:00Z", "symbol": "", "asset_class": "",
            "qty": qty, "filled_qty": filled, "filled_avg_price": null,
            "order_class": "mleg", "type": self.body["type"],
            "limit_price": self.body["limit_price"], "time_in_force": "day",
            "status": self.status, "extended_hours": false,
            "legs": if nested { Value::Array(legs) } else { Value::Null }
        })
    }
}

#[derive(Debug, Default)]
struct Ex {
    orders: Vec<Mleg>,
    ws: Vec<mpsc::UnboundedSender<String>>,
    next: u64,
    /// Each order list's query, its pairs sorted.
    lists: Vec<String>,
    /// Cancels are taken, then refused on the stream.
    refuse_cancel: bool,
    /// What a lookup by id answers instead of the order.
    by_id: Option<StatusCode>,
}

type Shared = Arc<Mutex<Ex>>;

impl Ex {
    fn emit(&mut self, event: &str, i: usize) {
        let o = self.orders[i].json(false);
        let msg =
            json!({"stream": "trade_updates", "data": {"event": event, "order": o}}).to_string();
        self.ws.retain(|tx| tx.send(msg.clone()).is_ok());
    }

    fn fill(&mut self, i: usize, px: &[(&str, &str)]) {
        let o = &mut self.orders[i];
        o.status = "filled";
        o.fills = px
            .iter()
            .map(|(s, p)| ((*s).to_owned(), (*p).to_owned()))
            .collect();
        self.emit("fill", i);
    }
    /// Fills order `i` without a word on the stream.
    fn fill_quietly(&mut self, i: usize, px: &[(&str, &str)]) {
        let o = &mut self.orders[i];
        o.status = "filled";
        o.fills = px
            .iter()
            .map(|(s, p)| ((*s).to_owned(), (*p).to_owned()))
            .collect();
    }
}

fn err(code: StatusCode, m: &str) -> Response {
    (code, axum::Json(json!({"code": 42210000, "message": m}))).into_response()
}

async fn rest(State(ex): State<Shared>, method: Method, uri: Uri, body: Bytes) -> Response {
    let path = uri.path().to_owned();
    let query = uri.query().unwrap_or("").to_owned();
    let nested = query.contains("nested=true");
    let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let mut ex = ex.lock().unwrap();
    let ok = |v: Value| (StatusCode::OK, axum::Json(v)).into_response();
    match (method.as_str(), path.as_str()) {
        ("GET", "/v2/account") => ok(json!({
            "id": "11111111-1111-4111-8111-111111111111",
            "account_number": "PA0MOCK", "status": "ACTIVE",
            "cash": "100000", "equity": "100000"
        })),
        ("GET", "/v2/positions") => ok(json!([])),
        ("POST", "/v2/orders") => {
            assert_eq!(body["order_class"], "mleg", "{body}");
            ex.next += 1;
            let id = format!("00000000-0000-4000-8000-{:012x}", ex.next);
            let cid = body["client_order_id"].as_str().unwrap().to_owned();
            ex.orders.push(Mleg {
                id,
                cid,
                body,
                status: "new",
                fills: BTreeMap::new(),
            });
            let i = ex.orders.len() - 1;
            ex.emit("new", i);
            ok(ex.orders[i].json(false))
        }
        // Single orders only: a combo's legs are not orders of ours.
        ("GET", "/v2/orders:by_client_order_id") => err(StatusCode::NOT_FOUND, "order not found"),
        ("GET", "/v2/orders") => {
            let mut pairs: Vec<&str> = query.split('&').collect();
            pairs.sort_unstable();
            ex.lists.push(pairs.join("&"));
            let all = query.contains("status=all");
            ok(Value::Array(
                ex.orders
                    .iter()
                    .filter(|o| all || o.open())
                    .map(|o| o.json(nested))
                    .collect(),
            ))
        }
        (m, p) if p.starts_with("/v2/orders/") => {
            let id = p.trim_start_matches("/v2/orders/");
            let Some(i) = ex.orders.iter().position(|o| o.id == id) else {
                return err(StatusCode::NOT_FOUND, "order not found");
            };
            match m {
                "GET" => match ex.by_id {
                    Some(code) => err(code, "lookup refused"),
                    None => ok(ex.orders[i].json(nested)),
                },
                "DELETE" if ex.refuse_cancel => {
                    ex.emit("order_cancel_rejected", i);
                    StatusCode::NO_CONTENT.into_response()
                }
                "DELETE" if ex.orders[i].open() => {
                    ex.orders[i].status = "canceled";
                    ex.emit("canceled", i);
                    StatusCode::NO_CONTENT.into_response()
                }
                "DELETE" => err(StatusCode::UNPROCESSABLE_ENTITY, "order is not cancelable"),
                _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
            }
        }
        _ => err(StatusCode::NOT_FOUND, "not found"),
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
        if s.recv().await.is_none()
            || s.send(Message::Text(reply.to_string().into()))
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

fn instruments() -> Instruments {
    let mut i = Instruments::new();
    for occ in [LOW, HIGH, "QQQ261218P00500000"] {
        i.intern(Instrument::with_defaults(
            InstrumentId::parse_occ(occ).unwrap(),
        ));
    }
    i
}

const S_LOW: SymbolId = SymbolId(0);
const S_HIGH: SymbolId = SymbolId(1);
const S_QQQ: SymbolId = SymbolId(2);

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
            max_order_notional: Money(Decimal::from(500)),
            blocked: ["QQQ".to_owned()].into(),
        },
        stock_feed: alpacars::data::enums::DataFeed::Iex,
        trading_url: Some(format!("http://{addr}")),
        trading_stream_url: Some(format!("ws://{addr}/stream")),
        data_stream_url: None,
        market_data: false,
        data_url: None,
        bar_adjustment: None,
    };
    let v = AlpacaVenue::connect_paper(
        Credentials::new("PKMOCKMOCKMOCK", "mock-secret"),
        cfg,
        instruments(),
        tx,
        h.market.clone(),
    )
    .await
    .unwrap();
    for (s, b, a) in [(S_LOW, 1.0, 1.1), (S_HIGH, 1.4, 1.5), (S_QQQ, 1.0, 1.1)] {
        v.note_touch(s, b, a);
    }
    let tasks = v.spawn();
    tokio::time::sleep(Duration::from_millis(300)).await;
    (v, tasks, rx)
}

fn cid(n: u128) -> ClientOrderId {
    ClientOrderId::from_random_bits(n * 0x1_0000_0001)
}

/// Sell the 600 put, buy the 590: a put credit spread of `units`.
fn spread(a: ClientOrderId, b: ClientOrderId, units: Decimal, low: SymbolId) -> Command {
    let leg = |sym, side| OrderIntent {
        sym,
        side,
        qty: Qty(units),
        kind: OrderKind::Market,
        tif: TimeInForce::Day,
        extended_hours: false,
        position_intent: None,
    };
    Command::SubmitCombo {
        strategy: StrategyId(0),
        combo: a,
        legs: vec![(a, leg(S_HIGH, Side::Sell)), (b, leg(low, Side::Buy))],
        units: Qty(units),
        net_limit: Some(Price(dec!(-0.35))),
        tif: TimeInForce::Day,
    }
}

type Is = fn(&OrderUpdate) -> bool;

/// Reports until `want` has arrived for every id (or 3 s pass).
async fn until(
    rx: &mut mpsc::UnboundedReceiver<EventKind>,
    want: &[(ClientOrderId, Is)],
) -> Vec<(ClientOrderId, OrderUpdate)> {
    let mut seen = vec![];
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(k) = rx.recv().await {
            if let EventKind::Order(o) = k {
                seen.push((o.cid, o.update));
            }
            if want
                .iter()
                .all(|(c, f)| seen.iter().any(|(s, u)| s == c && f(u)))
            {
                return;
            }
        }
    })
    .await;
    seen
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn combos_trade_as_one_mleg_order_and_report_per_leg() {
    let ex: Shared = Arc::default();
    let app = Router::new()
        .route("/stream", get(stream))
        .fallback(rest)
        .with_state(ex.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let (v, tasks, mut rx) = adapter(addr).await;
    let accepted: fn(&OrderUpdate) -> bool = |u| matches!(u, OrderUpdate::Accepted);
    let filled: fn(&OrderUpdate) -> bool = |u| matches!(u, OrderUpdate::Fill { .. });
    let canceled: fn(&OrderUpdate) -> bool = |u| matches!(u, OrderUpdate::Canceled);

    // One order at Alpaca, both legs accepted (the stream's update has no
    // legs: the adapter asks for them).
    let (a, b) = (cid(1), cid(2));
    v.execute(&spread(a, b, dec!(1), S_LOW)).await.unwrap();
    let seen = until(&mut rx, &[(a, accepted), (b, accepted)]).await;
    assert!(seen.iter().any(|(c, u)| *c == b && accepted(u)), "{seen:?}");
    {
        let ex = ex.lock().unwrap();
        assert_eq!(ex.orders.len(), 1);
        let body = &ex.orders[0].body;
        assert_eq!(body["limit_price"], "-0.35");
        assert_eq!(body["legs"][0]["symbol"], LOW);
        assert_eq!(body["legs"][0]["side"], "buy");
    }

    // Each leg fills at its own price.
    ex.lock().unwrap().fill(0, &[(LOW, "1.05"), (HIGH, "1.45")]);
    let seen = until(&mut rx, &[(a, filled), (b, filled)]).await;
    let px = |c| {
        seen.iter().find_map(|(s, u)| match u {
            OrderUpdate::Fill {
                avg_px, cum_qty, ..
            } if *s == c => Some((avg_px.0, cum_qty.0)),
            _ => None,
        })
    };
    assert_eq!(px(a), Some((dec!(1.45), dec!(1))), "{seen:?}");
    assert_eq!(px(b), Some((dec!(1.05), dec!(1))));

    // A cancel of either leg cancels the order; both legs hear it.
    let (c, d) = (cid(3), cid(4));
    v.execute(&spread(c, d, dec!(1), S_LOW)).await.unwrap();
    until(&mut rx, &[(c, accepted), (d, accepted)]).await;
    let refused = v
        .execute(&Command::Replace {
            strategy: StrategyId(0),
            cid: d,
            new_cid: cid(9),
            qty: Qty(dec!(1)),
            kind: OrderKind::Market,
        })
        .await;
    assert!(
        matches!(
            refused,
            Err(VenueError::Rejected(RejectReason::Unsupported(_)))
        ),
        "{refused:?}"
    );
    v.execute(&Command::Cancel {
        strategy: StrategyId(0),
        cid: d,
    })
    .await
    .unwrap();
    let seen = until(&mut rx, &[(c, canceled), (d, canceled)]).await;
    assert!(seen.iter().any(|(s, u)| *s == c && canceled(u)), "{seen:?}");

    // The paper guard checks every leg: a blocked underlying, or a leg over
    // the cap at its far touch, never reaches Alpaca.
    let blocked = v.execute(&spread(cid(5), cid(6), dec!(1), S_QQQ)).await;
    assert!(
        matches!(blocked, Err(VenueError::Rejected(RejectReason::Risk(_)))),
        "{blocked:?}"
    );
    let big = v.execute(&spread(cid(5), cid(6), dec!(4), S_LOW)).await;
    assert!(
        matches!(big, Err(VenueError::Rejected(RejectReason::Risk(_)))),
        "{big:?}"
    );
    assert_eq!(ex.lock().unwrap().orders.len(), 2);

    // Restart with a combo still working: the new process finds its legs by
    // their ids alone, in a snapshot and when asked.
    let (e, f) = (cid(7), cid(8));
    v.execute(&spread(e, f, dec!(1), S_LOW)).await.unwrap();
    until(&mut rx, &[(e, accepted), (f, accepted)]).await;
    for t in tasks {
        t.abort();
    }
    let (v, _tasks, _rx) = adapter(addr).await;
    ex.lock().unwrap().lists.clear();
    let snap = v.snapshot().await.unwrap();
    assert_eq!(
        ex.lock().unwrap().lists,
        ["limit=500&nested=true&status=open"],
        "open orders, legs nested, one page"
    );
    let ids: Vec<&str> = snap
        .open_orders
        .iter()
        .map(|o| o.client_id.as_str())
        .collect();
    assert_eq!(ids.len(), 2, "{ids:?}");
    assert!(ids.contains(&render_cid(e).as_str()) && ids.contains(&render_cid(f).as_str()));
    let s = v.order_state(f).await.unwrap().expect("found by its id");
    assert!(s.open && s.updates == vec![OrderUpdate::Accepted], "{s:?}");
    assert!(v.order_state(cid(42)).await.unwrap().is_none());
    // A finished combo is found too, among all recent orders.
    ex.lock().unwrap().lists.clear();
    let s = v
        .order_state(a)
        .await
        .unwrap()
        .expect("found though filled");
    assert!(!s.open, "{s:?}");
    assert_eq!(
        ex.lock().unwrap().lists,
        ["limit=500&nested=true&status=all"]
    );
    // And can cancel it.
    v.execute(&Command::Cancel {
        strategy: StrategyId(0),
        cid: e,
    })
    .await
    .unwrap();
    let ex = ex.lock().unwrap();
    assert_eq!(ex.orders[2].status, "canceled");
    assert_eq!(
        ex.lists.len(),
        1,
        "the combo found before, not searched again"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn combo_reports_reach_the_right_legs() {
    let ex: Shared = Arc::default();
    let app = Router::new()
        .route("/stream", get(stream))
        .fallback(rest)
        .with_state(ex.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let (v, _tasks, mut rx) = adapter(addr).await;
    let accepted: fn(&OrderUpdate) -> bool = |u| matches!(u, OrderUpdate::Accepted);
    let filled: fn(&OrderUpdate) -> bool = |u| matches!(u, OrderUpdate::Fill { .. });
    let refused: fn(&OrderUpdate) -> bool = |u| matches!(u, OrderUpdate::CancelRejected);

    // A fill nothing streams reaches both legs anyway: two seconds after
    // the stream connects, the adapter asks about every combo still open.
    let (a, b) = (cid(1), cid(2));
    v.execute(&spread(a, b, dec!(1), S_LOW)).await.unwrap();
    until(&mut rx, &[(a, accepted), (b, accepted)]).await;
    ex.lock()
        .unwrap()
        .fill_quietly(0, &[(LOW, "1.05"), (HIGH, "1.45")]);
    let seen = until(&mut rx, &[(a, filled), (b, filled)]).await;
    for leg in [a, b] {
        assert!(
            seen.iter().any(|(c, u)| *c == leg && filled(u)),
            "{leg:?}: {seen:?}"
        );
    }

    // Asked about, each leg answers with its own fill.
    let px = |s: &stratwright_live::OrderState| {
        s.updates.iter().find_map(|u| match u {
            OrderUpdate::Fill { avg_px, .. } => Some(avg_px.0),
            _ => None,
        })
    };
    assert_eq!(
        px(&v.order_state(a).await.unwrap().unwrap()),
        Some(dec!(1.45))
    );
    assert_eq!(
        px(&v.order_state(b).await.unwrap().unwrap()),
        Some(dec!(1.05))
    );

    // A refused cancel is news only for the leg being cancelled.
    let (c, d) = (cid(3), cid(4));
    v.execute(&spread(c, d, dec!(1), S_LOW)).await.unwrap();
    until(&mut rx, &[(c, accepted), (d, accepted)]).await;
    ex.lock().unwrap().refuse_cancel = true;
    v.execute(&Command::Cancel {
        strategy: StrategyId(0),
        cid: d,
    })
    .await
    .unwrap();
    let seen = until(&mut rx, &[(d, refused)]).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut late = vec![];
    while let Ok(e) = rx.try_recv() {
        late.push(e);
    }
    let c_refused = seen.iter().any(|(s, u)| *s == c && refused(u))
        || late
            .iter()
            .any(|e| matches!(e, EventKind::Order(o) if o.cid == c && refused(&o.update)));
    assert!(!c_refused, "{seen:?} {late:?}");

    // The combo gone at Alpaca is no order; a failed lookup is an error.
    ex.lock().unwrap().by_id = Some(StatusCode::NOT_FOUND);
    assert_eq!(v.order_state(c).await, Ok(None));
    ex.lock().unwrap().by_id = Some(StatusCode::INTERNAL_SERVER_ERROR);
    assert!(matches!(
        v.order_state(c).await,
        Err(VenueError::Transient(_))
    ));
}
