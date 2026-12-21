//! Market data against a mock.
//!
//! - Streams: subscribed symbols get a stream per asset class (none for a
//!   class with nothing subscribed), each asking for quotes, trades and bars
//!   of its symbols; what arrives is delivered under the engine's ids, and
//!   symbols nobody subscribed are dropped.
//! - Polling: the latest quotes, when they have a bid and an ask at or above
//!   it, and each new minute bar once (the first seen only sets the mark).

use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Router,
    extract::{
        Path, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::get,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use stratwright_alpaca::{AdapterConfig, AlpacaVenue, Credentials, PaperGuard};
use stratwright_core::{
    Bar, ClientOrderId, Command, EventKind, Instrument, InstrumentId, Instruments, Money,
    OrderIntent, OrderKind, Qty, Quote, RejectReason, Side, StrategyId, SymbolId, TimeInForce,
    Trade,
};
use stratwright_live::{Inputs, LiveConfig, Venue, VenueError, channels};
use tokio::sync::mpsc;

const SPY: SymbolId = SymbolId(0);
const BTC: SymbolId = SymbolId(1);
const PUT: SymbolId = SymbolId(2);
const ETH: SymbolId = SymbolId(3);

/// Per stream path: its connections, the subscriptions asked for, and a
/// way to send it frames.
#[derive(Debug, Default)]
struct Streams {
    connections: BTreeMap<String, usize>,
    subscribed: BTreeMap<String, Value>,
    senders: BTreeMap<String, mpsc::UnboundedSender<String>>,
    /// For polling: the latest quote (bid, ask) and minute bar (its stamp,
    /// close) per Alpaca symbol.
    quotes: BTreeMap<String, (f64, f64)>,
    bars: BTreeMap<String, (String, f64)>,
}

type Shared = Arc<Mutex<Streams>>;
type Reports = mpsc::UnboundedReceiver<EventKind>;

async fn rest(State(ex): State<Shared>, uri: Uri) -> Response {
    let ok = |v: Value| (StatusCode::OK, axum::Json(v)).into_response();
    let path = uri.path();
    let ex = ex.lock().unwrap();
    // The latest quotes and bars of each asset class, all symbols known.
    let quotes = |crypto: bool| {
        let m: serde_json::Map<String, Value> = ex
            .quotes
            .iter()
            .filter(|(s, _)| s.contains('/') == crypto)
            .map(|(s, (bid, ask))| {
                let q = json!({"t": "2026-12-21T15:00:00Z", "bp": bid, "bs": 1.0, "ap": ask, "as": 2.0});
                (s.clone(), q)
            })
            .collect();
        ok(json!({ "quotes": m }))
    };
    let bars = |crypto: bool| {
        let m: serde_json::Map<String, Value> = ex
            .bars
            .iter()
            .filter(|(s, _)| s.contains('/') == crypto)
            .map(|(s, (t, c))| {
                let b = json!({"t": t, "o": 1.0, "h": 2.0, "l": 0.5, "c": c, "v": 10.0});
                (s.clone(), b)
            })
            .collect();
        ok(json!({ "bars": m }))
    };
    match path {
        "/v2/stocks/quotes/latest" => quotes(false),
        "/v1beta3/crypto/us/latest/quotes" => quotes(true),
        "/v2/stocks/bars/latest" => bars(false),
        "/v1beta3/crypto/us/latest/bars" => bars(true),
        // The account, for the paper check; the session clock may go
        // without.
        _ => ok(json!({
            "id": "11111111-1111-4111-8111-111111111111",
            "account_number": "PA0MOCK",
            "status": "ACTIVE",
            "cash": "100000",
            "equity": "100000"
        })),
    }
}

async fn stream(
    State(ex): State<Shared>,
    Path(path): Path<String>,
    ws: WebSocketUpgrade,
) -> Response {
    *ex.lock()
        .unwrap()
        .connections
        .entry(path.clone())
        .or_default() += 1;
    ws.on_upgrade(move |s| session(ex, path, s))
}

async fn session(ex: Shared, path: String, mut s: WebSocket) {
    // auth, then the subscription; the option stream speaks msgpack, and is
    // only counted.
    let Some(Ok(_auth)) = s.recv().await else {
        return;
    };
    let Some(Ok(Message::Text(sub))) = s.recv().await else {
        let _ = s.recv().await;
        return;
    };
    let sub: Value = serde_json::from_str(&sub).unwrap_or(Value::Null);
    let reply = json!([
        {"T": "success", "msg": "connected"},
        {"T": "success", "msg": "authenticated"},
        {"T": "subscription", "trades": sub["trades"], "quotes": sub["quotes"], "bars": sub["bars"]}
    ]);
    if s.send(Message::Text(reply.to_string().into()))
        .await
        .is_err()
    {
        return;
    }
    let (tx, mut rx) = mpsc::unbounded_channel();
    {
        let mut ex = ex.lock().unwrap();
        ex.subscribed.insert(path.clone(), sub);
        ex.senders.insert(path, tx);
    }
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
        .route("/{path}", get(stream))
        .fallback(rest)
        .with_state(ex.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (ex, addr)
}

/// The adapter, its market inputs, and its reports (kept open).
async fn connect(addr: SocketAddr) -> (Arc<AlpacaVenue>, Inputs, Reports) {
    connect_capped(addr, dec!(1_000_000)).await
}

/// As [`connect`], with the paper guard's notional cap per order.
async fn connect_capped(addr: SocketAddr, cap: Decimal) -> (Arc<AlpacaVenue>, Inputs, Reports) {
    let mut instruments = Instruments::new();
    for id in [
        InstrumentId::equity("SPY"),
        InstrumentId::crypto("BTC", "USD"),
        InstrumentId::parse_occ("SPY261218P00590000").unwrap(),
        InstrumentId::crypto("ETH", "USD"),
    ] {
        instruments.intern(Instrument::with_defaults(id));
    }
    let (tx, reports) = mpsc::unbounded_channel();
    let lc = LiveConfig::new(0, std::env::temp_dir().join("unused.jsonl"));
    let (h, inputs) = channels(&lc);
    let cfg = AdapterConfig {
        guard: PaperGuard {
            max_order_notional: Money(cap),
            blocked: Default::default(),
        },
        stock_feed: alpacars::data::enums::DataFeed::Iex,
        trading_url: Some(format!("http://{addr}")),
        trading_stream_url: None,
        data_stream_url: Some(format!("ws://{addr}")),
        market_data: false,
        data_url: Some(format!("http://{addr}")),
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
    (venue, inputs, reports)
}

async fn until(what: &str, mut ok: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !ok() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

fn send(ex: &Shared, path: &str, frame: Value) {
    let ex = ex.lock().unwrap();
    ex.senders[path].send(frame.to_string()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscribed_symbols_stream_quotes_trades_and_bars() {
    let (ex, addr) = mock().await;
    let (venue, mut inputs, _reports) = connect(addr).await;
    let _tasks = venue.spawn_market_data();
    for sym in [SPY, BTC] {
        venue.execute(&Command::Subscribe { sym }).await.unwrap();
    }
    until("both subscriptions", || {
        let ex = ex.lock().unwrap();
        ex.senders.contains_key("stocks") && ex.senders.contains_key("crypto")
    })
    .await;
    {
        let ex = ex.lock().unwrap();
        for (path, sym) in [("stocks", "SPY"), ("crypto", "BTC/USD")] {
            let sub = &ex.subscribed[path];
            for channel in ["quotes", "trades", "bars"] {
                assert_eq!(sub[channel], json!([sym]), "{path} {channel}");
            }
        }
        assert_eq!(
            ex.connections.get("options"),
            None,
            "no option stream with no option subscribed"
        );
    }

    send(
        &ex,
        "stocks",
        json!([
            {"T": "q", "S": "SPY", "t": "2026-12-21T15:00:00Z", "bp": 99.0, "bs": 3.0, "ap": 101.0, "as": 4.0},
            {"T": "t", "S": "SPY", "t": "2026-12-21T15:00:01Z", "p": 100.5, "s": 7.0},
            {"T": "b", "S": "SPY", "t": "2026-12-21T15:00:00Z", "o": 1.0, "h": 2.0, "l": 0.5, "c": 1.5, "v": 10.0},
            // Not subscribed: dropped, not taken for another symbol.
            {"T": "q", "S": "QQQ", "t": "2026-12-21T15:00:02Z", "bp": 1.0, "bs": 1.0, "ap": 2.0, "as": 1.0}
        ]),
    );
    send(
        &ex,
        "crypto",
        json!([
            {"T": "q", "S": "BTC/USD", "t": "2026-12-21T15:00:00Z", "bp": 49990.0, "bs": 0.5, "ap": 50010.0, "as": 0.25},
            {"T": "t", "S": "BTC/USD", "t": "2026-12-21T15:00:01Z", "p": 50000.0, "s": 0.1}
        ]),
    );

    let mut got = vec![];
    until("five events", || {
        got.extend(inputs.drain_market());
        got.len() >= 5
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    got.extend(inputs.drain_market());

    let quotes: BTreeMap<SymbolId, Quote> = got
        .iter()
        .filter_map(|e| match e {
            EventKind::Quote(q) => Some((q.sym, *q)),
            _ => None,
        })
        .collect();
    assert_eq!(quotes.len(), 2, "{got:?}");
    let q = quotes[&SPY];
    assert_eq!(
        (q.bid, q.ask, q.bid_size, q.ask_size),
        (99.0, 101.0, 3.0, 4.0)
    );
    let q = quotes[&BTC];
    assert_eq!(
        (q.bid, q.ask, q.bid_size, q.ask_size),
        (49990.0, 50010.0, 0.5, 0.25)
    );
    let mut trades: Vec<Trade> = got
        .iter()
        .filter_map(|e| match e {
            EventKind::Trade(t) => Some(*t),
            _ => None,
        })
        .collect();
    // Two streams: no order between them.
    trades.sort_by_key(|t| t.sym);
    assert_eq!(
        trades,
        vec![
            Trade {
                sym: SPY,
                price: 100.5,
                size: 7.0
            },
            Trade {
                sym: BTC,
                price: 50000.0,
                size: 0.1
            }
        ]
    );
    let bars: Vec<Bar> = got
        .iter()
        .filter_map(|e| match e {
            EventKind::Bar(b) => Some(*b),
            _ => None,
        })
        .collect();
    assert_eq!(
        bars,
        vec![Bar {
            sym: SPY,
            span_secs: 60,
            open: 1.0,
            high: 2.0,
            low: 0.5,
            close: 1.5,
            volume: 10.0
        }]
    );
    assert_eq!(got.len(), 5, "nothing else: {got:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_option_subscription_opens_only_the_option_stream() {
    let (ex, addr) = mock().await;
    let (venue, _inputs, _reports) = connect(addr).await;
    let _tasks = venue.spawn_market_data();
    venue
        .execute(&Command::Subscribe { sym: PUT })
        .await
        .unwrap();
    until("the option stream", || {
        ex.lock().unwrap().connections.contains_key("options")
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let ex = ex.lock().unwrap();
    assert_eq!(
        ex.connections.keys().collect::<Vec<_>>(),
        vec!["options"],
        "no stock or crypto stream for nothing"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn polling_delivers_sane_quotes_and_each_new_bar_once() {
    let (ex, addr) = mock().await;
    {
        let mut ex = ex.lock().unwrap();
        ex.quotes.insert("SPY".into(), (99.0, 101.0));
        // Crossed, and no bid: neither is a quote to trade against.
        ex.quotes.insert("BTC/USD".into(), (50010.0, 49990.0));
        ex.quotes.insert("ETH/USD".into(), (0.0, 10.0));
        ex.bars
            .insert("SPY".into(), ("2026-12-21T15:00:00Z".into(), 1.5));
        ex.bars
            .insert("BTC/USD".into(), ("2026-12-21T15:00:00Z".into(), 50000.0));
    }
    // $100 an order: one SPY share buys at the ask (101), over it, and
    // sells at the bid (99), under it.
    let (venue, mut inputs, _reports) = connect_capped(addr, dec!(100)).await;
    let _tasks = venue.spawn_polled_market_data(Duration::from_millis(50));
    for sym in [SPY, BTC, ETH] {
        venue.execute(&Command::Subscribe { sym }).await.unwrap();
    }
    // Several polls: SPY's quote each time, no bar (the first only marks).
    tokio::time::sleep(Duration::from_millis(400)).await;
    let got = inputs.drain_market();
    let syms: Vec<SymbolId> = got
        .iter()
        .map(|e| match e {
            EventKind::Quote(q) => q.sym,
            other => panic!("only quotes yet: {other:?}"),
        })
        .collect();
    assert_eq!(syms, vec![SPY], "{got:?}");
    let EventKind::Quote(q) = got[0] else {
        unreachable!()
    };
    assert_eq!(
        (q.bid, q.ask, q.bid_size, q.ask_size),
        (99.0, 101.0, 1.0, 2.0)
    );

    // A polled quote is the touch market orders are sized against: a buy
    // at the ask, a sell at the bid.
    let market = |side, n: u128| Command::Submit {
        strategy: StrategyId(0),
        cid: ClientOrderId::from_random_bits(n),
        intent: OrderIntent {
            sym: SPY,
            side,
            qty: Qty(dec!(1)),
            kind: OrderKind::Market,
            tif: TimeInForce::Day,
            extended_hours: false,
            position_intent: None,
        },
    };
    let risk =
        |r: &Result<(), VenueError>| matches!(r, Err(VenueError::Rejected(RejectReason::Risk(_))));
    let buy = venue.execute(&market(Side::Buy, 1)).await;
    assert!(risk(&buy), "{buy:?}");
    let sell = venue.execute(&market(Side::Sell, 2)).await;
    assert!(!risk(&sell), "{sell:?}");

    // A locked quote is still one; SPY's next bar arrives once.
    {
        let mut ex = ex.lock().unwrap();
        ex.quotes.insert("SPY".into(), (100.0, 100.0));
        ex.bars
            .insert("SPY".into(), ("2026-12-21T15:01:00Z".into(), 1.75));
    }
    tokio::time::sleep(Duration::from_millis(400)).await;
    let got = inputs.drain_market();
    let bars: Vec<Bar> = got
        .iter()
        .filter_map(|e| match e {
            EventKind::Bar(b) => Some(*b),
            _ => None,
        })
        .collect();
    assert_eq!(
        bars,
        vec![Bar {
            sym: SPY,
            span_secs: 60,
            open: 1.0,
            high: 2.0,
            low: 0.5,
            close: 1.75,
            volume: 10.0
        }]
    );
    let quotes: Vec<Quote> = got
        .iter()
        .filter_map(|e| match e {
            EventKind::Quote(q) => Some(*q),
            _ => None,
        })
        .collect();
    assert_eq!(quotes.len(), 1, "conflated per symbol: {got:?}");
    assert_eq!(
        (quotes[0].sym, quotes[0].bid, quotes[0].ask),
        (SPY, 100.0, 100.0)
    );
}
