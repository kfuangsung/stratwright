//! Live data requests against a mock Alpaca: option chains (snapshots and
//! the contract list fetched page by page and joined), quote times carried
//! through, account snapshots, and every failure refusing the whole answer.

use std::sync::{Arc, Mutex};

use axum::{
    Router,
    extract::State,
    http::{StatusCode, Uri},
    response::{IntoResponse, Response},
};
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use stratwright_alpaca::{AdapterConfig, AlpacaVenue, Credentials, PaperGuard};
use stratwright_core::{
    ChainRequest, DataPayload, DataRequest, Instrument, InstrumentId, Instruments, Money, Price,
    Right, Timestamp,
};
use stratwright_live::{LiveConfig, Venue, channels};
use tokio::sync::mpsc;

const P600: &str = "SPY270115P00600000";
const P605: &str = "SPY270115P00605000";
const P610: &str = "SPY270115P00610000";

#[derive(Debug, Clone, Copy, PartialEq, Default)]
enum Mode {
    #[default]
    Ok,
    SnapshotsFail,
    ContractsFail,
    ContractsRepeatToken,
    PositionsFail,
    OrdersFail,
    OrdersFullPage,
}

#[derive(Debug, Default)]
struct Mock {
    mode: Mode,
    /// Every request: (path, query pairs).
    log: Vec<(String, Vec<(String, String)>)>,
}

type Shared = Arc<Mutex<Mock>>;

fn pairs(q: &str) -> Vec<(String, String)> {
    q.split('&')
        .filter(|kv| !kv.is_empty())
        .map(|kv| {
            let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
            (k.to_owned(), v.replace("%2C", ",").replace("%3A", ":"))
        })
        .collect()
}

fn param<'a>(q: &'a [(String, String)], k: &str) -> Option<&'a str> {
    q.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str())
}

fn quote(t: &str, bid: f64, ask: f64) -> Value {
    json!({"t": t, "bp": bid, "ap": ask, "bs": 10, "as": 20})
}

async fn handler(State(m): State<Shared>, uri: Uri) -> Response {
    let path = uri.path().to_owned();
    let q = pairs(uri.query().unwrap_or(""));
    let mut m = m.lock().unwrap();
    m.log.push((path.clone(), q.clone()));
    let ok = |v: Value| (StatusCode::OK, axum::Json(v)).into_response();
    let boom = || {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"code": 50010000, "message": "boom"})),
        )
            .into_response()
    };
    let page = param(&q, "page_token");
    match path.as_str() {
        "/v2/account" => ok(json!({
            "id": "11111111-1111-4111-8111-111111111111",
            "account_number": "PA0MOCK",
            "status": "ACTIVE",
            "cash": "50000.25",
            "equity": "49950.25",
            "last_equity": "50010",
            "buying_power": "50000.25",
            "options_buying_power": "-9999.75",
            "maintenance_margin": "0"
        })),
        "/v2/orders" => match m.mode {
            Mode::OrdersFail => boom(),
            Mode::OrdersFullPage => {
                let one = |i: usize| {
                    json!({
                        "id": format!("00000000-0000-4000-8000-{i:012}"),
                        "client_order_id": format!("other-{i}"), "symbol": "SPY",
                        "order_class": "simple", "side": "buy", "time_in_force": "day",
                        "status": "new", "extended_hours": false, "qty": "1"
                    })
                };
                ok(Value::Array((0..500).map(one).collect()))
            }
            _ => ok(json!([{
                "id": "00000000-0000-4000-8000-000000000001",
                "client_order_id": "someone-else-1", "symbol": P600, "asset_class": "us_option",
                "order_class": "simple", "side": "buy", "time_in_force": "day",
                "status": "pending_new", "extended_hours": false,
                "qty": "1", "filled_qty": "0", "limit_price": "0.40",
                "position_intent": "buy_to_close"
            }])),
        },
        "/v2/positions" if m.mode == Mode::PositionsFail => boom(),
        "/v2/positions" => ok(json!([{
            "asset_id": "aaaaaaaa-0000-4000-8000-000000000009",
            "symbol": P600, "exchange": "", "asset_class": "us_option",
            "avg_entry_price": "0.95", "qty": "-1", "side": "short",
            "market_value": "-45", "cost_basis": "-95", "unrealized_pl": "50",
            "current_price": "0.45", "qty_available": "-1"
        }, {
            // A contract under a symbol that is not standard OCC.
            "asset_id": "aaaaaaaa-0000-4000-8000-000000000010",
            "symbol": "SPY1X270115P600", "exchange": "", "asset_class": "us_option",
            "avg_entry_price": "1.10", "qty": "-2", "side": "short",
            "market_value": "-200", "cost_basis": "-220", "unrealized_pl": "20",
            "current_price": "1.00", "qty_available": "-2"
        }])),
        "/v1beta1/options/snapshots/SPY" => match (m.mode, page) {
            (Mode::SnapshotsFail, _) => boom(),
            (_, None) => ok(json!({
                "snapshots": {
                    P600: {
                        "latestQuote": quote("2026-12-18T21:14:59.5Z", 0.45, 0.46),
                        "greeks": {"delta": -0.0176, "gamma": 0.0006, "rho": -0.0098,
                                   "theta": -0.0542, "vega": 0.086},
                        "impliedVolatility": 0.3495
                    },
                    P605: {"latestQuote": quote("2026-12-18T21:10:00Z", 0.5, 0.52)}
                },
                "next_page_token": "s2"
            })),
            (_, Some("s2")) => ok(json!({
                "snapshots": {P610: {"impliedVolatility": 0.31}},
                "next_page_token": null
            })),
            _ => boom(),
        },
        // Paging that never ends meets an error, not a hang.
        "/v2/options/contracts"
            if m.log
                .iter()
                .filter(|(p, _)| p == "/v2/options/contracts")
                .count()
                > 10 =>
        {
            boom()
        }
        "/v2/options/contracts" => match (m.mode, page) {
            (Mode::ContractsFail, _) => boom(),
            (Mode::ContractsRepeatToken, _) => ok(json!({
                "option_contracts": [], "next_page_token": "same"
            })),
            (_, None) => ok(json!({
                "option_contracts": [
                    {"id": "aaaaaaaa-0000-4000-8000-000000000001", "symbol": P600, "open_interest": "62378",
                     "tradable": true},
                    {"id": "aaaaaaaa-0000-4000-8000-000000000002", "symbol": P605, "open_interest": null}
                ],
                "next_page_token": "c2"
            })),
            (_, Some("c2")) => ok(json!({
                "option_contracts": [
                    {"id": "aaaaaaaa-0000-4000-8000-000000000003", "symbol": P610, "open_interest": "7",
                     "tradable": false}
                ],
                // The last page, said with an empty token (snapshots say it
                // with none).
                "next_page_token": ""
            })),
            _ => boom(),
        },
        "/v1beta1/options/quotes/latest" => ok(json!({
            "quotes": {P600: quote("2026-12-18T21:14:59.5Z", 0.45, 0.46)}
        })),
        _ => (StatusCode::NOT_FOUND, axum::Json(json!({"message": path}))).into_response(),
    }
}

async fn venue(mode: Mode) -> (Arc<AlpacaVenue>, Shared, Instruments) {
    let mock: Shared = Arc::new(Mutex::new(Mock { mode, log: vec![] }));
    let app = Router::new().fallback(handler).with_state(mock.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let url = format!("http://{addr}");
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(
        InstrumentId::parse_occ(P600).unwrap(),
    ));
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    let (tx, _rx) = mpsc::unbounded_channel();
    let (h, _inputs) = channels(&LiveConfig::new(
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
        inst.clone(),
        tx,
        h.market.clone(),
    )
    .await
    .unwrap();
    (v, mock, inst)
}

fn puts() -> DataRequest {
    DataRequest::OptionChain(ChainRequest {
        underlying: "SPY".into(),
        expiry_from: jiff::civil::date(2027, 1, 1),
        expiry_to: jiff::civil::date(2027, 1, 31),
        right: Some(Right::Put),
        strike_min: Some(Price(dec!(600.00))),
        strike_max: Some(Price(dec!(612.5))),
    })
}

#[tokio::test]
async fn chain_joins_every_page_of_snapshots_and_open_interest() {
    let (v, mock, _) = venue(Mode::Ok).await;
    // Paging past the last page (an empty token) would never end.
    let answer = tokio::time::timeout(std::time::Duration::from_secs(5), v.answer(&puts()))
        .await
        .expect("paging ends at an empty token");
    let DataPayload::OptionChain(chain) = answer else {
        panic!("no chain");
    };
    let occ: Vec<String> = chain.iter().map(|q| q.id.to_occ().unwrap()).collect();
    assert_eq!(occ, [P600, P605, P610], "both pages, sorted");

    let t: jiff::Timestamp = "2026-12-18T21:14:59.5Z".parse().unwrap();
    assert_eq!(chain[0].ts, Timestamp::from_jiff(t));
    assert_eq!((chain[0].bid, chain[0].ask), (0.45, 0.46));
    assert_eq!(chain[0].iv, Some(0.3495));
    let g = chain[0].greeks.unwrap();
    assert!((g.vega - 8.6).abs() < 1e-12 && (g.theta + 0.0542 * 365.0).abs() < 1e-12);
    let oi: Vec<Option<u64>> = chain.iter().map(|q| q.open_interest).collect();
    assert_eq!(oi, [Some(62_378), None, Some(7)], "joined across pages");
    let tradable: Vec<Option<bool>> = chain.iter().map(|q| q.tradable).collect();
    assert_eq!(
        tradable,
        [Some(true), None, Some(false)],
        "None when left out"
    );
    assert_eq!((chain[2].ts, chain[2].iv), (None, Some(0.31)));

    let log = mock.lock().unwrap().log.clone();
    let of = |p: &str| -> Vec<Vec<(String, String)>> {
        log.iter()
            .filter(|(path, _)| path == p)
            .map(|(_, q)| q.clone())
            .collect()
    };
    let snaps = of("/v1beta1/options/snapshots/SPY");
    assert_eq!(snaps.len(), 2);
    for q in &snaps {
        assert_eq!(param(q, "limit"), Some("1000"), "largest page: {q:?}");
        assert_eq!(param(q, "type"), Some("put"));
        assert_eq!(param(q, "feed"), Some("indicative"));
        // A number here (the client's f64), so by value.
        let num = |k| param(q, k).and_then(|v| v.parse::<f64>().ok());
        assert_eq!(num("strike_price_gte"), Some(600.0), "{q:?}");
        assert_eq!(num("strike_price_lte"), Some(612.5), "{q:?}");
        assert_eq!(param(q, "expiration_date_gte"), Some("2027-01-01"));
        assert_eq!(param(q, "expiration_date_lte"), Some("2027-01-31"));
    }
    assert_eq!(param(&snaps[1], "page_token"), Some("s2"));
    let contracts = of("/v2/options/contracts");
    assert_eq!(contracts.len(), 2);
    for q in &contracts {
        assert_eq!(param(q, "underlying_symbols"), Some("SPY"));
        assert_eq!(param(q, "type"), Some("put"));
        assert_eq!(param(q, "limit"), Some("10000"));
        assert_eq!(param(q, "expiration_date_gte"), Some("2027-01-01"));
        assert_eq!(param(q, "expiration_date_lte"), Some("2027-01-31"));
        assert_eq!(param(q, "strike_price_gte"), Some("600"), "normalized");
        assert_eq!(param(q, "strike_price_lte"), Some("612.5"));
    }
    assert_eq!(param(&contracts[0], "page_token"), None);
    assert_eq!(param(&contracts[1], "page_token"), Some("c2"));
}

#[tokio::test]
async fn a_failed_open_interest_lookup_refuses_the_whole_chain() {
    let (v, ..) = venue(Mode::ContractsFail).await;
    match v.answer(&puts()).await {
        DataPayload::Error(e) => assert!(e.starts_with("contract list: "), "{e}"),
        p => panic!("answered without open interest: {p:?}"),
    }
}

#[tokio::test]
async fn a_contract_list_that_repeats_its_page_token_is_refused_not_looped() {
    let (v, mock, _) = venue(Mode::ContractsRepeatToken).await;
    let r = tokio::time::timeout(std::time::Duration::from_secs(5), v.answer(&puts()))
        .await
        .expect("no endless paging");
    match r {
        DataPayload::Error(e) => assert!(e.contains("repeated its page token"), "{e}"),
        p => panic!("{p:?}"),
    }
    let n = mock
        .lock()
        .unwrap()
        .log
        .iter()
        .filter(|(p, _)| p == "/v2/options/contracts")
        .count();
    assert_eq!(n, 2, "stops at the first repeat");
}

#[tokio::test]
async fn a_failed_snapshot_request_refuses_the_chain() {
    let (v, ..) = venue(Mode::SnapshotsFail).await;
    match v.answer(&puts()).await {
        DataPayload::Error(e) => assert!(!e.starts_with("open interest"), "{e}"),
        p => panic!("{p:?}"),
    }
}

#[tokio::test]
async fn quote_replies_carry_the_venue_quote_time() {
    let (v, _, inst) = venue(Mode::Ok).await;
    let sym = inst
        .lookup(&InstrumentId::parse_occ(P600).unwrap())
        .unwrap();
    let DataPayload::Quotes(qs) = v.answer(&DataRequest::Quotes { syms: vec![sym] }).await else {
        panic!("no quotes");
    };
    assert_eq!(qs.len(), 1);
    let t: jiff::Timestamp = "2026-12-18T21:14:59.5Z".parse().unwrap();
    assert_eq!(qs[0].ts, Timestamp::from_jiff(t));
    assert_eq!(
        (qs[0].quote.sym, qs[0].quote.bid, qs[0].quote.ask),
        (sym, 0.45, 0.46)
    );
    let now = Timestamp::from_jiff(t)
        .unwrap()
        .saturating_add(std::time::Duration::from_secs(90));
    assert_eq!(qs[0].age_secs(now), Some(90.0));
}

#[tokio::test]
async fn account_requests_answer_balances_and_every_position() {
    let (v, mock, inst) = venue(Mode::Ok).await;
    let DataPayload::Account(a) = v.answer(&DataRequest::Account).await else {
        panic!("no account");
    };
    assert_eq!(a.cash, Some(Money(dec!(50000.25))));
    assert_eq!(a.equity, Some(Money(dec!(49950.25))));
    assert_eq!(a.last_equity, Some(Money(dec!(50010))));
    assert_eq!(a.options_buying_power, Some(Money(dec!(-9999.75))));
    assert!(a.as_of.is_some(), "stamped on arrival");
    assert_eq!(a.positions.len(), 1);
    let p = &a.positions[0];
    let id = InstrumentId::parse_occ(P600).unwrap();
    assert_eq!(p.sym, inst.lookup(&id), "registered: its symbol is given");
    assert_eq!(p.id, id);
    assert_eq!(p.qty.0, dec!(-1));
    assert_eq!(p.unrealized_pl, Some(Money(dec!(50))));
    assert_eq!(a.orders.len(), 1);
    let o = &a.orders[0];
    assert_eq!((o.cid, o.client_id.as_str()), (None, "someone-else-1"));
    assert_eq!(
        o.position_intent,
        Some(stratwright_core::PositionIntent::BuyToClose)
    );
    assert_eq!(o.status, stratwright_core::VenueOrderStatus::PendingNew);
    assert_eq!(o.limit_price, Some(Price(dec!(0.40))));
    assert_eq!(o.sym, inst.lookup(&id));
    // The position it cannot model is listed, not dropped.
    assert_eq!(a.unmodelled.len(), 1);
    let u = &a.unmodelled[0];
    assert_eq!(
        (u.kind, u.symbol.as_str(), u.qty, u.side),
        (
            stratwright_core::UnmodelledKind::Position,
            "SPY1X270115P600",
            Some(dec!(-2)),
            Some(stratwright_core::Side::Sell)
        )
    );
    // The open orders, legs included, as one page whose fullness shows.
    let log = mock.lock().unwrap().log.clone();
    let q = &log
        .iter()
        .find(|(p, _)| p == "/v2/orders")
        .expect("asked")
        .1;
    assert_eq!(param(q, "status"), Some("open"), "{q:?}");
    assert_eq!(param(q, "limit"), Some("500"), "{q:?}");
    assert_eq!(param(q, "nested"), Some("true"), "{q:?}");
}

#[tokio::test]
async fn a_failed_or_possibly_partial_order_list_refuses_the_account_answer() {
    for mode in [Mode::OrdersFail, Mode::OrdersFullPage] {
        let (v, ..) = venue(mode).await;
        match v.answer(&DataRequest::Account).await {
            DataPayload::Error(e) => assert!(e.starts_with("account: "), "{mode:?}: {e}"),
            p => panic!("{mode:?}: {p:?}"),
        }
    }
}

#[tokio::test]
async fn a_failed_positions_request_refuses_the_account_answer() {
    let (v, ..) = venue(Mode::PositionsFail).await;
    match v.answer(&DataRequest::Account).await {
        DataPayload::Error(e) => assert!(e.starts_with("account: "), "{e}"),
        p => panic!("{p:?}"),
    }
}
