//! Latest option quotes against a mock Alpaca that, like Alpaca, refuses
//! more than 100 symbols in one request and leaves out symbols it has no
//! quote for: a larger request is asked in chunks, and a missing quote is
//! simply absent from the reply.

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
    DataPayload, DataRequest, Instrument, InstrumentId, Instruments, Money, SymbolId,
};
use stratwright_live::{LiveConfig, Venue, channels};
use tokio::sync::mpsc;

/// The put struck at `k`.
fn occ(k: u32) -> String {
    format!("SPY270115P00{k}000")
}

/// Strikes 500 to 600: 101 contracts.
const STRIKES: std::ops::RangeInclusive<u32> = 500..=600;
/// No quote for this one.
const UNQUOTED: u32 = 550;

#[derive(Debug, Default)]
struct Mock {
    /// The symbols of each quotes request.
    asked: Vec<Vec<String>>,
    /// A request naming this strike fails.
    fail: Option<u32>,
}

type Shared = Arc<Mutex<Mock>>;

async fn handler(State(m): State<Shared>, uri: Uri) -> Response {
    let ok = |v: Value| (StatusCode::OK, axum::Json(v)).into_response();
    let refuse = |code, msg: &str| (code, axum::Json(json!({"message": msg}))).into_response();
    match uri.path() {
        // Connecting reads the account.
        "/v2/account" => ok(json!({
            "id": "11111111-1111-4111-8111-111111111111",
            "account_number": "PA0MOCK",
            "status": "ACTIVE",
            "cash": "50000",
            "equity": "50000"
        })),
        "/v1beta1/options/quotes/latest" => {
            let q = uri.query().unwrap_or("");
            let syms: Vec<String> = q
                .split('&')
                .find_map(|kv| kv.strip_prefix("symbols="))
                .unwrap_or("")
                .replace("%2C", ",")
                .split(',')
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect();
            let mut m = m.lock().unwrap();
            m.asked.push(syms.clone());
            if syms.len() > 100 {
                return refuse(StatusCode::BAD_REQUEST, "too many symbols");
            }
            if m.fail.is_some_and(|k| syms.contains(&occ(k))) {
                return refuse(StatusCode::INTERNAL_SERVER_ERROR, "boom");
            }
            let quotes: serde_json::Map<String, Value> = syms
                .iter()
                .filter(|s| **s != occ(UNQUOTED))
                .map(|s| {
                    // The bid is the strike in cents: 5.00 for 500.
                    let k: f64 = s[12..15].parse().unwrap();
                    let q = json!({"t": "2026-12-18T21:00:00Z", "bp": k / 100.0,
                                   "ap": k / 100.0 + 0.05, "bs": 1, "as": 1});
                    (s.clone(), q)
                })
                .collect();
            ok(json!({ "quotes": quotes }))
        }
        p => refuse(StatusCode::NOT_FOUND, p),
    }
}

async fn venue(fail: Option<u32>) -> (Arc<AlpacaVenue>, Shared, Instruments) {
    let mock: Shared = Arc::new(Mutex::new(Mock {
        fail,
        ..Mock::default()
    }));
    let app = Router::new().fallback(handler).with_state(mock.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let mut inst = Instruments::new();
    for k in STRIKES {
        inst.intern(Instrument::with_defaults(
            InstrumentId::parse_occ(&occ(k)).unwrap(),
        ));
    }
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

fn all(inst: &Instruments) -> Vec<SymbolId> {
    inst.iter().map(|(s, _)| s).collect()
}

#[tokio::test]
async fn a_hundred_and_one_contracts_are_asked_in_two_requests_and_a_missing_quote_is_left_out() {
    let (v, mock, inst) = venue(None).await;
    let DataPayload::Quotes(qs) = v.answer(&DataRequest::Quotes { syms: all(&inst) }).await else {
        panic!("no quotes");
    };
    let mut sizes: Vec<usize> = mock.lock().unwrap().asked.iter().map(Vec::len).collect();
    sizes.sort_unstable();
    assert_eq!(sizes, [1, 100]);
    let mut asked: Vec<String> = mock.lock().unwrap().asked.concat();
    asked.sort();
    assert_eq!(asked, STRIKES.map(occ).collect::<Vec<_>>(), "each once");
    // Every contract but the unquoted one, in the order asked, each with
    // its own quote.
    assert_eq!(qs.len(), 100);
    let unquoted = inst
        .lookup(&InstrumentId::parse_occ(&occ(UNQUOTED)).unwrap())
        .unwrap();
    let want: Vec<SymbolId> = all(&inst).into_iter().filter(|s| *s != unquoted).collect();
    assert_eq!(qs.iter().map(|q| q.quote.sym).collect::<Vec<_>>(), want);
    for q in &qs {
        let InstrumentId::EquityOption { strike, .. } = &inst.get(q.quote.sym).unwrap().id else {
            panic!("an option");
        };
        let k: f64 = strike.0.try_into().unwrap();
        assert!((q.quote.bid - k / 100.0).abs() < 1e-9, "{q:?}");
        assert!(q.ts.is_some());
    }
}

#[tokio::test]
async fn a_hundred_contracts_are_one_request() {
    let (v, mock, inst) = venue(None).await;
    let syms: Vec<SymbolId> = all(&inst).into_iter().take(100).collect();
    let DataPayload::Quotes(qs) = v.answer(&DataRequest::Quotes { syms }).await else {
        panic!("no quotes");
    };
    assert_eq!(mock.lock().unwrap().asked.len(), 1);
    assert_eq!(qs.len(), 99, "less the unquoted one");
}

#[tokio::test]
async fn one_chunk_failing_fails_the_whole_reply() {
    // 600 is the 101st contract: alone in the second chunk.
    let (v, mock, inst) = venue(Some(600)).await;
    let got = v.answer(&DataRequest::Quotes { syms: all(&inst) }).await;
    assert!(
        matches!(&got, DataPayload::Error(e) if e.contains("boom")),
        "{got:?}"
    );
    assert_eq!(mock.lock().unwrap().asked.len(), 2);
}
