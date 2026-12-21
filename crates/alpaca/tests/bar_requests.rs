//! Bar requests against a mock Alpaca: an equity request is adjusted as it
//! asks, else as the config says, and refused with neither; crypto bars
//! are as traded, whatever is asked.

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
    Adjustment, DataPayload, DataRequest, Instrument, InstrumentId, Instruments, Money, SymbolId,
    Timestamp,
};
use stratwright_live::{LiveConfig, Venue, channels};
use tokio::sync::mpsc;

const SPY: SymbolId = SymbolId(0);
const BTC: SymbolId = SymbolId(1);

/// Each bars request: its path, and its `adjustment` parameter if any.
type Asked = Arc<Mutex<Vec<(String, Option<String>)>>>;
/// Each bars request: its path and its whole query, decoded.
type Queries = Arc<Mutex<Vec<(String, String)>>>;

async fn handler(State((asked, queries)): State<(Asked, Queries)>, uri: Uri) -> Response {
    let ok = |v: Value| (StatusCode::OK, axum::Json(v)).into_response();
    let path = uri.path().to_owned();
    if path == "/v2/account" {
        return ok(json!({
            "id": "11111111-1111-4111-8111-111111111111",
            "account_number": "PA0MOCK",
            "status": "ACTIVE",
            "cash": "50000",
            "equity": "50000"
        }));
    }
    if !path.ends_with("/bars") {
        return (StatusCode::NOT_FOUND, axum::Json(json!({"message": path}))).into_response();
    }
    let q = uri.query().unwrap_or("");
    let param = |k: &str| {
        q.split('&')
            .find_map(|kv| kv.strip_prefix(&format!("{k}=")[..]))
            .map(|v| v.replace("%2F", "/"))
    };
    queries.lock().unwrap().push((
        path.clone(),
        q.replace("%2F", "/")
            .replace("%3A", ":")
            .replace("%2C", ","),
    ));
    asked.lock().unwrap().push((path, param("adjustment")));
    let sym = param("symbols").unwrap_or_default();
    ok(json!({
        "bars": { sym: [{"t": "2026-12-18T15:00:00Z", "o": 1.0, "h": 2.0, "l": 0.5,
                         "c": 1.5, "v": 10.0}] },
        "next_page_token": null
    }))
}

async fn venue(config: Option<Adjustment>) -> (Arc<AlpacaVenue>, Asked) {
    let (v, asked, _) = venue_seen(config).await;
    (v, asked)
}

async fn venue_seen(config: Option<Adjustment>) -> (Arc<AlpacaVenue>, Asked, Queries) {
    let (asked, queries): (Asked, Queries) = Default::default();
    let app = Router::new()
        .fallback(handler)
        .with_state((asked.clone(), queries.clone()));
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let mut inst = Instruments::new();
    assert_eq!(
        inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY"))),
        SPY
    );
    assert_eq!(
        inst.intern(Instrument::with_defaults(InstrumentId::crypto(
            "BTC", "USD"
        ))),
        BTC
    );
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
        bar_adjustment: config,
    };
    let v = AlpacaVenue::connect_paper(
        Credentials::new("PKMOCKMOCKMOCK", "mock-secret"),
        cfg,
        inst,
        tx,
        h.market.clone(),
    )
    .await
    .unwrap();
    (v, asked, queries)
}

fn bars(sym: SymbolId, adjustment: Option<Adjustment>) -> DataRequest {
    let day = |d: i16| {
        Timestamp::from_jiff(
            jiff::civil::date(2026, 12, d as i8)
                .at(0, 0, 0, 0)
                .in_tz("UTC")
                .unwrap()
                .timestamp(),
        )
        .unwrap()
    };
    DataRequest::Bars {
        sym,
        timeframe_secs: 3600,
        start: day(18),
        end: day(19),
        adjustment,
    }
}

fn closes(p: &DataPayload) -> Vec<f64> {
    match p {
        DataPayload::Bars(b) => b.iter().map(|(_, b)| b.close).collect(),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn an_equity_request_is_adjusted_as_it_asks_else_as_configured() {
    use Adjustment::{All, Raw, Split};
    for (config, asks, sent) in [
        (None, Some(Split), "split"),
        (None, Some(Raw), "raw"),
        (Some(Raw), None, "raw"),
        (Some(Split), None, "split"),
        (Some(Raw), Some(All), "all"),
        (Some(All), Some(Raw), "raw"),
    ] {
        let (v, asked) = venue(config).await;
        let got = v.answer(&bars(SPY, asks)).await;
        assert_eq!(closes(&got), [1.5], "{config:?} {asks:?}");
        let asked = asked.lock().unwrap().clone();
        assert_eq!(
            asked,
            [("/v2/stocks/bars".to_string(), Some(sent.to_string()))],
            "{config:?} {asks:?}"
        );
    }
}

#[tokio::test]
async fn an_equity_request_with_no_adjustment_anywhere_is_refused_unasked() {
    let (v, asked) = venue(None).await;
    match v.answer(&bars(SPY, None)).await {
        DataPayload::Error(e) => assert!(e.contains("adjustment"), "{e}"),
        other => panic!("{other:?}"),
    }
    assert!(asked.lock().unwrap().is_empty());
}

#[tokio::test]
async fn crypto_bars_are_as_traded_whatever_is_asked() {
    for asks in [None, Some(Adjustment::Split), Some(Adjustment::All)] {
        let (v, asked) = venue(None).await;
        assert_eq!(closes(&v.answer(&bars(BTC, asks)).await), [1.5]);
        let asked = asked.lock().unwrap().clone();
        assert_eq!(asked.len(), 1);
        assert!(asked[0].0.contains("/crypto/"), "{asked:?}");
        assert_eq!(asked[0].1, None, "no adjustment sent for crypto");
    }
}

/// A bars request asks for the span's timeframe, from one bar before the
/// start (Alpaca labels a bar by its opening) to the end, on the
/// configured stock feed; crypto from the US venue.
#[tokio::test]
async fn a_bars_request_asks_for_the_span_and_the_window() {
    let (v, _, queries) = venue_seen(Some(Adjustment::Raw)).await;
    closes(&v.answer(&bars(SPY, None)).await);
    closes(&v.answer(&bars(BTC, None)).await);
    let queries = queries.lock().unwrap().clone();
    let has = |i: usize, kv: &str| {
        let (path, q) = &queries[i];
        assert!(q.split('&').any(|p| p == kv), "{path}?{q} lacks {kv}");
    };
    assert_eq!(queries.len(), 2);
    for i in 0..2 {
        has(i, "timeframe=1Hour");
        has(i, "start=2026-12-17T23:00:00Z");
        has(i, "end=2026-12-19T00:00:00Z");
    }
    has(0, "feed=iex");
    has(0, "symbols=SPY");
    has(1, "symbols=BTC/USD");
    assert_eq!(queries[1].0, "/v1beta3/crypto/us/bars");
}
