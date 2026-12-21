//! Alpaca history against a mock data API: each request asks for the
//! symbol, span, window, adjustment and feed it was given, and each reply
//! comes back as rows, bars stamped at their end.

use std::{
    sync::{Arc, Mutex},
    thread,
};

use axum::{
    Router,
    extract::State,
    http::{StatusCode, Uri},
    response::{IntoResponse, Response},
};
use jiff::civil::date;
use serde_json::{Value, json};
use stratwright_alpaca::{AlpacaHistory, Credentials, StockFeed};
use stratwright_core::{Adjustment, Timestamp};
use stratwright_data::{BarRow, HistoricalSource, QuoteRow, SessionDay, TradeRow};

/// Each request: its path and its query, decoded.
type Seen = Arc<Mutex<Vec<(String, String)>>>;

async fn handler(State(seen): State<Seen>, uri: Uri) -> Response {
    let path = uri.path().to_owned();
    let q = uri
        .query()
        .unwrap_or("")
        .replace("%2F", "/")
        .replace("%3A", ":")
        .replace("%2C", ",");
    let sym = q
        .split('&')
        .find_map(|kv| kv.strip_prefix("symbols="))
        .unwrap_or("")
        .to_owned();
    seen.lock().unwrap().push((path.clone(), q));
    let ok = |v: Value| (StatusCode::OK, axum::Json(v)).into_response();
    if path.ends_with("/bars") {
        ok(json!({"bars": {sym: [
            {"t": "2026-12-01T15:00:00Z", "o": 1.0, "h": 2.0, "l": 0.5, "c": 1.5, "v": 10.0}
        ]}, "next_page_token": null}))
    } else if path.ends_with("/quotes") {
        ok(json!({"quotes": {sym: [
            {"t": "2026-12-01T15:00:01Z", "bp": 99.0, "bs": 3.0, "ap": 101.0, "as": 4.0}
        ]}, "next_page_token": null}))
    } else if path.ends_with("/trades") {
        ok(json!({"trades": {sym: [
            {"t": "2026-12-01T15:00:02Z", "p": 100.5, "s": 7.0}
        ]}, "next_page_token": null}))
    } else if path == "/v2/calendar" {
        ok(json!([
            {"date": "2026-11-27", "open": "09:30", "close": "13:00"},
            {"date": "2026-11-30", "open": "09:30", "close": "16:00"}
        ]))
    } else {
        (StatusCode::NOT_FOUND, axum::Json(json!({"message": path}))).into_response()
    }
}

/// A mock on its own thread and runtime: `AlpacaHistory` blocks on its own.
fn history(feed: StockFeed) -> (AlpacaHistory, Seen) {
    let seen: Seen = Arc::default();
    let app = Router::new().fallback(handler).with_state(seen.clone());
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.set_nonblocking(true).unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async move {
                let l = tokio::net::TcpListener::from_std(l).unwrap();
                axum::serve(l, app).await.unwrap();
            });
    });
    let creds = Credentials::new("PKMOCKMOCKMOCK", "mock-secret");
    (
        AlpacaHistory::with_urls(&creds, feed, &url, &url).unwrap(),
        seen,
    )
}

fn at(s: &str) -> Timestamp {
    Timestamp::from_jiff(s.parse().unwrap()).unwrap()
}

/// The one request made since the last call, as (path, query fields).
fn last(seen: &Seen) -> (String, Vec<String>) {
    let mut v = seen.lock().unwrap();
    assert_eq!(v.len(), 1, "{v:?}");
    let (path, q) = v.pop().unwrap();
    let mut fields: Vec<String> = q.split('&').map(str::to_owned).collect();
    fields.retain(|f| !f.starts_with("limit=") && !f.is_empty());
    fields.sort();
    (path, fields)
}

fn fields(want: &[&str]) -> Vec<String> {
    let mut v: Vec<String> = want.iter().map(|s| (*s).to_owned()).collect();
    v.sort();
    v
}

const START: &str = "2026-12-01T00:00:00Z";
const END: &str = "2026-12-02T00:00:00Z";

#[test]
fn stock_requests_carry_the_symbol_span_window_adjustment_and_feed() {
    let (mut h, seen) = history(StockFeed::Iex);
    let bars = h
        .bars("SPY", 3600, Adjustment::Split, at(START), at(END))
        .unwrap();
    assert_eq!(
        last(&seen),
        (
            "/v2/stocks/bars".into(),
            fields(&[
                "symbols=SPY",
                "timeframe=1Hour",
                "start=2026-12-01T00:00:00Z",
                "end=2026-12-02T00:00:00Z",
                "adjustment=split",
                "feed=iex",
            ])
        )
    );
    assert_eq!(
        bars,
        vec![BarRow {
            ts: at("2026-12-01T16:00:00Z"),
            span_secs: 3600,
            open: 1.0,
            high: 2.0,
            low: 0.5,
            close: 1.5,
            volume: 10.0,
        }],
        "stamped at the end of the hour it labels"
    );

    let quotes = h.quotes("SPY", at(START), at(END)).unwrap();
    assert_eq!(
        last(&seen),
        (
            "/v2/stocks/quotes".into(),
            fields(&[
                "symbols=SPY",
                "start=2026-12-01T00:00:00Z",
                "end=2026-12-02T00:00:00Z",
                "feed=iex",
            ])
        )
    );
    assert_eq!(
        quotes,
        vec![QuoteRow {
            ts: at("2026-12-01T15:00:01Z"),
            bid: 99.0,
            ask: 101.0,
            bid_size: 3.0,
            ask_size: 4.0,
        }]
    );

    let trades = h.trades("SPY", at(START), at(END)).unwrap();
    assert_eq!(
        last(&seen),
        (
            "/v2/stocks/trades".into(),
            fields(&[
                "symbols=SPY",
                "start=2026-12-01T00:00:00Z",
                "end=2026-12-02T00:00:00Z",
                "feed=iex",
            ])
        )
    );
    assert_eq!(
        trades,
        vec![TradeRow {
            ts: at("2026-12-01T15:00:02Z"),
            price: 100.5,
            size: 7.0,
        }]
    );
}

#[test]
fn the_sip_feed_and_each_adjustment_are_asked_for() {
    let (mut h, seen) = history(StockFeed::Sip);
    for (adj, name) in [
        (Adjustment::Raw, "raw"),
        (Adjustment::Split, "split"),
        (Adjustment::All, "all"),
    ] {
        h.bars("SPY", 86_400, adj, at(START), at(END)).unwrap();
        let (_, f) = last(&seen);
        assert!(f.contains(&format!("adjustment={name}")), "{f:?}");
        assert!(f.contains(&"feed=sip".to_owned()), "{f:?}");
        assert!(f.contains(&"timeframe=1Day".to_owned()), "{f:?}");
    }
    h.quotes("SPY", at(START), at(END)).unwrap();
    assert!(last(&seen).1.contains(&"feed=sip".to_owned()));
    h.trades("SPY", at(START), at(END)).unwrap();
    assert!(last(&seen).1.contains(&"feed=sip".to_owned()));
}

#[test]
fn crypto_requests_go_to_the_us_crypto_feed_without_stock_fields() {
    let (mut h, seen) = history(StockFeed::Iex);
    let bars = h
        .bars("BTC/USD", 300, Adjustment::All, at(START), at(END))
        .unwrap();
    assert_eq!(
        last(&seen),
        (
            "/v1beta3/crypto/us/bars".into(),
            fields(&[
                "symbols=BTC/USD",
                "timeframe=5Min",
                "start=2026-12-01T00:00:00Z",
                "end=2026-12-02T00:00:00Z",
            ])
        ),
        "crypto bars are as traded: no adjustment, no feed"
    );
    assert_eq!(bars.len(), 1);
    assert_eq!(bars[0].ts, at("2026-12-01T15:05:00Z"));
    assert_eq!(bars[0].span_secs, 300);

    let quotes = h.quotes("BTC/USD", at(START), at(END)).unwrap();
    assert_eq!(
        last(&seen),
        (
            "/v1beta3/crypto/us/quotes".into(),
            fields(&[
                "symbols=BTC/USD",
                "start=2026-12-01T00:00:00Z",
                "end=2026-12-02T00:00:00Z",
            ])
        )
    );
    assert_eq!(quotes.len(), 1);
    assert_eq!((quotes[0].bid, quotes[0].ask), (99.0, 101.0));

    let trades = h.trades("BTC/USD", at(START), at(END)).unwrap();
    assert_eq!(
        last(&seen),
        (
            "/v1beta3/crypto/us/trades".into(),
            fields(&[
                "symbols=BTC/USD",
                "start=2026-12-01T00:00:00Z",
                "end=2026-12-02T00:00:00Z",
            ])
        )
    );
    assert_eq!(trades.len(), 1);
    assert_eq!(trades[0].price, 100.5);
}

#[test]
fn calendar_days_are_eastern_sessions_half_days_included() {
    let (mut h, seen) = history(StockFeed::Iex);
    let days = h.calendar(date(2026, 11, 27), date(2026, 11, 30)).unwrap();
    assert_eq!(
        last(&seen),
        (
            "/v2/calendar".into(),
            fields(&["start=2026-11-27", "end=2026-11-30"])
        )
    );
    assert_eq!(
        days,
        vec![
            SessionDay {
                date: date(2026, 11, 27),
                open: at("2026-11-27T14:30:00Z"),
                close: at("2026-11-27T18:00:00Z"),
            },
            SessionDay {
                date: date(2026, 11, 30),
                open: at("2026-11-30T14:30:00Z"),
                close: at("2026-11-30T21:00:00Z"),
            },
        ]
    );
}

#[test]
fn debug_shows_the_feed_and_no_keys() {
    let (h, _) = history(StockFeed::Sip);
    let shown = format!("{h:?}");
    assert!(shown.starts_with("AlpacaHistory"), "{shown}");
    assert!(shown.contains("Sip"), "{shown}");
    assert!(!shown.contains("PKMOCK") && !shown.contains("mock-secret"));
}
