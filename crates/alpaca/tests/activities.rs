//! The option-activity poll against a mock Alpaca: it runs at once, then
//! every 10 minutes, and early when the reconciler asks
//! (`Venue::poll_activity`); what it finds arrives as account events.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Router,
    extract::State,
    http::{StatusCode, Uri},
    response::{IntoResponse, Response},
};
use rust_decimal_macros::dec;
use serde_json::json;
use stratwright_alpaca::{AdapterConfig, AlpacaVenue, Credentials, PaperGuard};
use stratwright_core::{AccountEvent, EventKind, Instrument, InstrumentId, Instruments, Money};
use stratwright_live::{LiveConfig, Venue, channels};
use tokio::sync::mpsc;

const P600: &str = "SPY270115P00600000";

/// Activity requests seen; from the second on, the put has expired.
type Shared = Arc<Mutex<usize>>;

async fn handler(State(m): State<Shared>, uri: Uri) -> Response {
    let ok = |v| (StatusCode::OK, axum::Json(v)).into_response();
    match uri.path() {
        // Connecting reads the account.
        "/v2/account" => {
            return ok(json!({
                "id": "11111111-1111-4111-8111-111111111111",
                "account_number": "PA0MOCK",
                "status": "ACTIVE",
                "cash": "50000",
                "equity": "50000"
            }));
        }
        "/v2/account/activities" => {}
        p => {
            return (StatusCode::NOT_FOUND, axum::Json(json!({"message": p}))).into_response();
        }
    }
    let n = {
        let mut m = m.lock().unwrap();
        *m += 1;
        *m
    };
    let acts = if n == 1 {
        json!([])
    } else {
        json!([{"id": "a1", "activity_type": "OPEXP", "symbol": P600, "qty": "1"}])
    };
    ok(acts)
}

#[tokio::test]
async fn the_activity_poll_runs_early_when_asked_and_reports_what_it_finds() {
    let asked: Shared = Arc::default();
    let app = Router::new().fallback(handler).with_state(asked.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(
        InstrumentId::parse_occ(P600).unwrap(),
    ));
    let (tx, mut rx) = mpsc::unbounded_channel();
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
        market_data: false,
        data_url: Some(url),
        bar_adjustment: None,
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
    let wait_for = |n: usize| {
        let asked = asked.clone();
        async move {
            for _ in 0..200 {
                if *asked.lock().unwrap() >= n {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            false
        }
    };

    let task = v.spawn_option_activities();
    assert!(wait_for(1).await, "polled at once");
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(*asked.lock().unwrap(), 1, "then not for 10 minutes");
    assert!(rx.try_recv().is_err(), "nothing to report yet");

    v.poll_activity();
    assert!(wait_for(2).await, "asked: polled now");
    let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("reported")
        .unwrap();
    let EventKind::Account(AccountEvent::OptionExpiry { venue_ref, .. }) = ev else {
        panic!("{ev:?}");
    };
    assert_eq!(venue_ref.as_deref(), Some("a1"));
    task.abort();
}
