//! Read-only live checks against Alpaca with the paper keys (REST only: no
//! streams, no orders). Ignored by default; run with
//! `scripts/paper-env.sh cargo test -p stratwright-alpaca --test
//! paper_readonly -- --ignored --nocapture`.

use stratwright_core::{ChainRequest, Right};

/// The whole live chain path: snapshots and the contract list fetched
/// together, joined into quotes with time, IV, Greeks and open interest.
#[tokio::test]
#[ignore = "needs the paper keys and the network"]
async fn spy_put_chain_from_alpaca() {
    use stratwright_alpaca::{AdapterConfig, AlpacaVenue, Credentials, PaperGuard};
    use stratwright_core::{DataPayload, DataRequest, Instruments, Money};
    use stratwright_live::{LiveConfig, Venue, channels};

    let creds = Credentials::from_env().unwrap();
    assert!(creds.is_paper_key(), "paper keys only");
    #[allow(clippy::disallowed_methods)] // a live check reads the clock
    let today = jiff::tz::TimeZone::get("America/New_York")
        .unwrap()
        .to_datetime(jiff::Timestamp::now())
        .date();
    let req = ChainRequest {
        underlying: "SPY".into(),
        expiry_from: today,
        expiry_to: today.checked_add(jiff::Span::new().days(21)).unwrap(),
        right: Some(Right::Put),
        strike_min: None,
        strike_max: None,
    };
    let lc = LiveConfig::new(0, std::env::temp_dir().join("unused.jsonl"));
    let (h, _inputs) = channels(&lc);
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let cfg = AdapterConfig {
        guard: PaperGuard {
            max_order_notional: Money::ZERO,
            blocked: Default::default(),
        },
        stock_feed: alpacars::data::enums::DataFeed::Iex,
        trading_url: None,
        trading_stream_url: None,
        data_stream_url: None,
        market_data: true,
        data_url: None,
        bar_adjustment: None,
    };
    let v = AlpacaVenue::connect_paper(creds, cfg, Instruments::new(), tx, h.market.clone())
        .await
        .unwrap();
    let t0 = std::time::Instant::now();
    let DataPayload::OptionChain(chain) = v.answer(&DataRequest::OptionChain(req)).await else {
        panic!("no chain");
    };
    let took = t0.elapsed();
    let quoted: Vec<_> = chain
        .iter()
        .filter(|q| q.bid > 0.0 && q.ask >= q.bid)
        .collect();
    let count = |f: &dyn Fn(&&stratwright_core::ChainQuote) -> bool| chain.iter().filter(f).count();
    let (with_ts, with_iv, with_greeks, with_oi) = (
        count(&|q| q.ts.is_some()),
        count(&|q| q.iv.is_some()),
        count(&|q| q.greeks.is_some()),
        count(&|q| q.open_interest.is_some()),
    );
    let (tradable, untradable) = (
        count(&|q| q.tradable == Some(true)),
        count(&|q| q.tradable == Some(false)),
    );
    println!(
        "{} contracts in {took:?}: {} two-sided, {with_ts} timed, {with_iv} with IV, \
         {with_greeks} with Greeks, {with_oi} with open interest, \
         {tradable} tradable, {untradable} not",
        chain.len(),
        quoted.len(),
    );
    assert!(tradable > 0, "the contract list says which are tradable");
    if let Some(q) = quoted.get(quoted.len() / 2) {
        println!("e.g. {q:?}");
    }
    assert!(!chain.is_empty() && !quoted.is_empty());
    assert!(chain.windows(2).all(|w| w[0].id <= w[1].id), "sorted");
    assert!(with_ts >= quoted.len(), "every quote is timed");
    // Alpaca lists new contracts with no count yet (about a third of a
    // three-week SPY chain on 2026-12-20), so only some have one.
    assert!(with_oi > 0, "open interest joined");
    assert!(with_greeks > 0 && with_iv > 0);
    for q in &chain {
        if let Some(g) = q.greeks {
            assert!((-1.0..=0.0).contains(&g.delta), "a put's delta: {q:?}");
            assert!(g.gamma >= 0.0 && g.vega >= 0.0, "{q:?}");
        }
    }
}

#[tokio::test]
#[ignore = "needs the paper keys and the network"]
async fn option_activity_request_is_accepted() {
    use alpacars::trading::{
        TradingClient, enums::ActivityType, requests::GetAccountActivitiesRequest,
    };
    let key = std::env::var("APCA_API_KEY_ID").expect("APCA keys");
    let secret = std::env::var("APCA_API_SECRET_KEY").expect("APCA keys");
    assert!(key.starts_with("PK"), "paper keys only");
    let trading = TradingClient::new(&key, &secret, true).unwrap();
    #[allow(clippy::disallowed_methods)] // a live check reads the clock
    let after = jiff::Timestamp::now() - jiff::SignedDuration::from_hours(24 * 365);
    let acts = trading
        .get_account_activities(Some(&GetAccountActivitiesRequest {
            activity_types: Some(vec![
                ActivityType::Opexp,
                ActivityType::Opasn,
                ActivityType::Opexc,
            ]),
            after: Some(after),
            page_size: Some(100),
            ..Default::default()
        }))
        .await
        .unwrap();
    // Nothing here is ours: with no contracts registered, nothing is booked.
    let (events, skipped) = stratwright_alpaca::map::option_events(
        &acts,
        &stratwright_core::Instruments::new(),
        &Default::default(),
    );
    println!(
        "{} option activities in a year; booked {}",
        acts.len(),
        events.len()
    );
    assert!(events.is_empty() && skipped.is_empty());
    assert!(
        acts.iter().all(|a| ["OPEXP", "OPASN", "OPEXC"]
            .contains(&a["activity_type"].as_str().unwrap_or_default())),
        "the type filter applies"
    );
}

/// A live bar request is answered like a backtest's: completed bars only,
/// stamped at completion, never one still forming. And the answer is the
/// same data the downloader puts in the store.
#[test]
#[ignore = "needs the paper keys and the network"]
fn bar_requests_match_the_store_and_never_show_a_forming_bar() {
    use std::time::Duration;

    use stratwright_alpaca::{
        AdapterConfig, AlpacaHistory, AlpacaVenue, Credentials, PaperGuard, StockFeed,
    };
    use stratwright_core::{
        DataPayload, DataRequest, Instrument, InstrumentId, Instruments, Money, Timestamp,
    };
    use stratwright_data::{Adjustment, HistoricalSource};
    use stratwright_live::{LiveConfig, Venue, channels};

    let creds = Credentials::from_env().unwrap();
    assert!(creds.is_paper_key(), "paper keys only");
    let mut inst = Instruments::new();
    let btc = inst.intern(Instrument::with_defaults(InstrumentId::crypto(
        "BTC", "USD",
    )));
    let spy = inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    #[allow(clippy::disallowed_methods)] // a live check reads the clock
    let now = Timestamp::from_jiff(jiff::Timestamp::now()).unwrap();
    let hour = Duration::from_secs(3600);
    let day = Duration::from_secs(86_400);

    let rt = tokio::runtime::Runtime::new().unwrap();
    let answers = rt.block_on(async {
        let lc = LiveConfig::new(0, std::env::temp_dir().join("unused.jsonl"));
        let (h, _inputs) = channels(&lc);
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let mk = |adj| AdapterConfig {
            guard: PaperGuard {
                max_order_notional: Money::ZERO,
                blocked: Default::default(),
            },
            stock_feed: alpacars::data::enums::DataFeed::Iex,
            trading_url: None,
            trading_stream_url: None,
            data_stream_url: None,
            market_data: true,
            data_url: None,
            bar_adjustment: adj,
        };
        let v = AlpacaVenue::connect_paper(
            creds.clone(),
            mk(Some(Adjustment::Split)),
            inst.clone(),
            tx.clone(),
            h.market.clone(),
        )
        .await
        .unwrap();
        let none =
            AlpacaVenue::connect_paper(creds.clone(), mk(None), inst.clone(), tx, h.market.clone())
                .await
                .unwrap();
        let ask = |sym, span: u32, back: Duration| DataRequest::Bars {
            sym,
            timeframe_secs: span,
            start: now.saturating_sub(back),
            end: now.saturating_add(day),
            adjustment: None,
        };
        (
            v.answer(&ask(btc, 3600, hour * 12)).await,
            v.answer(&ask(spy, 86_400, day * 20)).await,
            none.answer(&ask(spy, 86_400, day * 20)).await,
        )
    });
    let bars = |p: &DataPayload| match p {
        DataPayload::Bars(b) => b.clone(),
        other => panic!("{other:?}"),
    };
    let (b, s) = (bars(&answers.0), bars(&answers.1));
    println!(
        "BTC hourly over 12 h: {}; SPY daily over 20 days: {}",
        b.len(),
        s.len()
    );
    assert!(b.len() >= 10 && s.len() >= 10);
    for (t, x) in b.iter().chain(&s) {
        assert!(
            *t <= now,
            "a bar completing at {t} is still forming at {now}"
        );
        assert!(x.low <= x.close && x.close <= x.high);
    }
    assert!(
        b.windows(2)
            .all(|w| w[1].0.as_nanos() - w[0].0.as_nanos() == 3_600_000_000_000)
    );
    assert!(
        matches!(&answers.2, DataPayload::Error(e) if e.contains("bar_adjustment")),
        "{:?}",
        answers.2
    );

    // The downloader's copy of the same hours (what a backtest reads).
    let mut hist = AlpacaHistory::new(&creds, StockFeed::Iex).unwrap();
    let first = b[0].0;
    let last = b.last().unwrap().0;
    let stored = hist
        .bars(
            "BTC/USD",
            3600,
            Adjustment::Raw,
            first.saturating_sub(hour),
            last,
        )
        .unwrap();
    let mut same = 0;
    for (t, x) in &b {
        if let Some(r) = stored.iter().find(|r| r.ts == *t) {
            assert_eq!(
                (r.open, r.high, r.low, r.close, r.volume),
                (x.open, x.high, x.low, x.close, x.volume),
                "at {t}"
            );
            same += 1;
        }
    }
    println!(
        "live answer vs downloader: {same}/{} bars identical",
        b.len()
    );
    assert!(same + 1 >= b.len());
}

/// The live account request, read-only. Prints counts and which figures
/// are present, never symbols: the account is shared with other programs.
#[tokio::test]
#[ignore = "needs the paper keys and the network"]
async fn account_snapshot_from_alpaca() {
    use stratwright_alpaca::{AdapterConfig, AlpacaVenue, Credentials, PaperGuard};
    use stratwright_core::{DataPayload, DataRequest, Instruments, Money};
    use stratwright_live::{LiveConfig, Venue, channels};

    let creds = Credentials::from_env().unwrap();
    assert!(creds.is_paper_key(), "paper keys only");
    let lc = LiveConfig::new(0, std::env::temp_dir().join("unused.jsonl"));
    let (h, _inputs) = channels(&lc);
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let cfg = AdapterConfig {
        guard: PaperGuard {
            max_order_notional: Money::ZERO,
            blocked: Default::default(),
        },
        stock_feed: alpacars::data::enums::DataFeed::Iex,
        trading_url: None,
        trading_stream_url: None,
        data_stream_url: None,
        market_data: false,
        data_url: None,
        bar_adjustment: None,
    };
    let v = AlpacaVenue::connect_paper(creds, cfg, Instruments::new(), tx, h.market.clone())
        .await
        .unwrap();
    let t0 = std::time::Instant::now();
    let DataPayload::Account(a) = v.answer(&DataRequest::Account).await else {
        panic!("no account");
    };
    println!(
        "account in {:?}: cash {}, equity {}, last equity {}, buying power {}, options buying power {}, \
         maintenance margin {}; {} positions ({} priced), {} open orders ({} working)",
        t0.elapsed(),
        a.cash.is_some(),
        a.equity.is_some(),
        a.last_equity.is_some(),
        a.buying_power.is_some(),
        a.options_buying_power.is_some(),
        a.maintenance_margin.is_some(),
        a.positions.len(),
        a.positions
            .iter()
            .filter(|p| p.current_price.is_some())
            .count(),
        a.orders.len(),
        a.orders.iter().filter(|o| o.status.is_working()).count(),
    );
    assert!(a.as_of.is_some() && a.cash.is_some() && a.equity.is_some());
    assert!(a.options_buying_power.is_some());
    assert!(a.positions.windows(2).all(|w| w[0].id <= w[1].id), "sorted");
}
