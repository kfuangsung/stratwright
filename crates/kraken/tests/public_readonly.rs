//! Against Kraken's real public endpoints: no key, no account. Ignored by
//! default (network); run with `cargo test -p stratwright-kraken --test
//! public_readonly -- --ignored`.

use std::time::Duration;

use rust_decimal::Decimal;
use stratwright_core::{
    Command, EventKind, Instrument, InstrumentId, Instruments, Money, SymbolId, Timestamp,
};
use stratwright_data::{Adjustment, HistoricalSource};
use stratwright_kraken::{KrakenConfig, KrakenHistory, KrakenKey, KrakenVenue};
use stratwright_live::{LiveConfig, Venue, channels};

fn now_secs() -> i64 {
    jiff::Timestamp::now().as_second()
}

fn ts(s: i64) -> Timestamp {
    Timestamp::from_nanos(s * 1_000_000_000)
}

#[test]
#[ignore = "network: Kraken public REST"]
fn public_history_and_pair_rules() {
    let mut h = KrakenHistory::new().unwrap();
    let p = h.pair_info(&[InstrumentId::crypto("BTC", "USD")]).unwrap();
    println!(
        "BTC/USD: tick {} lot {} min {}",
        p[0].tick, p[0].lot, p[0].ordermin
    );
    assert!(p[0].tick > Decimal::ZERO);

    let end = now_secs() / 3600 * 3600;
    let bars = h
        .bars(
            "BTC/USD",
            3600,
            Adjustment::Raw,
            ts(end - 48 * 3600),
            ts(end),
        )
        .unwrap();
    println!("hourly bars over 48 h (OHLC window): {}", bars.len());
    assert!(bars.len() >= 40, "{}", bars.len());
    assert!(bars.windows(2).all(|w| w[0].ts < w[1].ts));
    assert!(
        bars.iter()
            .all(|b| b.low <= b.open && b.open <= b.high && b.ts.as_nanos() <= end * 1_000_000_000)
    );

    // A ten-minute window of the tape, aggregated into one-minute bars and
    // compared with the OHLC endpoint's own.
    let t0 = (now_secs() - 3 * 3600) / 60 * 60;
    let mut h = h.with_pace(Duration::from_millis(1100));
    let trades = h.trades("BTC/USD", ts(t0), ts(t0 + 600)).unwrap();
    println!("trades in 10 minutes: {}", trades.len());
    assert!(!trades.is_empty());
    let from_tape =
        stratwright_kraken::history::bars_from_trades(&trades, 60, ts(t0), ts(t0 + 600));
    let from_ohlc = h
        .bars("BTC/USD", 60, Adjustment::Raw, ts(t0), ts(t0 + 600))
        .unwrap();
    println!(
        "1-min bars: tape {} ohlc {}",
        from_tape.len(),
        from_ohlc.len()
    );
    let mut same = 0;
    for b in &from_tape {
        if let Some(o) = from_ohlc.iter().find(|o| o.ts == b.ts) {
            let close = (o.close - b.close).abs() < 1e-6;
            let vol = (o.volume - b.volume).abs() < 1e-6;
            if close && vol {
                same += 1;
            } else {
                println!(
                    "differs at {}: tape c={} v={}, ohlc c={} v={}",
                    b.ts, b.close, b.volume, o.close, o.volume
                );
            }
        }
    }
    println!(
        "tape bars matching OHLC (close and volume): {same}/{}",
        from_tape.len()
    );
    assert!(same * 10 >= from_tape.len() * 9);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "network: Kraken public WebSocket"]
async fn public_market_data_reaches_the_runtime() {
    let mut inst = Instruments::new();
    let btc = inst.intern(Instrument::with_defaults(InstrumentId::crypto(
        "BTC", "USD",
    )));
    let lc = LiveConfig::new(0, std::env::temp_dir().join("unused.jsonl"));
    let (h, mut inputs) = channels(&lc);
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    // Market data needs no key; this one is never used.
    let key = KrakenKey::new("unused", "AAAA").unwrap();
    let v = KrakenVenue::new(
        key,
        KrakenConfig::new(Money(Decimal::ZERO)),
        inst,
        tx,
        h.market.clone(),
    )
    .unwrap();
    let tasks = v.spawn_market_data();
    v.execute(&Command::Subscribe { sym: btc }).await.unwrap();
    let (mut quotes, mut trades, mut bars) = (0, 0, 0);
    let until = tokio::time::Instant::now() + Duration::from_secs(75);
    while tokio::time::Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(250)).await;
        for k in inputs.drain_market() {
            match k {
                EventKind::Quote(q) if q.sym == btc => {
                    assert!(q.bid > 0.0 && q.ask >= q.bid, "{q:?}");
                    quotes += 1;
                }
                EventKind::Trade(t) if t.sym == btc => trades += 1,
                EventKind::Bar(b) if b.sym == btc => {
                    println!("bar: {b:?}");
                    assert_eq!(b.span_secs, 60);
                    assert!(b.low <= b.close && b.close <= b.high);
                    bars += 1;
                }
                _ => {}
            }
        }
    }
    for t in tasks {
        t.abort();
    }
    println!("75 s of BTC/USD: {quotes} quote batches, {trades} trades, {bars} bars");
    assert!(quotes > 0 && bars >= 1, "quotes {quotes} bars {bars}");
    let _ = SymbolId(0);
}
