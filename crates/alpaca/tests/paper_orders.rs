//! Option orders on the paper account, end to end: chain → pick → order →
//! cancel, for one contract and for a two-leg combo, and a close of a
//! contract the account does not hold (refused). Places real paper
//! orders, so it is ignored by default and run by hand:
//! `scripts/paper-env.sh cargo test -p stratwright-alpaca --test
//! paper_orders -- --ignored --nocapture`.
//!
//! Every order is priced to never fill (a $0.01 limit, a $0.01 debit), sits
//! within the $50 paper cap, and is canceled by its own id before the test
//! ends, whatever happens. Underlyings in `SW_BLOCKED_SYMBOLS` are skipped
//! without being named.

use std::{collections::BTreeSet, time::Duration};

use rust_decimal_macros::dec;
use stratwright_alpaca::{AdapterConfig, AlpacaVenue, Credentials, PaperGuard};
use stratwright_core::{
    ChainQuote, ChainRequest, ClientOrderId, Command, DataPayload, DataRequest, EventKind,
    Instrument, InstrumentId, Instruments, Money, OrderIntent, OrderKind, OrderUpdate,
    PositionIntent, Price, Qty, Right, Side, StrategyId, SymbolId, TimeInForce,
};
use stratwright_live::{LiveConfig, Venue, channels};
use tokio::sync::mpsc::UnboundedReceiver;

const CANDIDATES: [&str; 4] = ["SPY", "QQQ", "IWM", "DIA"];
const S: StrategyId = StrategyId(0);

fn blocked() -> BTreeSet<String> {
    let v = std::env::var("SW_BLOCKED_SYMBOLS").unwrap_or_default();
    let mut out = BTreeSet::new();
    for t in v.split(|c: char| c == ',' || c.is_whitespace()) {
        let t = t
            .trim_matches(|c: char| matches!(c, '[' | ']' | '"' | '\''))
            .to_uppercase();
        if t.is_empty() {
            continue;
        }
        assert!(
            t.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '/' | '-')),
            "SW_BLOCKED_SYMBOLS has an entry that is not a ticker"
        );
        out.insert(t);
    }
    out
}

/// Until `cid` reports something `done` accepts (or 20 s pass).
async fn wait(
    rx: &mut UnboundedReceiver<EventKind>,
    cid: ClientOrderId,
    done: fn(&OrderUpdate) -> bool,
) -> Vec<OrderUpdate> {
    let mut seen = vec![];
    let _ = tokio::time::timeout(Duration::from_secs(20), async {
        while let Some(k) = rx.recv().await {
            if let EventKind::Order(o) = k
                && o.cid == cid
            {
                let end = done(&o.update);
                seen.push(o.update);
                if end {
                    return;
                }
            }
        }
    })
    .await;
    seen
}

fn accepted_or_rejected(u: &OrderUpdate) -> bool {
    matches!(u, OrderUpdate::Accepted | OrderUpdate::Rejected(_))
}

fn closed(u: &OrderUpdate) -> bool {
    matches!(
        u,
        OrderUpdate::Canceled | OrderUpdate::Rejected(_) | OrderUpdate::Expired
    )
}

/// Two puts of one expiry, cheap enough for the cap: (higher, lower).
fn pick(chain: &[ChainQuote]) -> Option<(ChainQuote, ChainQuote)> {
    let cheap: Vec<&ChainQuote> = chain
        .iter()
        .filter(|q| q.bid >= 0.05 && q.ask > q.bid && q.ask <= 0.45)
        .collect();
    // Expiry ascending, then strike descending: the first two of an expiry
    // are adjacent strikes, the higher one dearer.
    let mut by: Vec<&ChainQuote> = cheap;
    by.sort_by(|a, b| {
        let k = |q: &ChainQuote| match &q.id {
            InstrumentId::EquityOption { expiry, strike, .. } => (*expiry, -strike.0),
            _ => unreachable!(),
        };
        k(a).cmp(&k(b))
    });
    by.windows(2)
        .find(|w| match (&w[0].id, &w[1].id) {
            (
                InstrumentId::EquityOption { expiry: a, .. },
                InstrumentId::EquityOption { expiry: b, .. },
            ) => a == b,
            _ => false,
        })
        .map(|w| (w[0].clone(), w[1].clone()))
}

#[test]
#[ignore = "places (and cancels) paper orders; needs the paper keys"]
fn option_orders_reach_alpaca_and_are_canceled() {
    let creds = Credentials::from_env().unwrap();
    assert!(creds.is_paper_key(), "paper keys only");
    let blocked = blocked();
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async move {
        let lc = LiveConfig::new(0, std::env::temp_dir().join("unused.jsonl"));
        let (h, _inputs) = channels(&lc);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let cfg = AdapterConfig {
            guard: PaperGuard {
                max_order_notional: Money(dec!(50)),
                blocked: blocked.clone(),
            },
            stock_feed: alpacars::data::enums::DataFeed::Iex,
            trading_url: None,
            trading_stream_url: None,
            data_stream_url: None,
            market_data: true,
            data_url: None,
            bar_adjustment: None,
        };
        // Refuses anything but a PA account.
        let v = AlpacaVenue::connect_paper(creds, cfg, Instruments::new(), tx, h.market.clone())
            .await
            .unwrap();
        // Order reports only: the soak on these keys holds the market-data
        // stream, and quotes come from the chain answer.
        let tasks = v.spawn_order_reports();
        tokio::time::sleep(Duration::from_secs(3)).await;

        #[allow(clippy::disallowed_methods)] // a live check reads the clock
        let now = jiff::Timestamp::now();
        let today = jiff::tz::TimeZone::UTC.to_datetime(now).date();
        let underlying = CANDIDATES
            .iter()
            .find(|u| !blocked.contains(**u))
            .expect("every candidate is blocked");
        let DataPayload::OptionChain(chain) = v
            .answer(&DataRequest::OptionChain(ChainRequest {
                underlying: (*underlying).into(),
                expiry_from: today.checked_add(jiff::Span::new().days(7)).unwrap(),
                expiry_to: today.checked_add(jiff::Span::new().days(45)).unwrap(),
                right: Some(Right::Put),
                strike_min: None,
                strike_max: None,
            }))
            .await
        else {
            panic!("no chain");
        };
        let (hi, lo) = pick(&chain).expect("two cheap puts of one expiry");
        println!(
            "chain: {} puts; picked {} ({}/{}) and {} ({}/{})",
            chain.len(),
            hi.id,
            hi.bid,
            hi.ask,
            lo.id,
            lo.bid,
            lo.ask
        );
        let (s_hi, s_lo) = (SymbolId(0), SymbolId(1));
        for (sym, q) in [(s_hi, &hi), (s_lo, &lo)] {
            v.execute(&Command::Register {
                sym,
                instrument: Instrument::with_defaults(q.id.clone()),
            })
            .await
            .unwrap();
            v.note_touch(sym, q.bid, q.ask);
        }

        let seed =
            (now.as_nanosecond() as u128).wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835);
        let cid = |i: u128| {
            ClientOrderId::from_random_bits(
                seed.wrapping_add(i.wrapping_mul(0x1000_0000_0000_0001)),
            )
        };
        let (single, leg_hi, leg_lo, close) = (cid(1), cid(2), cid(3), cid(4));
        let ours = [single, leg_hi, leg_lo, close];
        let intent = |sym, side, kind| OrderIntent {
            sym,
            side,
            qty: Qty(dec!(1)),
            kind,
            tif: TimeInForce::Day,
            extended_hours: false,
            position_intent: None,
        };

        let run = async {
            // One contract, bid $0.01, as an opening buy.
            let r = v
                .execute(&Command::Submit {
                    strategy: S,
                    cid: single,
                    intent: intent(
                        s_hi,
                        Side::Buy,
                        OrderKind::Limit {
                            limit: Price(dec!(0.01)),
                        },
                    )
                    .with_position_intent(PositionIntent::BuyToOpen),
                })
                .await;
            println!("single: submit {r:?}");
            if r.is_ok() {
                let a = wait(&mut rx, single, accepted_or_rejected).await;
                println!("single: {a:?}");
                assert!(a.contains(&OrderUpdate::Accepted), "{a:?}");
                // Alpaca holds it with the intent we sent.
                let DataPayload::Account(acct) = v.answer(&DataRequest::Account).await else {
                    panic!("no account");
                };
                let mine = acct.orders.iter().find(|o| o.cid == Some(single));
                println!(
                    "single: listed {}, intent {:?}, status {:?}",
                    mine.is_some(),
                    mine.and_then(|o| o.position_intent),
                    mine.map(|o| &o.status)
                );
                assert_eq!(
                    mine.and_then(|o| o.position_intent),
                    Some(PositionIntent::BuyToOpen)
                );
                assert!(
                    !acct.positions.iter().any(|p| p.id == hi.id),
                    "the account holds none of the contract"
                );
                v.execute(&Command::Cancel {
                    strategy: S,
                    cid: single,
                })
                .await
                .unwrap();
                let c = wait(&mut rx, single, closed).await;
                println!("single: {c:?}");
                assert!(c.contains(&OrderUpdate::Canceled), "{c:?}");

                // A close of a contract the account does not hold: Alpaca
                // refuses it. Priced above the ask, so it could not fill
                // even if it were taken.
                let r = v
                    .execute(&Command::Submit {
                        strategy: S,
                        cid: close,
                        intent: intent(
                            s_hi,
                            Side::Sell,
                            OrderKind::Limit {
                                limit: Price(dec!(0.49)),
                            },
                        )
                        .with_position_intent(PositionIntent::SellToClose),
                    })
                    .await;
                println!("close without a position: submit {r:?}");
                let refused = match r {
                    Err(_) => true,
                    Ok(()) => {
                        let u = wait(&mut rx, close, accepted_or_rejected).await;
                        println!("close without a position: {u:?}");
                        u.iter().any(|u| matches!(u, OrderUpdate::Rejected(_)))
                    }
                };
                assert!(refused, "Alpaca took a close of nothing");
            }

            // A put debit spread: buy the higher strike, sell the lower, for
            // a $0.01 debit.
            let r = v
                .execute(&Command::SubmitCombo {
                    strategy: S,
                    combo: leg_hi,
                    legs: vec![
                        (leg_hi, intent(s_hi, Side::Buy, OrderKind::Market)),
                        (leg_lo, intent(s_lo, Side::Sell, OrderKind::Market)),
                    ],
                    units: Qty(dec!(1)),
                    net_limit: Some(Price(dec!(0.01))),
                    tif: TimeInForce::Day,
                })
                .await;
            println!("combo: submit {r:?}");
            if r.is_ok() {
                let a = wait(&mut rx, leg_lo, accepted_or_rejected).await;
                println!("combo, lower leg: {a:?}");
                let s = v.order_state(leg_hi).await.unwrap();
                println!("combo, higher leg state: {s:?}");
                let snap = v.snapshot().await.unwrap();
                let listed = ours
                    .iter()
                    .filter(|c| {
                        snap.open_orders
                            .iter()
                            .any(|o| o.client_id == stratwright_live::render_cid(**c))
                    })
                    .count();
                println!("combo: {listed} of our ids listed open in the snapshot");
                assert!(a.contains(&OrderUpdate::Accepted), "{a:?}");
                v.execute(&Command::Cancel {
                    strategy: S,
                    cid: leg_lo,
                })
                .await
                .unwrap();
                let c = wait(&mut rx, leg_hi, closed).await;
                println!("combo, higher leg after canceling the lower: {c:?}");
                assert!(c.contains(&OrderUpdate::Canceled), "{c:?}");
            }
        };
        let outcome = tokio::time::timeout(Duration::from_secs(120), run).await;

        // Whatever happened: nothing of ours stays open.
        for c in ours {
            if let Ok(Some(s)) = v.order_state(c).await
                && s.open
            {
                let r = v
                    .execute(&Command::Cancel {
                        strategy: S,
                        cid: c,
                    })
                    .await;
                println!("cleanup: canceled a leftover order: {r:?}");
            }
        }
        for c in ours {
            let s = v.order_state(c).await.unwrap();
            assert!(s.is_none_or(|s| !s.open), "{c} still open");
        }
        for t in tasks {
            t.abort();
        }
        outcome.expect("timed out");
    });
}
