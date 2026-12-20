//! Bar requests in a backtest are answered from the store with the live
//! rule: completed bars in `[start, end)`, none completed after the time of
//! asking. History before the backtest's start is there for warm-up.

use std::sync::{Arc, Mutex};

use jiff::civil::Date;
use stratwright_core::{DataPayload, DataRequest, Event, EventKind, SymbolId, Timestamp};
use stratwright_data::{Adjustment, BarRow, Store, utc_date};
use stratwright_engine::{Ctx, Strategy};
use stratwright_research::{Config, load, simulate_with, sweep::midnight};

type Seen = Arc<Mutex<Vec<(Timestamp, Result<Vec<Timestamp>, String>)>>>;

/// Asks for everything since `from` at start, and for a window running
/// into the future on every bar; keeps what came back and when.
#[derive(Debug)]
struct Asker {
    from: Timestamp,
    seen: Seen,
}

impl Strategy for Asker {
    fn name(&self) -> &str {
        "asker"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.subscribe(SymbolId(0));
        ctx.request(DataRequest::Bars {
            sym: SymbolId(0),
            timeframe_secs: 3600,
            start: self.from,
            end: Timestamp::from_secs(4_000_000_000),
            adjustment: None,
        });
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        match &ev.kind {
            EventKind::Bar(_) => {
                ctx.request(DataRequest::Bars {
                    sym: SymbolId(0),
                    timeframe_secs: 3600,
                    start: ev
                        .ts
                        .saturating_sub(std::time::Duration::from_secs(5 * 3600)),
                    end: Timestamp::from_secs(4_000_000_000),
                    adjustment: None,
                });
            }
            EventKind::Data(d) => {
                let got = match &*d.payload {
                    DataPayload::Bars(b) => Ok(b.iter().map(|(t, _)| *t).collect()),
                    DataPayload::Error(e) => Err(e.clone()),
                    other => Err(format!("{other:?}")),
                };
                self.seen.lock().unwrap().push((ctx.now(), got));
            }
            _ => {}
        }
    }
}

fn store_with_three_days(dir: &std::path::Path) -> Store {
    let store = Store::new(dir);
    let t0 = midnight(Date::constant(2025, 1, 1)).as_nanos() / 1_000_000_000;
    let mut by_day: std::collections::BTreeMap<Date, Vec<BarRow>> = Default::default();
    for h in 1..=72i64 {
        let ts = Timestamp::from_secs(t0 + h * 3600);
        let px = 100.0 + h as f64;
        by_day.entry(utc_date(ts)).or_default().push(BarRow {
            ts,
            span_secs: 3600,
            open: px,
            high: px,
            low: px,
            close: px,
            volume: 1.0,
        });
    }
    for (d, rows) in by_day {
        store
            .write_bars("alpaca", "BTC/USD", 3600, Adjustment::Raw, d, &rows)
            .unwrap();
    }
    store
}

fn run(from: Timestamp) -> Vec<(Timestamp, Result<Vec<Timestamp>, String>)> {
    let dir = tempfile::tempdir().unwrap();
    let store = store_with_three_days(dir.path());
    let cfg = Config::parse(
        r#"
start = "2025-01-03"
end = "2025-01-04"
initial_cash = 1000
[bars]
span_secs = 3600
adjustment = "raw"
[[strategy]]
kind = "sma_cross"
symbol = "BTC/USD"
fast = 2
slow = 3
weight = 0.1
"#,
    )
    .unwrap();
    let data = load(&cfg, &store).unwrap();
    let seen: Seen = Arc::default();
    let s: Box<dyn Strategy> = Box::new(Asker {
        from,
        seen: seen.clone(),
    });
    simulate_with(&cfg, &data, None, Some(vec![s])).unwrap();
    seen.lock().unwrap().clone()
}

#[test]
fn warm_up_comes_from_before_the_start_and_never_from_the_future() {
    let jan1 = midnight(Date::constant(2025, 1, 1));
    let seen = run(jan1);
    assert!(seen.len() > 20, "{}", seen.len());
    // The first answer is the warm-up: two full days before the backtest.
    let (now0, first) = &seen[0];
    let first = first.as_ref().unwrap();
    assert!(first.len() >= 47, "warm-up of {} bars", first.len());
    assert!(first.iter().all(|t| t <= now0));
    assert_eq!(
        *first.last().unwrap(),
        *now0,
        "up to and including the bar just completed"
    );
    for (now, got) in &seen {
        let got = got.as_ref().unwrap();
        assert!(
            got.iter().all(|t| t <= now),
            "a bar from after {now}: {got:?}"
        );
        assert!(got.windows(2).all(|w| w[0] < w[1]));
    }
    // Every on-bar request saw exactly the last five hours up to now.
    assert!(
        seen[1..]
            .iter()
            .all(|(_, g)| g.as_ref().unwrap().len() == 5 || g.as_ref().unwrap().len() == 6)
    );
}

#[test]
fn a_day_never_downloaded_is_an_error_not_a_gap() {
    let dec31 = midnight(Date::constant(2024, 12, 31));
    let seen = run(dec31);
    let e = seen[0].1.as_ref().unwrap_err();
    assert!(
        e.contains("2024-12-31") && e.contains("stratwright download"),
        "{e}"
    );
}

/// A timer every hour, forever.
#[derive(Debug)]
struct Hourly(Arc<Mutex<(Vec<Timestamp>, Option<Timestamp>)>>);

impl Strategy for Hourly {
    fn name(&self) -> &str {
        "hourly"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.subscribe(SymbolId(0));
        ctx.schedule(
            ctx.now()
                .saturating_add(std::time::Duration::from_secs(3600)),
            0,
        );
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        if let EventKind::Timer(_) = ev.kind {
            self.0.lock().unwrap().0.push(ev.ts);
            ctx.schedule(
                ev.ts.saturating_add(std::time::Duration::from_secs(3600)),
                0,
            );
        }
    }
    fn on_stop(&mut self, ctx: &mut Ctx<'_>) {
        self.0.lock().unwrap().1 = Some(ctx.now());
    }
}

/// A repeating timer ends with the config's end date, or the window's end,
/// and the strategy is still stopped.
#[test]
fn a_repeating_timer_ends_with_the_backtest() {
    let dir = tempfile::tempdir().unwrap();
    let store = store_with_three_days(dir.path());
    let cfg = Config::parse(
        r#"
start = "2025-01-02"
end = "2025-01-04"
initial_cash = 1000
[bars]
span_secs = 3600
adjustment = "raw"
[[strategy]]
kind = "sma_cross"
symbol = "BTC/USD"
fast = 2
slow = 3
weight = 0.1
"#,
    )
    .unwrap();
    let data = load(&cfg, &store).unwrap();
    let end = midnight(Date::constant(2025, 1, 4));
    let jan3 = midnight(Date::constant(2025, 1, 3));
    for (window, until) in [
        (None, end),
        (Some((midnight(Date::constant(2025, 1, 2)), jan3)), jan3),
    ] {
        let seen = Arc::new(Mutex::new((vec![], None)));
        let s: Box<dyn Strategy> = Box::new(Hourly(seen.clone()));
        simulate_with(&cfg, &data, window, Some(vec![s])).unwrap();
        let (timers, stopped) = seen.lock().unwrap().clone();
        assert!(!timers.is_empty());
        assert!(timers.iter().all(|t| *t < until), "{:?}", timers.last());
        // The last hourly timer before the end fired.
        let last = *timers.last().unwrap();
        assert!(
            last.saturating_add(std::time::Duration::from_secs(3600)) >= until,
            "{last}"
        );
        let stopped = stopped.expect("on_stop ran");
        assert!(stopped < until, "{stopped}");
    }
}

/// A request names its adjustment: the store's files for it are read, the
/// run's when it names none, and one never downloaded is said to be
/// missing. Days read are kept per adjustment, never mixed.
#[test]
fn a_request_reads_the_store_as_adjusted_as_it_asks() {
    use stratwright_core::{InstrumentId, Instruments};
    use stratwright_research::backtest::{History, StoreBars};
    use stratwright_sim::DataProvider;
    let dir = tempfile::tempdir().unwrap();
    let store = Store::new(dir.path());
    let t0 = midnight(Date::constant(2025, 1, 1)).as_nanos() / 1_000_000_000;
    let rows = |px: f64| -> Vec<BarRow> {
        (1..=3i64)
            .map(|h| BarRow {
                ts: Timestamp::from_secs(t0 + h * 3600),
                span_secs: 3600,
                open: px,
                high: px,
                low: px,
                close: px,
                volume: 1.0,
            })
            .collect()
    };
    let d = Date::constant(2025, 1, 1);
    for (adj, px) in [(Adjustment::Raw, 200.0), (Adjustment::Split, 100.0)] {
        store
            .write_bars("alpaca", "SPY", 3600, adj, d, &rows(px))
            .unwrap();
    }
    let mut inst = Instruments::new();
    let spy = inst.intern(stratwright_core::Instrument::with_defaults(
        InstrumentId::equity("SPY"),
    ));
    let mut bars = StoreBars::new(History {
        store,
        venue: "alpaca".into(),
        adjustment: Adjustment::Raw,
    });
    let now = Timestamp::from_secs(t0 + 4 * 3600);
    let mut ask = |adjustment| {
        let req = DataRequest::Bars {
            sym: spy,
            timeframe_secs: 3600,
            start: Timestamp::from_secs(t0),
            end: now,
            adjustment,
        };
        match bars.answer(now, &req, &inst).unwrap() {
            DataPayload::Bars(b) => Ok(b.iter().map(|(_, b)| b.close).collect::<Vec<_>>()),
            DataPayload::Error(e) => Err(e),
            other => panic!("{other:?}"),
        }
    };
    assert_eq!(ask(None), Ok(vec![200.0; 3]), "the run's: raw");
    assert_eq!(ask(Some(Adjustment::Split)), Ok(vec![100.0; 3]));
    assert_eq!(ask(Some(Adjustment::Raw)), Ok(vec![200.0; 3]));
    assert_eq!(
        ask(None),
        Ok(vec![200.0; 3]),
        "kept apart from the split days"
    );
    let e = ask(Some(Adjustment::All)).unwrap_err();
    assert!(
        e.contains("SPY 3600s all bars for 2025-01-01 are not in the store"),
        "{e}"
    );
}
