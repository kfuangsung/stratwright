//! The no-lookahead harness.
//!
//! Run a backtest once. Then, for each cut time `t`, run it again with every
//! market price *after* `t` perturbed at random. A strategy that only uses
//! the past must send exactly the same commands up to `t` in both runs. Any
//! difference means a command at or before `t` depended on a later price.

use rand_chacha::ChaCha8Rng;
use rand_core::{RngCore, SeedableRng};
use stratwright_core::{Command, Event, EventKind, Feed, Timestamp};

use crate::backtest::Backtest;

/// Wraps a feed and scales every price of every market event stamped after
/// `after` by an independent random factor in `[1 − amp, 1 + amp]`.
#[derive(Debug)]
pub struct Perturb<F> {
    inner: F,
    after: Timestamp,
    amp: f64,
    rng: ChaCha8Rng,
    head: Option<Event>,
}

impl<F: Feed> Perturb<F> {
    pub fn new(inner: F, after: Timestamp, seed: u64, amp: f64) -> Self {
        let mut p = Self {
            inner,
            after,
            amp,
            rng: ChaCha8Rng::seed_from_u64(seed),
            head: None,
        };
        p.load();
        p
    }

    fn factor(&mut self) -> f64 {
        let u = self.rng.next_u64() as f64 / u64::MAX as f64;
        1.0 + self.amp * (2.0 * u - 1.0)
    }

    fn load(&mut self) {
        self.head = self.inner.next().map(|mut e| {
            if e.ts > self.after {
                let k = self.factor();
                match &mut e.kind {
                    EventKind::Bar(b) => {
                        b.open *= k;
                        b.high *= k;
                        b.low *= k;
                        b.close *= k;
                    }
                    EventKind::Quote(q) => {
                        q.bid *= k;
                        q.ask *= k;
                    }
                    EventKind::Trade(t) => t.price *= k,
                    _ => {}
                }
            }
            e
        });
    }
}

impl<F: Feed> Feed for Perturb<F> {
    fn peek(&self) -> Option<&Event> {
        self.head.as_ref()
    }

    fn next(&mut self) -> Option<Event> {
        let e = self.head.take();
        if e.is_some() {
            self.load();
        }
        e
    }
}

/// The first command that differed between the clean and perturbed runs.
#[derive(Debug, Clone, PartialEq)]
pub struct Leak {
    pub cut: Timestamp,
    pub index: usize,
    pub clean: Option<(Timestamp, Command)>,
    pub perturbed: Option<(Timestamp, Command)>,
}

impl std::fmt::Display for Leak {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "lookahead: command #{} at or before {} differs when only later prices change\n  clean:     {:?}\n  perturbed: {:?}",
            self.index, self.cut, self.clean, self.perturbed
        )
    }
}

fn orders_until(journal: &[(Timestamp, Command)], cut: Timestamp) -> Vec<(Timestamp, Command)> {
    journal
        .iter()
        .filter(|(t, c)| *t <= cut && !matches!(c, Command::Log { .. }))
        .cloned()
        .collect()
}

/// Up to `n` cut times spread over the commands of a clean run.
pub fn auto_cuts(journal: &[(Timestamp, Command)], n: usize) -> Vec<Timestamp> {
    let ts: Vec<Timestamp> = journal
        .iter()
        .filter(|(_, c)| !matches!(c, Command::Log { .. }))
        .map(|(t, _)| *t)
        .collect();
    if ts.is_empty() || n == 0 {
        return vec![];
    }
    let mut cuts: Vec<Timestamp> = (1..=n).map(|k| ts[(ts.len() - 1) * k / (n + 1)]).collect();
    cuts.dedup();
    cuts
}

/// Runs the check. `build(None)` must give the clean backtest and
/// `build(Some((cut, seed)))` the same backtest with its feeds wrapped in
/// [`Perturb`] at that cut.
pub fn check<B>(build: B, cuts: usize, seed: u64) -> Result<usize, Box<Leak>>
where
    B: Fn(Option<(Timestamp, u64)>) -> Backtest,
{
    let clean = build(None).run().expect("clean run").bt;
    let clean = clean.journal().to_vec();
    let points = auto_cuts(&clean, cuts);
    for (k, &cut) in points.iter().enumerate() {
        let run = build(Some((cut, seed.wrapping_add(k as u64))))
            .run()
            .expect("perturbed run")
            .bt;
        let a = orders_until(&clean, cut);
        let b = orders_until(run.journal(), cut);
        if a != b {
            let index = a
                .iter()
                .zip(&b)
                .position(|(x, y)| x != y)
                .unwrap_or(a.len().min(b.len()));
            return Err(Box::new(Leak {
                cut,
                index,
                clean: a.get(index).cloned(),
                perturbed: b.get(index).cloned(),
            }));
        }
    }
    Ok(points.len())
}

#[cfg(test)]
mod tests {
    use stratwright_core::{
        Bar, LogLevel, Quote, SessionEvent, SessionPhase, SymbolId, Trade, VecFeed,
    };

    use super::*;

    fn t(s: i64) -> Timestamp {
        Timestamp::from_secs(1_700_000_000 + s)
    }

    fn events() -> Vec<Event> {
        let bar = EventKind::Bar(Bar {
            sym: SymbolId(0),
            span_secs: 60,
            open: 10.0,
            high: 12.0,
            low: 9.0,
            close: 11.0,
            volume: 5.0,
        });
        let quote = EventKind::Quote(Quote {
            sym: SymbolId(0),
            bid: 10.0,
            ask: 10.5,
            bid_size: 1.0,
            ask_size: 2.0,
        });
        let trade = EventKind::Trade(Trade {
            sym: SymbolId(0),
            price: 10.2,
            size: 3.0,
        });
        let session = EventKind::Session(SessionEvent::new(SessionPhase::Open));
        vec![
            Event::new(t(1), bar.clone()),
            Event::new(t(2), quote.clone()),
            Event::new(t(3), bar),
            Event::new(t(4), quote),
            Event::new(t(5), trade),
            Event::new(t(6), session),
        ]
    }

    #[test]
    fn perturb_scales_every_price_after_the_cut_by_one_uniform_factor_each() {
        let (seed, amp) = (9, 0.05);
        let mut p = Perturb::new(VecFeed::new(events()), t(2), seed, amp);
        // The factors the feed must have drawn, in order: one per event
        // after the cut.
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let mut k = || 1.0 + amp * (2.0 * (rng.next_u64() as f64 / u64::MAX as f64) - 1.0);
        let close = |a: f64, b: f64| (a - b).abs() < 1e-12;
        assert_eq!(p.peek().map(|e| e.ts), Some(t(1)));
        let got: Vec<Event> = std::iter::from_fn(|| p.next()).collect();
        assert_eq!(got.len(), 6);
        // At or before the cut: untouched.
        assert_eq!(format!("{:?}", &got[..2]), format!("{:?}", &events()[..2]));
        let EventKind::Bar(b) = got[2].kind else {
            panic!()
        };
        let k1 = k();
        assert!((1.0 - amp..=1.0 + amp).contains(&k1) && k1 != 1.0);
        assert!(close(b.open, 10.0 * k1) && close(b.high, 12.0 * k1));
        assert!(close(b.low, 9.0 * k1) && close(b.close, 11.0 * k1));
        assert_eq!(b.volume, 5.0, "volume is not a price");
        let EventKind::Quote(q) = got[3].kind else {
            panic!()
        };
        let k2 = k();
        assert!(close(q.bid, 10.0 * k2) && close(q.ask, 10.5 * k2));
        assert_eq!((q.bid_size, q.ask_size), (1.0, 2.0));
        let EventKind::Trade(tr) = got[4].kind else {
            panic!()
        };
        assert!(close(tr.price, 10.2 * k()));
        assert_eq!(tr.size, 3.0);
        assert!(matches!(got[5].kind, EventKind::Session(_)));
        assert!(p.peek().is_none() && p.next().is_none());

        // Many draws stay in the band and centre on 1.
        let many: Vec<f64> = (0..2000).map(|_| k()).collect();
        assert!(many.iter().all(|f| (1.0 - amp..=1.0 + amp).contains(f)));
        let mean = many.iter().sum::<f64>() / many.len() as f64;
        assert!((mean - 1.0).abs() < 0.005, "{mean}");
    }

    fn cmd(n: i64) -> Command {
        Command::Subscribe {
            sym: SymbolId(n as u32),
        }
    }

    fn log() -> Command {
        Command::Log {
            strategy: None,
            level: LogLevel::Info,
            msg: "x".into(),
        }
    }

    #[test]
    fn cuts_spread_over_commands_and_ignore_logs() {
        let mut journal: Vec<(Timestamp, Command)> = (1..=10).map(|s| (t(s), cmd(s))).collect();
        journal.push((t(100), log()));
        journal.insert(0, (t(0), log()));
        // Indices 9·k/4 for k = 1..3 of the ten commands: 2, 4, 6.
        assert_eq!(auto_cuts(&journal, 3), [t(3), t(5), t(7)]);
        assert_eq!(auto_cuts(&journal, 0), Vec::<Timestamp>::new());
        assert_eq!(auto_cuts(&[(t(1), log())], 3), Vec::<Timestamp>::new());
        let same: Vec<(Timestamp, Command)> = (0..5).map(|n| (t(7), cmd(n))).collect();
        assert_eq!(auto_cuts(&same, 3), [t(7)], "one instant, one cut");

        let upto = orders_until(&journal, t(3));
        assert_eq!(upto, [(t(1), cmd(1)), (t(2), cmd(2)), (t(3), cmd(3))]);
    }

    #[test]
    fn a_leak_says_where_and_what() {
        let leak = Leak {
            cut: t(5),
            index: 2,
            clean: Some((t(4), cmd(1))),
            perturbed: None,
        };
        assert_eq!(
            leak.to_string(),
            format!(
                "lookahead: command #2 at or before {} differs when only later prices change\n  clean:     Some(({:?}, Subscribe {{ sym: SymbolId(1) }}))\n  perturbed: None",
                t(5),
                t(4)
            )
        );
    }
}
