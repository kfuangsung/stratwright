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
