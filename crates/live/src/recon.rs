//! Reconciliation: the engine's view against the venue's account.
//!
//! The account may be shared (another bot may trade the same paper account),
//! so anything stratwright did not open is **foreign** and left alone:
//! - orders without our client-id prefix are never looked at;
//! - a venue position larger than ours in the same direction is ours plus
//!   a foreign part.
//!
//! What counts as a problem:
//! - one of our orders open at the venue that the engine thinks is closed
//!   (an orphan): resynced at once;
//! - an order the engine thinks is open that the venue does not list, twice
//!   in a row (once could be a report in flight): resynced;
//! - a position the venue's account cannot contain (smaller, or the other
//!   direction), twice in a row: the engine halts. For an option, or the
//!   shares of an underlying the engine holds options on, only once it
//!   has lasted a grace window too, the venue asked meanwhile to look for
//!   the account activity that would explain it: venues book expiries,
//!   assignments and exercises overnight, changing positions before the
//!   activity is reported.

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use rust_decimal::Decimal;
use stratwright_core::{ClientOrderId, InstrumentId, SymbolId, Timestamp};
use stratwright_engine::Engine;

use crate::venue::Snapshot;

/// Every client order id stratwright sends starts with this. Orders
/// without it are someone else's and are never cancelled or replaced.
pub const CID_PREFIX: &str = "sw-";

pub fn render_cid(cid: ClientOrderId) -> String {
    format!("{CID_PREFIX}{cid}")
}

/// Ours, if it carries the prefix and a valid id.
pub fn parse_cid(s: &str) -> Option<ClientOrderId> {
    s.strip_prefix(CID_PREFIX)?.parse().ok()
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Counts {
    pub runs: u64,
    pub orphans: u64,
    pub missing: u64,
    /// Symbols where the venue holds more than we do: someone else's part.
    pub foreign_positions: u64,
    pub mismatches: u64,
    /// Option-related mismatches held back by the grace window, a symbol
    /// a run.
    pub graced: u64,
}

#[derive(Debug, Default)]
pub struct Outcome {
    pub resync: Vec<ClientOrderId>,
    pub halt: Option<String>,
    /// An option-related mismatch is in its grace window: ask the venue
    /// for its account activity now ([`crate::Venue::poll_activity`]).
    pub poll_activity: bool,
}

#[derive(Debug, Default)]
pub struct Reconciler {
    missing: BTreeMap<ClientOrderId, u32>,
    positions: BTreeMap<SymbolId, u32>,
    /// When each option-related mismatch was first seen, while it lasts.
    since: BTreeMap<SymbolId, Timestamp>,
    grace: Duration,
    counts: Counts,
}

impl Reconciler {
    /// A reconciler whose option-related mismatches halt only once they
    /// have lasted `grace` (none by default).
    pub fn with_grace(grace: Duration) -> Self {
        Self {
            grace,
            ..Self::default()
        }
    }

    pub fn counts(&self) -> Counts {
        self.counts
    }

    /// Compares the engine with the venue's account at `now`.
    pub fn check(&mut self, engine: &Engine, snap: &Snapshot, now: Timestamp) -> Outcome {
        self.counts.runs += 1;
        let mut out = Outcome::default();

        let at_venue: BTreeSet<ClientOrderId> = snap
            .open_orders
            .iter()
            .filter_map(|o| parse_cid(&o.client_id))
            .collect();
        let open: BTreeSet<ClientOrderId> = engine
            .orders()
            .filter(|o| o.status().is_open())
            .map(|o| o.cid)
            .collect();
        for cid in at_venue.difference(&open) {
            // Ours only if this engine placed it: another stratwright
            // process on the account uses the same prefix.
            if engine.order(*cid).is_some() {
                self.counts.orphans += 1;
                out.resync.push(*cid);
            }
        }
        let mut missing = BTreeMap::new();
        for cid in open.difference(&at_venue) {
            // An order still pending its first ack may not be listed yet.
            let n = self.missing.get(cid).copied().unwrap_or(0) + 1;
            if n >= 2 {
                self.counts.missing += 1;
                out.resync.push(*cid);
            } else {
                missing.insert(*cid, n);
            }
        }
        self.missing = missing;

        // Underlyings of the options the engine holds: their shares move
        // when one is assigned or exercised.
        let underlyings: BTreeSet<&str> = engine
            .ledger()
            .positions()
            .filter(|(_, p)| !p.qty.is_zero())
            .filter_map(|(sym, _)| match &engine.instruments().get(sym)?.id {
                InstrumentId::EquityOption { underlying, .. } => Some(underlying.as_str()),
                _ => None,
            })
            .collect();
        let mut strikes = BTreeMap::new();
        let mut since = BTreeMap::new();
        let mut bad = vec![];
        for (sym, pos) in engine.ledger().positions() {
            let ours = pos.qty.0;
            if ours.is_zero() {
                continue;
            }
            let Some(inst) = engine.instruments().get(sym) else {
                continue;
            };
            let theirs: Decimal = snap
                .positions
                .iter()
                .filter(|(id, _)| *id == inst.id)
                .map(|(_, q)| *q)
                .sum();
            let contained =
                theirs.is_sign_negative() == ours.is_sign_negative() && theirs.abs() >= ours.abs();
            if contained {
                if theirs.abs() > ours.abs() {
                    self.counts.foreign_positions += 1;
                }
                continue;
            }
            let n = self.positions.get(&sym).copied().unwrap_or(0) + 1;
            strikes.insert(sym, n);
            let optional = match &inst.id {
                InstrumentId::EquityOption { .. } => true,
                InstrumentId::Equity { ticker } => underlyings.contains(ticker.as_str()),
                _ => false,
            };
            if optional {
                let first = self.since.get(&sym).copied().unwrap_or(now);
                since.insert(sym, first);
                out.poll_activity = true;
                if now < first.saturating_add(self.grace) {
                    self.counts.graced += 1;
                    continue;
                }
            }
            if n >= 2 {
                self.counts.mismatches += 1;
                bad.push(format!("{}: engine {ours}, venue {theirs}", inst.id));
            }
        }
        self.positions = strikes;
        self.since = since;
        if !bad.is_empty() {
            out.halt = Some(format!("reconcile: {}", bad.join("; ")));
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;
    use stratwright_core::{
        Adoption, Event, Instrument, Instruments, Money, Price, Qty, VenueCapabilities,
    };
    use stratwright_engine::{Ctx, EngineConfig, Strategy};

    use super::*;

    struct Idle;

    impl Strategy for Idle {
        fn name(&self) -> &str {
            "idle"
        }
        fn on_event(&mut self, _: &Event, _: &mut Ctx<'_>) {}
    }

    fn put() -> InstrumentId {
        InstrumentId::parse_occ("SPY270115P00500000").unwrap()
    }

    fn eq(t: &str) -> InstrumentId {
        InstrumentId::equity(t)
    }

    /// An engine holding `held`, adopted in that order.
    fn engine(held: &[(InstrumentId, Decimal)]) -> Engine {
        let cfg = EngineConfig::new(VenueCapabilities::permissive(), Money(dec!(100000)));
        let mut e = Engine::new(cfg, Instruments::new());
        e.add_strategy(Box::new(Idle)).unwrap();
        for (id, qty) in held {
            e.adopt(&Adoption {
                strategy: "idle".into(),
                instrument: Instrument::with_defaults(id.clone()),
                qty: Qty(*qty),
                avg_cost: Price(dec!(1)),
            })
            .unwrap();
        }
        e
    }

    fn venue(held: &[(InstrumentId, Decimal)]) -> Snapshot {
        Snapshot {
            positions: held.to_vec(),
            ..Snapshot::default()
        }
    }

    fn at(s: i64) -> Timestamp {
        Timestamp::from_secs(1_800_000_000 + s)
    }

    /// A short put, and the shares it would deliver against; neither is
    /// at the venue any longer (expired, a call assigned...). They halt
    /// only after five minutes, the venue asked for its activity at every
    /// run until then.
    #[test]
    fn an_option_mismatch_halts_only_after_its_grace_asking_for_activity_meanwhile() {
        let e = engine(&[
            (put(), dec!(-1)),
            (eq("SPY"), dec!(100)),
            (eq("QQQ"), dec!(10)),
        ]);
        let gone = venue(&[(eq("QQQ"), dec!(10))]);
        let mut r = Reconciler::with_grace(Duration::from_secs(300));
        for (n, s) in [0, 60, 299].into_iter().enumerate() {
            let out = r.check(&e, &gone, at(s));
            assert_eq!(out.halt, None, "at {s}");
            assert!(out.poll_activity);
            assert_eq!(r.counts().graced, 2 * (n as u64 + 1));
        }
        let out = r.check(&e, &gone, at(300));
        assert_eq!(
            out.halt.as_deref(),
            Some("reconcile: SPY270115P00500000: engine -1, venue 0; SPY: engine 100, venue 0")
        );
        assert!(out.poll_activity, "still asked");
        assert_eq!((r.counts().mismatches, r.counts().graced), (2, 6));
    }

    /// Shares of an underlying no option is held on halt on the second run,
    /// as ever, and ask for no activity.
    #[test]
    fn other_mismatches_halt_on_the_second_run_as_before() {
        let e = engine(&[(put(), dec!(-1)), (eq("QQQ"), dec!(10))]);
        let snap = venue(&[(put(), dec!(-1))]);
        let mut r = Reconciler::with_grace(Duration::from_secs(300));
        let out = r.check(&e, &snap, at(0));
        assert_eq!((out.halt, out.poll_activity), (None, false));
        let out = r.check(&e, &snap, at(1));
        assert_eq!(
            out.halt.as_deref(),
            Some("reconcile: QQQ: engine 10, venue 0")
        );
        assert!(!out.poll_activity);
        assert_eq!(r.counts().graced, 0);
    }

    /// A mismatch that clears within its window is forgotten: the next one
    /// gets a window of its own.
    #[test]
    fn a_mismatch_that_clears_in_grace_gives_the_next_one_a_new_window() {
        let e = engine(&[(put(), dec!(-1))]);
        let (gone, back) = (venue(&[]), venue(&[(put(), dec!(-1))]));
        let mut r = Reconciler::with_grace(Duration::from_secs(300));
        assert_eq!(r.check(&e, &gone, at(0)).halt, None);
        let out = r.check(&e, &back, at(100));
        assert_eq!((out.halt, out.poll_activity), (None, false));
        assert_eq!(r.check(&e, &gone, at(200)).halt, None);
        assert_eq!(r.check(&e, &gone, at(499)).halt, None, "from 200, not 0");
        assert!(r.check(&e, &gone, at(500)).halt.is_some());
    }

    /// No grace (the default): an option mismatch halts on the second run,
    /// like any other; the venue is still asked.
    #[test]
    fn without_grace_an_option_mismatch_halts_on_the_second_run() {
        let e = engine(&[(put(), dec!(-1))]);
        let gone = venue(&[]);
        let mut r = Reconciler::default();
        let out = r.check(&e, &gone, at(0));
        assert_eq!((out.halt, out.poll_activity), (None, true));
        assert!(r.check(&e, &gone, at(0)).halt.is_some());
    }
}
