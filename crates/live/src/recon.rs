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
//!   direction), twice in a row: the engine halts.

use std::collections::{BTreeMap, BTreeSet};

use rust_decimal::Decimal;
use stratwright_core::{ClientOrderId, SymbolId};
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
}

#[derive(Debug, Default)]
pub struct Outcome {
    pub resync: Vec<ClientOrderId>,
    pub halt: Option<String>,
}

#[derive(Debug, Default)]
pub struct Reconciler {
    missing: BTreeMap<ClientOrderId, u32>,
    positions: BTreeMap<SymbolId, u32>,
    counts: Counts,
}

impl Reconciler {
    pub fn counts(&self) -> Counts {
        self.counts
    }

    pub fn check(&mut self, engine: &Engine, snap: &Snapshot) -> Outcome {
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

        let mut strikes = BTreeMap::new();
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
            if n >= 2 {
                self.counts.mismatches += 1;
                bad.push(format!("{}: engine {ours}, venue {theirs}", inst.id));
            }
        }
        self.positions = strikes;
        if !bad.is_empty() {
            out.halt = Some(format!("reconcile: {}", bad.join("; ")));
        }
        out
    }
}
