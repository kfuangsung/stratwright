//! Shadow mode: how far the simulator is from the venue.
//!
//! A live journal holds every market input the engine saw and every order
//! command it sent, with their times. [`shadow`] sends exactly those
//! commands, at those times, to a [`SimBroker`] fed the same market data.
//! Every live order then has a simulated twin with the same client id, so
//! the difference is the fill model's error alone: strategy decisions are
//! held fixed (that they replay identically is `stratwright replay`'s job).
//!
//! The report answers: did the simulator fill what the venue filled, at
//! what price, and how soon; and what slippage the live fills show
//! against the mid when the order was sent (a calibration input for
//! [`stratwright_sim::models::MidPlusSlippage`]).

use std::collections::BTreeMap;
use std::fmt::Write as _;

use rust_decimal::Decimal;
use stratwright_core::{
    ClientOrderId, Command, Event, EventKind, Instruments, OrderEvent, OrderKind, OrderUpdate,
    Side, SymbolId, Timestamp, VenueCapabilities,
};
use stratwright_live::{Input, Record};
use stratwright_sim::SimBroker;
use stratwright_sim::models::{FillModel, LatencyModel};

/// A quote older than this when an order is sent is stale.
pub const STALE: std::time::Duration = std::time::Duration::from_secs(60);

/// How one side (live or simulated) handled an order.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Outcome {
    pub filled: Decimal,
    /// Average fill price, when anything filled.
    pub avg_px: Option<Decimal>,
    pub first_fill: Option<Timestamp>,
    /// The terminal state, if one was reached: `Filled`, `Canceled`,
    /// `Rejected`, `Expired` or `Replaced`.
    pub end: Option<&'static str>,
}

/// One order, as the venue and the simulator handled it.
#[derive(Debug, Clone, PartialEq)]
pub struct Pair {
    pub cid: ClientOrderId,
    pub sym: SymbolId,
    pub side: Side,
    pub qty: Decimal,
    pub limit: Option<Decimal>,
    pub sent: Timestamp,
    /// The quote mid when the order was sent.
    pub mid_at_send: Option<f64>,
    /// How old that quote was. Over [`STALE`] the pair says nothing about
    /// the fill model (the simulator filled against a dead feed) and is
    /// left out of the statistics.
    pub quote_age: Option<std::time::Duration>,
    /// Market, or a limit at or through the far touch when sent.
    pub marketable: bool,
    pub live: Outcome,
    pub sim: Outcome,
}

impl Pair {
    fn sign(&self) -> f64 {
        if self.side == Side::Buy { 1.0 } else { -1.0 }
    }

    /// Live price against simulated, in bps; positive when live was worse
    /// for us. `None` unless both filled.
    pub fn gap_bps(&self) -> Option<f64> {
        let (l, s) = (f(self.live.avg_px?), f(self.sim.avg_px?));
        Some(self.sign() * (l - s) / s * 1e4)
    }

    /// Live fill price against the mid when sent, in bps (positive: paid).
    pub fn live_slippage_bps(&self) -> Option<f64> {
        let mid = self.mid_at_send?;
        Some(self.sign() * (f(self.live.avg_px?) - mid) / mid * 1e4)
    }

    pub fn sim_slippage_bps(&self) -> Option<f64> {
        let mid = self.mid_at_send?;
        Some(self.sign() * (f(self.sim.avg_px?) - mid) / mid * 1e4)
    }
}

fn f(d: Decimal) -> f64 {
    use rust_decimal::prelude::ToPrimitive;
    d.to_f64().unwrap_or(f64::NAN)
}

/// Every order in the journal, in the order it was sent.
#[derive(Debug, Clone, Default)]
pub struct Shadow {
    pub pairs: Vec<Pair>,
    pub from: Option<Timestamp>,
    pub to: Option<Timestamp>,
    /// The fill model the simulator used, for the report.
    pub model: String,
}

#[derive(Debug, Default)]
struct Acc {
    filled: Decimal,
    notional: Decimal,
    first: Option<Timestamp>,
    end: Option<&'static str>,
}

fn end_of(u: &OrderUpdate) -> Option<&'static str> {
    Some(match u {
        OrderUpdate::Canceled => "Canceled",
        OrderUpdate::Rejected(_) => "Rejected",
        OrderUpdate::Expired => "Expired",
        OrderUpdate::Replaced { .. } => "Replaced",
        _ => return None,
    })
}

/// Replays `records`' order commands through a SimBroker over the same
/// market data. `instruments` must be the engine's (symbol ids agree).
pub fn shadow(
    records: &[Record],
    instruments: Instruments,
    caps: VenueCapabilities,
    fill: Box<dyn FillModel>,
    latency: Box<dyn LatencyModel>,
) -> Shadow {
    let model = format!("{fill:?}, latency {latency:?}");
    let mut broker = SimBroker::new(caps, instruments, fill).with_latency(latency);
    let mut ts = Timestamp::EPOCH;
    let mut out = Shadow {
        model,
        ..Shadow::default()
    };
    let mut quotes: BTreeMap<SymbolId, (f64, f64, Timestamp)> = BTreeMap::new();
    let mut order: Vec<ClientOrderId> = Vec::new();
    let mut pairs: BTreeMap<ClientOrderId, Pair> = BTreeMap::new();
    let mut live: BTreeMap<ClientOrderId, Acc> = BTreeMap::new();
    let mut sim_end: BTreeMap<ClientOrderId, &'static str> = BTreeMap::new();

    let drain = |broker: &mut SimBroker, sim_end: &mut BTreeMap<ClientOrderId, &'static str>| {
        while let Some(ev) = broker.pop_report() {
            if let EventKind::Order(OrderEvent { cid, update }) = ev.kind
                && let Some(e) = end_of(&update)
            {
                sim_end.entry(cid).or_insert(e);
            }
        }
    };

    for r in records {
        match r {
            Record::Start { ts: t, .. } | Record::Stop { ts: t } => ts = *t,
            Record::Checkpoint { .. } | Record::Link { .. } => {}
            Record::In { ts: t, input } => {
                ts = *t;
                broker.arrive_until(ts);
                drain(&mut broker, &mut sim_end);
                match input {
                    Input::Order(OrderEvent { cid, update }) => {
                        let s = live.entry(*cid).or_default();
                        match update {
                            OrderUpdate::Fill {
                                cum_qty, avg_px, ..
                            } => {
                                s.filled = cum_qty.0;
                                s.notional = cum_qty.0 * avg_px.0;
                                // Whether this completes the order is decided
                                // against its quantity at the end.
                                s.first.get_or_insert(ts);
                            }
                            u => {
                                if let Some(e) = end_of(u) {
                                    s.end.get_or_insert(e);
                                }
                            }
                        }
                    }
                    Input::Quote(_)
                    | Input::Trade(_)
                    | Input::Bar(_)
                    | Input::Session(_)
                    | Input::Corporate(_) => {
                        if let Input::Quote(q) = input
                            && q.bid > 0.0
                            && q.ask > 0.0
                        {
                            quotes.insert(q.sym, (q.bid, q.ask, ts));
                        }
                        let kind = input.event_kind().expect("a market input");
                        broker.on_market(&Event::new(ts, kind));
                        drain(&mut broker, &mut sim_end);
                    }
                    _ => {}
                }
            }
            Record::Out { cmds } => {
                for c in cmds {
                    let new = match c {
                        Command::Submit { cid, intent, .. } => {
                            Some((*cid, intent.sym, intent.side, intent.qty.0, intent.kind))
                        }
                        Command::Replace {
                            cid,
                            new_cid,
                            qty,
                            kind,
                            ..
                        } => pairs
                            .get(cid)
                            .map(|p| (*new_cid, p.sym, p.side, qty.0, *kind)),
                        _ => None,
                    };
                    if let Some((cid, sym, side, qty, kind)) = new {
                        let q = quotes.get(&sym).copied();
                        let limit = kind.limit().map(|p| p.0);
                        let marketable = match (kind, q) {
                            (OrderKind::Market, _) => true,
                            (_, Some((bid, ask, _))) => limit.is_some_and(|l| {
                                if side == Side::Buy {
                                    f(l) >= ask
                                } else {
                                    f(l) <= bid
                                }
                            }),
                            _ => false,
                        };
                        order.push(cid);
                        pairs.insert(
                            cid,
                            Pair {
                                cid,
                                sym,
                                side,
                                qty,
                                limit,
                                sent: ts,
                                mid_at_send: q.map(|(b, a, _)| (b + a) / 2.0),
                                quote_age: q.and_then(|(_, _, at)| ts.since(at)),
                                marketable,
                                live: Outcome::default(),
                                sim: Outcome::default(),
                            },
                        );
                    }
                    broker.send(ts, c);
                }
            }
        }
        out.from.get_or_insert(ts);
    }
    out.to = Some(ts);
    // Commands still in flight at the end reach the venue (and may fill
    // against the last quotes) before the books close.
    if let Some(t) = broker.next_arrival() {
        broker.arrive_until(t.max(ts));
        drain(&mut broker, &mut sim_end);
    }

    let mut sim: BTreeMap<ClientOrderId, Acc> = BTreeMap::new();
    for fr in broker.fills() {
        let s = sim.entry(fr.cid).or_default();
        s.filled += fr.qty.0;
        s.notional += fr.qty.0 * fr.px.0;
        s.first.get_or_insert(fr.ts);
    }
    for cid in order {
        let Some(mut p) = pairs.remove(&cid) else {
            continue;
        };
        let outcome = |s: Option<&Acc>, end: Option<&'static str>, qty: Decimal| {
            let Some(s) = s else {
                return Outcome {
                    end,
                    ..Outcome::default()
                };
            };
            Outcome {
                filled: s.filled,
                avg_px: (!s.filled.is_zero()).then(|| (s.notional / s.filled).normalize()),
                first_fill: s.first,
                end: if s.filled == qty {
                    Some("Filled")
                } else {
                    end.or(s.end)
                },
            }
        };
        p.live = outcome(live.get(&cid), live.get(&cid).and_then(|s| s.end), p.qty);
        p.sim = outcome(sim.get(&cid), sim_end.get(&cid).copied(), p.qty);
        out.pairs.push(p);
    }
    out
}

fn median(mut v: Vec<f64>) -> Option<f64> {
    v.retain(|x| x.is_finite());
    if v.is_empty() {
        return None;
    }
    v.sort_by(f64::total_cmp);
    let n = v.len();
    Some(if n % 2 == 1 {
        v[n / 2]
    } else {
        (v[n / 2 - 1] + v[n / 2]) / 2.0
    })
}

fn mean(v: &[f64]) -> Option<f64> {
    (!v.is_empty()).then(|| v.iter().sum::<f64>() / v.len() as f64)
}

/// Headline numbers.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Summary {
    pub orders: usize,
    pub live_filled: usize,
    pub sim_filled: usize,
    pub both_filled: usize,
    /// Filled live, not in the simulator: the model is too strict.
    pub live_only: usize,
    /// Filled in the simulator, not live: the model is too generous.
    pub sim_only: usize,
    /// Orders sent on a stale quote: counted above, left out below.
    pub stale: usize,
    pub gap_bps_median: Option<f64>,
    pub gap_bps_mean: Option<f64>,
    pub gap_bps_worst: Option<f64>,
    /// Live slippage against the mid when sent, marketable orders only.
    pub live_slippage_bps_median: Option<f64>,
    pub sim_slippage_bps_median: Option<f64>,
    /// Seconds from send to first fill.
    pub live_delay_s_median: Option<f64>,
    pub sim_delay_s_median: Option<f64>,
}

impl Shadow {
    pub fn summary(&self) -> Summary {
        let full = |o: &Outcome| o.end == Some("Filled");
        let fresh = |p: &&Pair| p.quote_age.is_some_and(|a| a <= STALE);
        let both: Vec<&Pair> = self
            .pairs
            .iter()
            .filter(|p| full(&p.live) && full(&p.sim))
            .filter(fresh)
            .collect();
        let gaps: Vec<f64> = both.iter().filter_map(|p| p.gap_bps()).collect();
        let mk: Vec<&&Pair> = both.iter().filter(|p| p.marketable).collect();
        let delay = |o: &Outcome, p: &Pair| {
            o.first_fill
                .and_then(|t| t.since(p.sent))
                .map(|d| d.as_secs_f64())
        };
        Summary {
            orders: self.pairs.len(),
            live_filled: self.pairs.iter().filter(|p| full(&p.live)).count(),
            sim_filled: self.pairs.iter().filter(|p| full(&p.sim)).count(),
            both_filled: self
                .pairs
                .iter()
                .filter(|p| full(&p.live) && full(&p.sim))
                .count(),
            live_only: self
                .pairs
                .iter()
                .filter(|p| full(&p.live) && !full(&p.sim))
                .count(),
            sim_only: self
                .pairs
                .iter()
                .filter(|p| !full(&p.live) && full(&p.sim))
                .count(),
            stale: self.pairs.iter().filter(|p| !fresh(p)).count(),
            gap_bps_median: median(gaps.clone()),
            gap_bps_mean: mean(&gaps),
            gap_bps_worst: gaps.iter().copied().max_by(f64::total_cmp),
            live_slippage_bps_median: median(
                mk.iter().filter_map(|p| p.live_slippage_bps()).collect(),
            ),
            sim_slippage_bps_median: median(
                mk.iter().filter_map(|p| p.sim_slippage_bps()).collect(),
            ),
            live_delay_s_median: median(both.iter().filter_map(|p| delay(&p.live, p)).collect()),
            sim_delay_s_median: median(both.iter().filter_map(|p| delay(&p.sim, p)).collect()),
        }
    }

    /// The report as Markdown: headline numbers, then one row per order.
    pub fn markdown(&self, title: &str, names: impl Fn(SymbolId) -> String) -> String {
        let s = self.summary();
        let n = |x: Option<f64>| x.map_or_else(|| "–".into(), |v| format!("{v:.1}"));
        let mut m = String::new();
        let _ = writeln!(m, "# {title}\n");
        if let (Some(a), Some(b)) = (self.from, self.to) {
            let _ = writeln!(m, "Journal {a} to {b}. Simulator: {}.\n", self.model);
        }
        let _ = writeln!(
            m,
            "| | count |\n|---|---|\n| orders | {} |\n| filled live | {} |\n| filled in sim | {} |\n| both | {} |\n| live only (model too strict) | {} |\n| sim only (model too generous) | {} |\n| sent on a stale quote (over {}s; left out below) | {} |\n",
            s.orders,
            s.live_filled,
            s.sim_filled,
            s.both_filled,
            s.live_only,
            s.sim_only,
            STALE.as_secs(),
            s.stale
        );
        let _ = writeln!(
            m,
            "| bps, positive = live worse | median | mean | worst |\n|---|---|---|---|\n| live vs sim price | {} | {} | {} |\n",
            n(s.gap_bps_median),
            n(s.gap_bps_mean),
            n(s.gap_bps_worst)
        );
        let _ = writeln!(
            m,
            "| marketable orders, median | live | sim |\n|---|---|---|\n| slippage vs mid at send, bps | {} | {} |\n| seconds to first fill (all orders filled in both) | {} | {} |\n",
            n(s.live_slippage_bps_median),
            n(s.sim_slippage_bps_median),
            n(s.live_delay_s_median),
            n(s.sim_delay_s_median)
        );
        let _ = writeln!(
            m,
            "| sent | order | symbol | side | qty | limit | mid | live | live px | sim | sim px | gap bps |\n|---|---|---|---|---|---|---|---|---|---|---|---|"
        );
        for p in &self.pairs {
            let px = |o: &Outcome| o.avg_px.map_or_else(|| "–".into(), |d| d.to_string());
            let cid = p.cid.to_string();
            let _ = writeln!(
                m,
                "| {} | {} | {} | {:?}{} | {} | {} | {} | {} | {} | {} | {} | {} |",
                p.sent,
                &cid[..8],
                names(p.sym),
                p.side,
                if p.marketable { " (mkt)" } else { "" },
                p.qty.normalize(),
                p.limit
                    .map_or_else(|| "mkt".into(), |l| l.normalize().to_string()),
                match (p.mid_at_send, p.quote_age) {
                    (Some(v), Some(a)) if a > STALE => format!("{v:.2} (stale {}s)", a.as_secs()),
                    (Some(v), _) => format!("{v:.2}"),
                    _ => "–".into(),
                },
                p.live.end.unwrap_or("open"),
                px(&p.live),
                p.sim.end.unwrap_or("open"),
                px(&p.sim),
                n(p.gap_bps()),
            );
        }
        m
    }
}
