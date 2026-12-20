//! The risk gate, inside `Engine::step`: every intent passes it before a
//! command leaves the engine. A refused intent never reaches the venue; the
//! strategy gets an `Order` event with `Rejected(Risk(..))` instead.

use std::{fmt, time::Duration};

use rust_decimal::Decimal;
use stratwright_core::{
    ClientOrderId, Instruments, Ledger, Money, OrderIntent, OrderKind, PositionIntent, Price, Qty,
    Side, StrategyId, Timestamp, VenueCapabilities, Violation, capabilities, notional,
};

use crate::cache::{MarketCache, to_price};
use crate::engine::{Book, HaltKind};

/// Limits the gate enforces. `None` means "no limit". Defaults live here and
/// only here.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct RiskLimits {
    /// Largest single order, as `qty × reference price × multiplier`.
    pub max_order_notional: Option<Money>,
    /// Largest absolute position per symbol, counting open orders on the
    /// same side as if they filled.
    pub max_position_notional: Option<Money>,
    pub max_open_orders_per_strategy: Option<usize>,
    pub max_open_orders_total: Option<usize>,
    /// How far through the market an order's price may reach, as a
    /// fraction (0.10 = 10%). A limit order is measured from the far touch:
    /// a buy is refused only above the ask × (1 + band), a sell only below
    /// the bid × (1 − band), so a limit at or inside the touch is never
    /// refused. With no two-sided quote the mark stands in for the touch.
    /// Stop and stop-limit prices may sit at most the band away from the
    /// mark, either way. Skipped when there is no price to measure from,
    /// counting only what is no older than `band_max_age`.
    pub price_band: Option<Decimal>,
    /// How old a quote, trade or bar may be for the price band to measure
    /// from it: by when it arrived, or for a quote in a data reply, when the
    /// venue took it. An older one is no price to measure from (a quote
    /// asked for once is never brought up to date, and would refuse a good
    /// price as readily as it would pass a bad one). `None`: any age. A
    /// quote restored from state saved before the cache kept its time is as
    /// old as can be.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub band_max_age: Option<Duration>,
    /// Buys must be covered by cash left after open buy orders and
    /// `min_cash_buffer`.
    pub require_cash_for_buys: bool,
    pub min_cash_buffer: Money,
}

impl RiskLimits {
    /// `self` with a config change's `key=value` lines applied. Keys are
    /// the field names; numbers are plain decimals; `none` lifts an
    /// optional limit. Any bad line refuses the whole change.
    pub fn with_changes(&self, c: &stratwright_core::ConfigChange) -> Result<Self, String> {
        fn dec(k: &str, v: &str) -> Result<Decimal, String> {
            v.parse::<Decimal>()
                .map_err(|_| format!("{k}: not a number: {v}"))
        }
        fn opt<T>(v: &str, f: impl FnOnce() -> Result<T, String>) -> Result<Option<T>, String> {
            if v.eq_ignore_ascii_case("none") {
                Ok(None)
            } else {
                f().map(Some)
            }
        }
        let count = |k: &str, v: &str| {
            v.parse::<usize>()
                .map_err(|_| format!("{k}: not a count: {v}"))
        };
        // Seconds, to the nanosecond.
        let secs = |k: &str, v: &str| {
            dec(k, v)?
                .checked_mul(Decimal::from(1_000_000_000u64))
                .filter(|ns| ns.fract().is_zero())
                .and_then(|ns| u64::try_from(ns).ok())
                .map(Duration::from_nanos)
                .ok_or_else(|| format!("{k}: not a number of seconds: {v}"))
        };
        let mut l = self.clone();
        for (k, v) in c.pairs()? {
            match k {
                "max_order_notional" => l.max_order_notional = opt(v, || dec(k, v).map(Money))?,
                "max_position_notional" => {
                    l.max_position_notional = opt(v, || dec(k, v).map(Money))?
                }
                "max_open_orders_per_strategy" => {
                    l.max_open_orders_per_strategy = opt(v, || count(k, v))?
                }
                "max_open_orders_total" => l.max_open_orders_total = opt(v, || count(k, v))?,
                "price_band" => l.price_band = opt(v, || dec(k, v))?,
                "band_max_age" => l.band_max_age = opt(v, || secs(k, v))?,
                "require_cash_for_buys" => {
                    l.require_cash_for_buys =
                        v.parse().map_err(|_| format!("{k}: not true/false: {v}"))?;
                }
                "min_cash_buffer" => l.min_cash_buffer = Money(dec(k, v)?),
                other => return Err(format!("unknown risk limit {other}")),
            }
        }
        Ok(l)
    }
}

impl Default for RiskLimits {
    fn default() -> Self {
        Self {
            max_order_notional: None,
            max_position_notional: None,
            max_open_orders_per_strategy: Some(20),
            max_open_orders_total: Some(100),
            price_band: Some(Decimal::new(10, 2)),
            band_max_age: Some(Duration::from_secs(60)),
            require_cash_for_buys: true,
            min_cash_buffer: Money::ZERO,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum RiskReject {
    /// The kill switch is on.
    Halted(String),
    UnknownInstrument,
    Capability(Violation),
    /// A market order with no quote, trade or bar to price it against.
    NoReferencePrice,
    OrderNotional {
        notional: Money,
        max: Money,
    },
    PositionNotional {
        notional: Money,
        max: Money,
    },
    TooManyOpenOrders {
        open: usize,
        max: usize,
    },
    /// `price` reaches more than the band beyond `reference`: the far
    /// touch (else the mark) for a limit order, the mark for a stop.
    PriceBand {
        price: Price,
        reference: Price,
    },
    InsufficientCash {
        need: Money,
        available: Money,
    },
    /// Shorting is not allowed for this asset class at this venue.
    ShortingNotAllowed,
    /// An open order on the same symbol has the opposite side (venues refuse
    /// these as potential wash trades).
    OpposingOrder(ClientOrderId),
    /// The position intent names the other side.
    IntentSide {
        intent: PositionIntent,
        side: Side,
    },
    /// A close larger than the account's position, counting the open
    /// orders on its side as filled.
    CloseExceedsPosition {
        /// Held on the side this order closes (zero or more).
        held: Qty,
        closing: Qty,
    },
}

impl fmt::Display for RiskReject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Halted(why) => write!(f, "trading halted: {why}"),
            Self::UnknownInstrument => f.write_str("unknown instrument"),
            Self::Capability(v) => write!(f, "{v}"),
            Self::NoReferencePrice => f.write_str("no reference price for a market order"),
            Self::OrderNotional { notional, max } => {
                write!(f, "order notional {notional} exceeds {max}")
            }
            Self::PositionNotional { notional, max } => {
                write!(f, "position notional {notional} would exceed {max}")
            }
            Self::TooManyOpenOrders { open, max } => write!(f, "{open} open orders, limit {max}"),
            Self::PriceBand { price, reference } => {
                write!(f, "price {price} is outside the band from {reference}")
            }
            Self::InsufficientCash { need, available } => {
                write!(f, "needs {need} cash, {available} available")
            }
            Self::ShortingNotAllowed => f.write_str("shorting not allowed"),
            Self::OpposingOrder(cid) => write!(f, "opposing open order {cid}"),
            Self::IntentSide { intent, side } => {
                write!(f, "position intent {intent:?} disagrees with side {side:?}")
            }
            Self::CloseExceedsPosition { held, closing } => write!(
                f,
                "close of {closing} exceeds the account's position of {held} to close"
            ),
        }
    }
}

/// Everything the gate reads. Borrowed from the engine for one check.
pub(crate) struct RiskInput<'a> {
    pub limits: &'a RiskLimits,
    pub caps: &'a VenueCapabilities,
    pub halted: Option<(HaltKind, &'a str)>,
    pub instruments: &'a Instruments,
    pub ledger: &'a Ledger,
    pub book: &'a Book,
    pub cache: &'a MarketCache,
    /// Engine time.
    pub now: Timestamp,
    pub strategy: StrategyId,
    /// The order being replaced: its quantity no longer counts.
    pub replacing: Option<ClientOrderId>,
}

/// The price the gate values an intent at: its limit, else its stop, else
/// the touch on its side.
fn reference_price(o: &OrderIntent, cache: &MarketCache) -> Option<Price> {
    o.kind
        .limit()
        .or(o.kind.stop())
        .or_else(|| cache.touch(o.sym, o.side == Side::Buy).and_then(to_price))
}

/// The price band (see [`RiskLimits::price_band`]), measured from what is
/// as of `since` or later.
fn price_band(
    o: &OrderIntent,
    band: Decimal,
    cache: &MarketCache,
    since: Timestamp,
) -> Result<(), RiskReject> {
    match o.kind {
        OrderKind::Market => Ok(()),
        OrderKind::Limit { limit } => {
            let buy = o.side == Side::Buy;
            let Some(touch) = cache.touch_since(o.sym, buy, since).and_then(to_price) else {
                return Ok(());
            };
            let through = if buy {
                limit.0 > touch.0 * (Decimal::ONE + band)
            } else {
                limit.0 < touch.0 * (Decimal::ONE - band)
            };
            if through {
                return Err(RiskReject::PriceBand {
                    price: limit,
                    reference: touch,
                });
            }
            Ok(())
        }
        OrderKind::Stop { .. } | OrderKind::StopLimit { .. } => {
            let Some(mark) = cache.mark_since(o.sym, since).and_then(to_price) else {
                return Ok(());
            };
            for p in [o.kind.limit(), o.kind.stop()].into_iter().flatten() {
                if (p.0 - mark.0).abs() > mark.0 * band {
                    return Err(RiskReject::PriceBand {
                        price: p,
                        reference: mark,
                    });
                }
            }
            Ok(())
        }
    }
}

/// A close may only reduce the account's position: with every open order
/// on its side filled, it may not cross zero.
///
/// The account's position is the most it could be by any of three views:
/// this engine's own fills; the venue's latest `Account` reply; that reply
/// moved by this engine's fills since. So a position the engine never
/// traded (an earlier program's, an assignment) can be closed once the
/// strategy has asked for the account, and a fill racing the reply never
/// makes a close look too big. A stale view can let through a close the
/// account no longer covers; the venue still has the final say (Alpaca
/// refuses an option close of more than is held). The strategy's own
/// position is not checked: closing what another strategy or program opened
/// is allowed, and shows up in `Engine::conflicts`.
///
/// The order being replaced does not count, so a close stepped by replaces
/// counts once, at its new size. An order whose replace the venue has not
/// confirmed yet and its replacement count once, as the larger.
fn check_close(input: &RiskInput<'_>, o: &OrderIntent) -> Result<(), RiskReject> {
    let RiskInput {
        instruments,
        ledger,
        book,
        replacing,
        ..
    } = *input;
    let side: Vec<_> = book
        .open_orders()
        .filter(|x| Some(x.cid) != replacing && x.intent.sym == o.sym && x.intent.side == o.side)
        .collect();
    let mut pending = Decimal::ZERO;
    for x in &side {
        if side.iter().any(|y| y.replaces == Some(x.cid)) {
            continue; // counted with its replacement
        }
        let replaced = x
            .replaces
            .and_then(|c| side.iter().find(|y| y.cid == c))
            .map_or(Decimal::ZERO, |y| y.remaining().0);
        pending += x.remaining().0.max(replaced);
    }
    // What is held on the side this order closes: long for a sell.
    let held = |q: Decimal| (-o.side.sign() * q).max(Decimal::ZERO);
    let mut most = held(ledger.qty(o.sym).0);
    if let (Some(inst), Some(v)) = (instruments.get(o.sym), &book.venue_positions) {
        let reported = v.reported.get(&inst.id).copied().unwrap_or_default();
        let since = v.fills_since.get(&inst.id).copied().unwrap_or_default();
        most = most.max(held(reported)).max(held(reported + since));
    }
    let held = most;
    let closing = pending + o.qty.0;
    if closing > held {
        return Err(RiskReject::CloseExceedsPosition {
            held: Qty(held),
            closing: Qty(closing),
        });
    }
    Ok(())
}

/// An open order on the same symbol and the other side, the one being
/// replaced excepted.
fn opposing(input: &RiskInput<'_>, o: &OrderIntent) -> Option<ClientOrderId> {
    input
        .book
        .open_orders()
        .find(|x| {
            Some(x.cid) != input.replacing && x.intent.sym == o.sym && x.intent.side != o.side
        })
        .map(|x| x.cid)
}

pub(crate) fn check(input: &RiskInput<'_>, o: &OrderIntent) -> Result<(), RiskReject> {
    let RiskInput {
        limits,
        caps,
        halted,
        instruments,
        ledger,
        book,
        cache,
        now,
        strategy,
        replacing,
    } = *input;
    if let Some((HaltKind::Operator, why)) = halted {
        return Err(RiskReject::Halted(why.to_string()));
    }
    let inst = instruments
        .get(o.sym)
        .ok_or(RiskReject::UnknownInstrument)?;
    capabilities::check(caps, inst, o).map_err(RiskReject::Capability)?;
    if let Some(intent) = o.position_intent {
        if intent.side() != o.side {
            return Err(RiskReject::IntentSide {
                intent,
                side: o.side,
            });
        }
        if intent.is_close() {
            // A close that only reduces goes out through automatic halts
            // and past the caps, band, counts and cash check: it can only
            // take risk off. The venue still refuses a wash trade.
            check_close(input, o)?;
            return match opposing(input, o) {
                Some(cid) => Err(RiskReject::OpposingOrder(cid)),
                None => Ok(()),
            };
        }
    }
    if let Some((_, why)) = halted {
        return Err(RiskReject::Halted(why.to_string()));
    }

    let px = reference_price(o, cache).ok_or(RiskReject::NoReferencePrice)?;
    let mult = inst.multiplier;
    let order_notional = notional(o.qty, px, mult);
    if let Some(max) = limits.max_order_notional
        && order_notional > max
    {
        return Err(RiskReject::OrderNotional {
            notional: order_notional,
            max,
        });
    }

    if let Some(band) = limits.price_band {
        let since = limits
            .band_max_age
            .map_or(Timestamp::MIN, |age| now.saturating_sub(age));
        price_band(o, band, cache, since)?;
    }

    // Open orders, excluding the one being replaced.
    let open = || book.open_orders().filter(|x| Some(x.cid) != replacing);

    if let Some(cid) = opposing(input, o) {
        return Err(RiskReject::OpposingOrder(cid));
    }

    if let Some(max) = limits.max_open_orders_per_strategy {
        let n = open().filter(|x| x.strategy == strategy).count();
        if n >= max {
            return Err(RiskReject::TooManyOpenOrders { open: n, max });
        }
    }
    if let Some(max) = limits.max_open_orders_total {
        let n = open().count();
        if n >= max {
            return Err(RiskReject::TooManyOpenOrders { open: n, max });
        }
    }

    // Where the position would be if every open order on this side filled.
    let same_side: Decimal = open()
        .filter(|x| x.intent.sym == o.sym && x.intent.side == o.side)
        .map(|x| x.remaining().0)
        .sum();
    let projected = ledger.qty(o.sym).0 + o.side.sign() * (same_side + o.qty.0);

    if projected < Decimal::ZERO {
        let shorting = caps
            .asset(inst.id.asset_class())
            .is_some_and(|a| a.shorting);
        if !shorting {
            return Err(RiskReject::ShortingNotAllowed);
        }
    }

    if let Some(max) = limits.max_position_notional {
        let n = notional(Qty(projected.abs()), px, mult);
        if n > max {
            return Err(RiskReject::PositionNotional { notional: n, max });
        }
    }

    if limits.require_cash_for_buys && o.side == Side::Buy {
        let committed: Money = open()
            .filter(|x| x.intent.side == Side::Buy)
            .filter_map(|x| {
                let p = reference_price(&x.intent, cache)?;
                let m = instruments.get(x.intent.sym)?.multiplier;
                Some(notional(x.remaining(), p, m))
            })
            .fold(Money::ZERO, |a, b| a + b);
        let available = ledger.cash() - committed - limits.min_cash_buffer;
        if order_notional > available {
            return Err(RiskReject::InsufficientCash {
                need: order_notional,
                available,
            });
        }
    }
    Ok(())
}
