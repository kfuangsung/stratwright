//! A modelled option chain for backtests where no historical option quotes
//! exist: contracts listed on a strike grid around spot, weekly Friday
//! expiries, Black-Scholes prices from a skewed volatility, and a
//! half-spread around them. Bids never go below zero, so every quote is one
//! a venue could show.
//!
//! It answers `DataRequest::OptionChain` for its underlying (each contract
//! with the model's volatility as its IV, the Black-Scholes Greeks there,
//! the time of asking as its quote time, and no open interest), and quotes the
//! contracts strategies subscribe to whenever the underlying trades, so
//! SimBroker can fill them. Spot is the underlying's latest bar close,
//! trade or quote mid, as of the event being delivered.

use std::collections::BTreeSet;

use jiff::{ToSpan, civil::Date};
use stratwright_core::{
    ChainGreeks, ChainQuote, ChainRequest, DataPayload, DataRequest, Event, EventKind,
    InstrumentId, Instruments, Price, Quote, SymbolId, Timestamp,
};
use stratwright_options::{bsm, chain::time_to_expiry, listing};

use crate::DataProvider;

/// Model parameters.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ChainModel {
    /// At-the-money volatility.
    pub atm_vol: f64,
    /// Volatility change per unit of log-moneyness `ln(K / S)`: negative
    /// for the usual equity put skew. The result is floored at 1 %.
    pub skew: f64,
    /// Continuously compounded rate and dividend yield.
    pub rate: f64,
    pub div: f64,
    /// Half-spread: the larger of `half_spread_abs` and
    /// `half_spread_frac × price`.
    pub half_spread_abs: f64,
    pub half_spread_frac: f64,
    /// Listed strikes run from `(1 − width) × spot` to `(1 + width) ×
    /// spot`, on the standard step no wider than `step_frac × spot`.
    pub width: f64,
    pub step_frac: f64,
    /// Weekly Friday expiries listed ahead.
    pub weeks: usize,
}

impl Default for ChainModel {
    fn default() -> Self {
        Self {
            atm_vol: 0.20,
            skew: -0.10,
            rate: 0.04,
            div: 0.0,
            half_spread_abs: 0.01,
            half_spread_frac: 0.02,
            width: 0.30,
            step_frac: 0.01,
            weeks: 8,
        }
    }
}

impl ChainModel {
    pub fn vol(&self, spot: f64, strike: f64) -> f64 {
        (self.atm_vol + self.skew * (strike / spot).ln()).max(0.01)
    }

    /// `(bid, ask)` for one contract at `now`, or `None` once expired.
    pub fn quote(&self, id: &InstrumentId, spot: f64, now: Timestamp) -> Option<(f64, f64)> {
        let (right, k, t, vol) = self.inputs(id, spot, now)?;
        Some(self.touch(bsm::price(right, spot, k, t, self.rate, self.div, vol)))
    }

    /// [`ChainModel::quote`] with the volatility it was priced at and the
    /// Greeks there, from one Black-Scholes evaluation. The quote is the
    /// same, bit for bit.
    pub fn quote_greeks(
        &self,
        id: &InstrumentId,
        spot: f64,
        now: Timestamp,
    ) -> Option<((f64, f64), f64, bsm::Greeks)> {
        let (right, k, t, vol) = self.inputs(id, spot, now)?;
        let g = bsm::greeks(right, spot, k, t, self.rate, self.div, vol);
        Some((self.touch(g.price), vol, g))
    }

    /// `(right, strike, years to expiry, volatility)`, or `None` for a
    /// non-option, an expired contract or a bad spot.
    fn inputs(
        &self,
        id: &InstrumentId,
        spot: f64,
        now: Timestamp,
    ) -> Option<(stratwright_core::Right, f64, f64, f64)> {
        let InstrumentId::EquityOption {
            expiry,
            right,
            strike,
            ..
        } = id
        else {
            return None;
        };
        let k = rust_decimal::prelude::ToPrimitive::to_f64(&strike.0)?;
        let t = time_to_expiry(now, *expiry);
        if t <= 0.0 || !(spot.is_finite() && spot > 0.0) {
            return None;
        }
        Some((*right, k, t, self.vol(spot, k)))
    }

    fn touch(&self, px: f64) -> (f64, f64) {
        let half = self.half_spread_abs.max(self.half_spread_frac * px);
        ((px - half).max(0.0), px + half)
    }
}

/// The [`DataProvider`]: one underlying, one model.
#[derive(Debug)]
pub struct ModelChain {
    underlying: String,
    model: ChainModel,
    spot: Option<f64>,
    sym: Option<SymbolId>,
}

impl ModelChain {
    pub fn new(underlying: impl Into<String>, model: ChainModel) -> Self {
        Self {
            underlying: underlying.into(),
            model,
            spot: None,
            sym: None,
        }
    }

    fn date(now: Timestamp) -> Option<Date> {
        Some(
            jiff::tz::TimeZone::UTC
                .to_datetime(now.to_jiff().ok()?)
                .date(),
        )
    }

    /// The contracts listed at `now` (expiries from today on).
    fn listed(&self, spot: f64, now: Timestamp, req: &ChainRequest) -> Vec<ChainQuote> {
        let Some(today) = Self::date(now) else {
            return vec![];
        };
        // Friday is 4 days after Monday; a Friday lists itself until its close.
        let to_fri = (4 - today.weekday().to_monday_zero_offset() + 7) % 7;
        let first_fri = today.checked_add(i64::from(to_fri).days()).unwrap_or(today);
        let expiries = (0..self.model.weeks as i64)
            .filter_map(|w| first_fri.checked_add((7 * w).days()).ok())
            .filter(|d| time_to_expiry(now, *d) > 0.0);
        let step = listing::strike_step(spot, self.model.step_frac);
        let lo = listing::snap_up(spot * (1.0 - self.model.width), step);
        let n = ((spot * (1.0 + self.model.width) - lo) / step)
            .floor()
            .max(-1.0) as i64
            + 1;
        let mut out = vec![];
        for expiry in expiries {
            for right in [stratwright_core::Right::Put, stratwright_core::Right::Call] {
                for i in 0..n {
                    let Some(strike) = Price::from_f64(lo + step * i as f64) else {
                        continue;
                    };
                    let id = InstrumentId::EquityOption {
                        underlying: self.underlying.clone(),
                        expiry,
                        right,
                        strike,
                    };
                    if !req.matches(&id) {
                        continue;
                    }
                    if let Some(((bid, ask), vol, g)) = self.model.quote_greeks(&id, spot, now) {
                        out.push(ChainQuote {
                            ts: Some(now),
                            iv: Some(vol),
                            greeks: Some(ChainGreeks {
                                delta: g.delta,
                                gamma: g.gamma,
                                vega: g.vega,
                                theta: g.theta,
                                rho: g.rho,
                            }),
                            // No open interest is modelled.
                            open_interest: None,
                            ..ChainQuote::new(id, bid, ask, 10.0, 10.0)
                        });
                    }
                }
            }
        }
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }
}

impl DataProvider for ModelChain {
    fn answer(
        &mut self,
        now: Timestamp,
        req: &DataRequest,
        _instruments: &Instruments,
    ) -> Option<DataPayload> {
        let DataRequest::OptionChain(r) = req else {
            return None;
        };
        if r.underlying != self.underlying {
            return None;
        }
        Some(match self.spot {
            Some(spot) => DataPayload::OptionChain(self.listed(spot, now, r)),
            None => DataPayload::Error(format!("no price for {} yet", self.underlying)),
        })
    }

    fn quotes_before(
        &mut self,
        ev: &Event,
        subscribed: &BTreeSet<SymbolId>,
        instruments: &Instruments,
    ) -> Vec<Quote> {
        let sym = *self.sym.get_or_insert_with(|| {
            instruments
                .lookup(&InstrumentId::equity(self.underlying.clone()))
                .unwrap_or(SymbolId(u32::MAX))
        });
        let px = match &ev.kind {
            EventKind::Bar(b) if b.sym == sym => b.close,
            EventKind::Trade(t) if t.sym == sym => t.price,
            EventKind::Quote(q) if q.sym == sym && q.bid > 0.0 && q.ask >= q.bid => q.mid(),
            _ => return vec![],
        };
        if !(px.is_finite() && px > 0.0) {
            return vec![];
        }
        self.spot = Some(px);
        subscribed
            .iter()
            .filter_map(|s| {
                let inst = instruments.get(*s)?;
                match &inst.id {
                    InstrumentId::EquityOption { underlying, .. }
                        if *underlying == self.underlying =>
                    {
                        let (bid, ask) = self.model.quote(&inst.id, px, ev.ts)?;
                        Some(Quote {
                            sym: *s,
                            bid,
                            ask,
                            bid_size: 10.0,
                            ask_size: 10.0,
                        })
                    }
                    _ => None,
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use stratwright_core::Right;

    use super::*;

    fn contract(right: Right, strike: i64, expiry: Date) -> InstrumentId {
        InstrumentId::EquityOption {
            underlying: "SPY".into(),
            expiry,
            right,
            strike: Price(rust_decimal::Decimal::from(strike)),
        }
    }

    /// Monday 2026-01-05 15:00 UTC.
    fn monday() -> Timestamp {
        Timestamp::from_secs(1_767_625_200)
    }

    #[test]
    fn quote_greeks_quotes_exactly_what_quote_does() {
        let m = ChainModel::default();
        let friday = jiff::civil::date(2026, 1, 16);
        for right in [Right::Put, Right::Call] {
            for k in [450, 590, 600, 610, 780] {
                let id = contract(right, k, friday);
                let (q, vol, g) = m.quote_greeks(&id, 600.0, monday()).unwrap();
                let plain = m.quote(&id, 600.0, monday()).unwrap();
                assert_eq!(
                    (q.0.to_bits(), q.1.to_bits()),
                    (plain.0.to_bits(), plain.1.to_bits())
                );
                assert_eq!(vol, m.vol(600.0, k as f64));
                let t = time_to_expiry(monday(), friday);
                let want = bsm::greeks(right, 600.0, k as f64, t, m.rate, m.div, vol);
                assert_eq!(g, want);
            }
        }
        let expired = contract(Right::Put, 600, jiff::civil::date(2026, 1, 2));
        assert_eq!(m.quote_greeks(&expired, 600.0, monday()), None);
        assert_eq!(
            m.quote_greeks(&InstrumentId::equity("SPY"), 600.0, monday()),
            None
        );
        let id = contract(Right::Put, 600, friday);
        assert_eq!(m.quote_greeks(&id, f64::NAN, monday()), None);
    }

    /// Chain answers carry the model's IV and Greeks, the time of asking,
    /// and no open interest: nothing a backtest cannot know.
    #[test]
    fn chain_answers_carry_model_iv_greeks_and_the_time_of_asking() {
        let m = ChainModel::default();
        let mut chain = ModelChain::new("SPY", m);
        chain.spot = Some(600.0);
        let req = ChainRequest {
            underlying: "SPY".into(),
            expiry_from: jiff::civil::date(2026, 1, 5),
            expiry_to: jiff::civil::date(2026, 1, 16),
            right: Some(Right::Put),
            strike_min: Some(Price(rust_decimal::Decimal::from(590))),
            strike_max: Some(Price(rust_decimal::Decimal::from(600))),
        };
        let Some(DataPayload::OptionChain(c)) = chain.answer(
            monday(),
            &DataRequest::OptionChain(req),
            &Instruments::new(),
        ) else {
            panic!("no chain");
        };
        assert!(!c.is_empty());
        for q in &c {
            let InstrumentId::EquityOption { strike, expiry, .. } = &q.id else {
                panic!();
            };
            let k = rust_decimal::prelude::ToPrimitive::to_f64(&strike.0).unwrap();
            assert_eq!(q.ts, Some(monday()));
            assert_eq!(q.iv, Some(m.vol(600.0, k)));
            assert_eq!(q.open_interest, None);
            let g = q.greeks.unwrap();
            let t = time_to_expiry(monday(), *expiry);
            let want = bsm::greeks(Right::Put, 600.0, k, t, m.rate, m.div, m.vol(600.0, k));
            assert_eq!(
                (g.delta, g.gamma, g.vega, g.theta, g.rho),
                (want.delta, want.gamma, want.vega, want.theta, want.rho)
            );
            assert_eq!(Some((q.bid, q.ask)), m.quote(&q.id, 600.0, monday()));
        }
    }
}
