//! The latest market state per symbol, as strategies and the risk gate see it.

use std::collections::VecDeque;

use stratwright_core::{Bar, Price, Quote, SymbolId, Timestamp, Trade};

#[derive(Debug, Clone, Default, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub(crate) struct SymState {
    quote: Option<Quote>,
    /// What the quote was as of: see [`MarketCache::on_quote`]. `None` in
    /// state saved before the cache kept it: as old as can be.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    quote_at: Option<Timestamp>,
    trade: Option<Trade>,
    /// When the trade arrived; `None` as for `quote_at`.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    trade_at: Option<Timestamp>,
    bars: VecDeque<(Timestamp, Bar)>,
}

/// Dense per-symbol state, indexed by `SymbolId`. Bars are kept in a ring of
/// `bar_history` per symbol, so memory is bounded and nothing allocates once
/// the ring is full.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct MarketCache {
    syms: Vec<SymState>,
    bar_history: usize,
}

impl MarketCache {
    pub fn new(bar_history: usize) -> Self {
        Self {
            syms: Vec::new(),
            bar_history,
        }
    }

    fn slot(&mut self, sym: SymbolId) -> &mut SymState {
        let i = sym.0 as usize;
        if i >= self.syms.len() {
            self.syms.resize_with(i + 1, SymState::default);
        }
        &mut self.syms[i]
    }

    fn get(&self, sym: SymbolId) -> Option<&SymState> {
        self.syms.get(sym.0 as usize)
    }

    /// The symbol's quote from now on, as of `at`: when it arrived, or for
    /// a quote in a data reply, when the venue took it. The latest to
    /// arrive wins, however old.
    pub(crate) fn on_quote(&mut self, q: Quote, at: Timestamp) {
        let s = self.slot(q.sym);
        s.quote = Some(q);
        s.quote_at = Some(at);
    }

    /// The symbol's last trade from now on, arrived at `at`.
    pub(crate) fn on_trade(&mut self, t: Trade, at: Timestamp) {
        let s = self.slot(t.sym);
        s.trade = Some(t);
        s.trade_at = Some(at);
    }

    pub(crate) fn on_bar(&mut self, ts: Timestamp, b: Bar) {
        let cap = self.bar_history;
        if cap == 0 {
            return;
        }
        let s = self.slot(b.sym);
        if s.bars.len() == cap {
            s.bars.pop_front();
        }
        s.bars.push_back((ts, b));
    }

    pub fn quote(&self, sym: SymbolId) -> Option<&Quote> {
        self.get(sym)?.quote.as_ref()
    }

    /// What [`MarketCache::quote`] was as of: when it arrived, or when the
    /// venue took it for a quote in a data reply. `None` without a quote,
    /// or for one restored from state saved before the cache kept it.
    pub fn quote_at(&self, sym: SymbolId) -> Option<Timestamp> {
        self.get(sym)?.quote_at
    }

    pub fn last_trade(&self, sym: SymbolId) -> Option<&Trade> {
        self.get(sym)?.trade.as_ref()
    }

    /// The last `n` completed bars, oldest first.
    pub fn bars(&self, sym: SymbolId, n: usize) -> impl Iterator<Item = &(Timestamp, Bar)> {
        let bars = self.get(sym).map(|s| &s.bars);
        let len = bars.map_or(0, VecDeque::len);
        bars.into_iter()
            .flat_map(move |b| b.iter().skip(len.saturating_sub(n)))
    }

    /// Best estimate of the current price: quote mid, else last trade, else
    /// last bar close, however old.
    pub fn mark(&self, sym: SymbolId) -> Option<f64> {
        self.mark_since(sym, Timestamp::MIN)
    }

    /// The price a market order on this side would pay: the ask for a buy,
    /// the bid for a sell, falling back to [`MarketCache::mark`]; however
    /// old.
    pub fn touch(&self, sym: SymbolId, buy: bool) -> Option<f64> {
        self.touch_since(sym, buy, Timestamp::MIN)
    }

    /// [`MarketCache::mark`] from what is as of `since` or later: an older
    /// quote, trade or bar is passed over (and one with no time, when
    /// `since` is after [`Timestamp::MIN`]).
    pub fn mark_since(&self, sym: SymbolId, since: Timestamp) -> Option<f64> {
        let s = self.get(sym)?;
        s.fresh_quote(since)
            .map(|q| q.mid())
            .or(s
                .trade
                .filter(|_| fresh(s.trade_at, since))
                .map(|t| t.price))
            .or(s
                .bars
                .back()
                .filter(|(t, _)| *t >= since)
                .map(|(_, b)| b.close))
    }

    /// [`MarketCache::touch`] from what is as of `since` or later, as
    /// [`MarketCache::mark_since`] takes it.
    pub fn touch_since(&self, sym: SymbolId, buy: bool, since: Timestamp) -> Option<f64> {
        self.get(sym)?
            .fresh_quote(since)
            .map(|q| if buy { q.ask } else { q.bid })
            .or_else(|| self.mark_since(sym, since))
    }
}

impl SymState {
    /// The quote, when two-sided and as of `since` or later.
    fn fresh_quote(&self, since: Timestamp) -> Option<Quote> {
        self.quote
            .filter(|q| q.is_two_sided() && fresh(self.quote_at, since))
    }
}

/// Whether what is as of `at` is as of `since` or later; with no time, only
/// when `since` is the earliest there is.
fn fresh(at: Option<Timestamp>, since: Timestamp) -> bool {
    at.unwrap_or(Timestamp::MIN) >= since
}

/// Market data is f64; money is decimal: see [`Price::from_f64`].
pub(crate) fn to_price(x: f64) -> Option<Price> {
    Price::from_f64(x)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bar(sym: u32, close: f64) -> Bar {
        Bar {
            span_secs: 60,
            sym: SymbolId(sym),
            open: close,
            high: close,
            low: close,
            close,
            volume: 1.0,
        }
    }

    #[test]
    fn bar_ring_is_bounded_and_ordered() {
        let mut c = MarketCache::new(3);
        for i in 0..5 {
            c.on_bar(Timestamp::from_secs(i), bar(0, i as f64));
        }
        let closes: Vec<f64> = c.bars(SymbolId(0), 10).map(|(_, b)| b.close).collect();
        assert_eq!(closes, [2.0, 3.0, 4.0]);
        let last2: Vec<f64> = c.bars(SymbolId(0), 2).map(|(_, b)| b.close).collect();
        assert_eq!(last2, [3.0, 4.0]);
        assert_eq!(c.bars(SymbolId(7), 2).count(), 0);
    }

    #[test]
    fn mark_prefers_quote_then_trade_then_bar() {
        let mut c = MarketCache::new(2);
        let s = SymbolId(1);
        assert_eq!(c.mark(s), None);
        c.on_bar(Timestamp::EPOCH, bar(1, 10.0));
        assert_eq!(c.mark(s), Some(10.0));
        assert!(c.last_trade(s).is_none());
        c.on_trade(
            Trade {
                sym: s,
                price: 11.0,
                size: 1.0,
            },
            Timestamp::EPOCH,
        );
        assert_eq!(c.mark(s), Some(11.0));
        assert_eq!(
            c.last_trade(s).map(|t| (t.price, t.size)),
            Some((11.0, 1.0))
        );
        c.on_quote(
            Quote {
                sym: s,
                bid: 11.5,
                ask: 12.5,
                bid_size: 1.0,
                ask_size: 1.0,
            },
            Timestamp::EPOCH,
        );
        assert_eq!(c.mark(s), Some(12.0));
        assert_eq!(c.touch(s, true), Some(12.5));
        assert_eq!(c.touch(s, false), Some(11.5));
        // A crossed quote is ignored.
        c.on_quote(
            Quote {
                sym: s,
                bid: 13.0,
                ask: 12.0,
                bid_size: 1.0,
                ask_size: 1.0,
            },
            Timestamp::EPOCH,
        );
        assert_eq!(c.mark(s), Some(11.0));
    }

    #[test]
    fn price_conversion_refuses_nonsense() {
        assert!(to_price(1.25).is_some());
        assert!(to_price(0.0).is_none());
        assert!(to_price(-1.0).is_none());
        assert!(to_price(f64::NAN).is_none());
    }
}
