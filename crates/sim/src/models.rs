//! Pluggable fill, fee and latency models.
//!
//! A [`FillModel`] decides *whether* and *at what price* a working order
//! trades, given the latest market state and the event that just arrived.
//! The broker handles everything else: stop triggers, time in force,
//! cumulative fills, fees. Prices stay `f64` here (market data); the broker
//! converts once, through [`Price::from_f64`].

use std::{fmt, time::Duration};

use rust_decimal::{Decimal, RoundingStrategy};
use stratwright_core::{
    Bar, Command, Instrument, Money, OrderIntent, Price, Qty, Quote, Side, TimeInForce, Timestamp,
    Trade,
};

/// The last market state the broker has seen for one symbol.
#[derive(Debug, Clone, Copy, Default)]
pub struct SymMarket {
    pub quote: Option<Quote>,
    /// When `quote` arrived.
    pub quote_at: Option<Timestamp>,
    pub trade: Option<Trade>,
    pub bar: Option<(Timestamp, Bar)>,
}

impl SymMarket {
    pub fn two_sided(&self) -> Option<Quote> {
        self.quote.filter(Quote::is_two_sided)
    }

    /// Mid, else last trade, else last bar close.
    pub fn mark(&self) -> Option<f64> {
        self.two_sided()
            .map(|q| q.mid())
            .or(self.trade.map(|t| t.price))
            .or(self.bar.map(|(_, b)| b.close))
    }
}

/// What woke the order up.
#[derive(Debug, Clone, Copy)]
pub enum Trigger<'a> {
    /// The order just reached the venue.
    Arrival,
    Quote(&'a Quote),
    Trade(&'a Trade),
    /// A completed bar, stamped at `ts` (its close).
    Bar(Timestamp, &'a Bar),
}

/// The order as a fill model sees it. Stops have already been triggered by
/// the broker: a stop arrives here as `Market`, a stop-limit as `Limit`.
#[derive(Debug, Clone, Copy)]
pub struct OrderView<'a> {
    pub intent: &'a OrderIntent,
    pub effective: Effective,
    pub remaining: Qty,
    pub arrived: Timestamp,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Effective {
    Market,
    Limit(f64),
}

impl OrderView<'_> {
    fn buy(&self) -> bool {
        self.intent.side == Side::Buy
    }
}

/// A fill decision: `qty` `None` means the whole remaining quantity.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FillAt {
    pub px: f64,
    pub qty: Option<Qty>,
    /// Added liquidity (a resting limit), for maker/taker fee models.
    pub maker: bool,
}

impl FillAt {
    fn taker(px: f64) -> Option<Self> {
        Some(Self {
            px,
            qty: None,
            maker: false,
        })
    }
    fn maker(px: f64) -> Option<Self> {
        Some(Self {
            px,
            qty: None,
            maker: true,
        })
    }
}

pub trait FillModel: fmt::Debug + Send {
    fn fill(&mut self, o: &OrderView<'_>, trig: Trigger<'_>, m: &SymMarket) -> Option<FillAt>;
}

/// Marketable at the touch, passive at the limit: a market buy pays the ask,
/// a market sell gets the bid; a limit that is marketable on arrival trades
/// at the touch, and a resting limit fills at its own price once the far
/// side of the quote reaches it. Needs quotes: with bars only, nothing fills.
#[derive(Debug, Clone, Copy, Default)]
pub struct QuoteTouch;

impl FillModel for QuoteTouch {
    fn fill(&mut self, o: &OrderView<'_>, trig: Trigger<'_>, m: &SymMarket) -> Option<FillAt> {
        let q = match trig {
            Trigger::Arrival => m.two_sided()?,
            Trigger::Quote(q) if q.is_two_sided() => *q,
            _ => return None,
        };
        let touch = if o.buy() { q.ask } else { q.bid };
        match o.effective {
            Effective::Market => FillAt::taker(touch),
            Effective::Limit(l) => {
                let crosses = if o.buy() { touch <= l } else { touch >= l };
                match (crosses, trig) {
                    (false, _) => None,
                    (true, Trigger::Arrival) => FillAt::taker(touch),
                    (true, _) => FillAt::maker(l),
                }
            }
        }
    }
}

/// Like [`QuoteTouch`], but never on the quote the order arrived to: it
/// trades at the touch of the first quote after arrival. For daily
/// decision models (decide on today's close, fill on the next close).
#[derive(Debug, Clone, Copy, Default)]
pub struct NextQuote;

impl FillModel for NextQuote {
    fn fill(&mut self, o: &OrderView<'_>, trig: Trigger<'_>, _m: &SymMarket) -> Option<FillAt> {
        let Trigger::Quote(q) = trig else { return None };
        if !q.is_two_sided() {
            return None;
        }
        let touch = if o.buy() { q.ask } else { q.bid };
        match o.effective {
            Effective::Market => FillAt::taker(touch),
            Effective::Limit(l) if (o.buy() && touch <= l) || (!o.buy() && touch >= l) => {
                FillAt::taker(touch)
            }
            Effective::Limit(_) => None,
        }
    }
}

/// Bars only. An order fills on the first bar that *starts* at or after its
/// arrival: a market order at that bar's open, a limit at the open or its
/// limit, whichever is better for the venue, if the bar's range reaches it.
#[derive(Debug, Clone, Copy, Default)]
pub struct NextBarOpen;

impl FillModel for NextBarOpen {
    fn fill(&mut self, o: &OrderView<'_>, trig: Trigger<'_>, _m: &SymMarket) -> Option<FillAt> {
        let Trigger::Bar(ts, b) = trig else {
            return None;
        };
        let start = ts.saturating_sub(Duration::from_secs(u64::from(b.span_secs)));
        if b.span_secs == 0 && ts <= o.arrived || start < o.arrived {
            return None;
        }
        match o.effective {
            Effective::Market => FillAt::taker(b.open),
            Effective::Limit(l) if o.buy() && b.low <= l => FillAt::maker(b.open.min(l)),
            Effective::Limit(l) if !o.buy() && b.high >= l => FillAt::maker(b.open.max(l)),
            Effective::Limit(_) => None,
        }
    }
}

/// Market orders at the mark (mid, else last trade, else bar close) moved
/// against the order by `bps`; limits as [`QuoteTouch`] but on that price.
#[derive(Debug, Clone, Copy)]
pub struct MidPlusSlippage {
    pub bps: f64,
}

impl FillModel for MidPlusSlippage {
    fn fill(&mut self, o: &OrderView<'_>, trig: Trigger<'_>, m: &SymMarket) -> Option<FillAt> {
        if matches!(trig, Trigger::Bar(ts, _) if ts <= o.arrived) {
            return None;
        }
        let mark = m.mark()?;
        let px = if o.buy() {
            mark * (1.0 + self.bps * 1e-4)
        } else {
            mark * (1.0 - self.bps * 1e-4)
        };
        match o.effective {
            Effective::Market => FillAt::taker(px),
            Effective::Limit(l) if o.buy() && px <= l => FillAt::maker(px.min(l)),
            Effective::Limit(l) if !o.buy() && px >= l => FillAt::maker(px.max(l)),
            Effective::Limit(_) => None,
        }
    }
}

/// The conservative limit model: a resting limit fills only when the market
/// trades strictly *through* it (a print below a buy limit, a bar low below
/// it), at the limit. Market orders take the next trade, or the next bar's
/// open.
#[derive(Debug, Clone, Copy, Default)]
pub struct LimitTradeThrough;

impl FillModel for LimitTradeThrough {
    fn fill(&mut self, o: &OrderView<'_>, trig: Trigger<'_>, _m: &SymMarket) -> Option<FillAt> {
        let (lo, hi, first) = match trig {
            Trigger::Trade(t) => (t.price, t.price, t.price),
            Trigger::Bar(ts, b) => {
                let start = ts.saturating_sub(Duration::from_secs(u64::from(b.span_secs)));
                if start < o.arrived {
                    return None;
                }
                (b.low, b.high, b.open)
            }
            _ => return None,
        };
        match o.effective {
            Effective::Market => FillAt::taker(first),
            Effective::Limit(l) if o.buy() && lo < l => FillAt::maker(l.min(first)),
            Effective::Limit(l) if !o.buy() && hi > l => FillAt::maker(l.max(first)),
            Effective::Limit(_) => None,
        }
    }
}

/// Caps each fill of `inner` at `max_frac` of the volume that traded on the
/// triggering event (a trade's size, a bar's volume, the quote's displayed
/// size), so large orders fill in parts. Volume that isn't reported (0) does
/// not cap.
#[derive(Debug)]
pub struct Participation<F> {
    pub inner: F,
    pub max_frac: f64,
}

impl<F: FillModel> FillModel for Participation<F> {
    fn fill(&mut self, o: &OrderView<'_>, trig: Trigger<'_>, m: &SymMarket) -> Option<FillAt> {
        let mut f = self.inner.fill(o, trig, m)?;
        let buy = o.intent.side == Side::Buy;
        let size_of = |q: &Quote| if buy { q.ask_size } else { q.bid_size };
        let avail = match trig {
            Trigger::Trade(t) => t.size,
            Trigger::Bar(_, b) => b.volume,
            Trigger::Quote(q) => size_of(q),
            Trigger::Arrival => m.two_sided().map(|q| size_of(&q)).unwrap_or(0.0),
        };
        if avail > 0.0 {
            let cap = Qty::from_f64((avail * self.max_frac).floor())?;
            let want = f.qty.unwrap_or(o.remaining);
            if cap.is_zero() {
                return None;
            }
            f.qty = Some(want.min(cap));
        }
        Some(f)
    }
}

impl FillModel for Box<dyn FillModel> {
    fn fill(&mut self, o: &OrderView<'_>, trig: Trigger<'_>, m: &SymMarket) -> Option<FillAt> {
        (**self).fill(o, trig, m)
    }
}

// ── fees ────────────────────────────────────────────────────────────────────

/// One fill, as a fee model sees it.
#[derive(Debug, Clone, Copy)]
pub struct FeeInput<'a> {
    pub inst: &'a Instrument,
    pub side: Side,
    pub qty: Qty,
    pub px: Price,
    /// Added liquidity.
    pub maker: bool,
    /// Auction orders (`Opg`, `Cls`) often price differently.
    pub tif: TimeInForce,
}

impl FeeInput<'_> {
    pub fn notional(&self) -> Decimal {
        self.qty.0 * self.px.0 * Decimal::from(self.inst.multiplier)
    }
}

/// The fee for one fill (not cumulative).
pub trait FeeModel: fmt::Debug + Send {
    fn fee(&self, f: &FeeInput<'_>) -> Money;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct NoFees;

impl FeeModel for NoFees {
    fn fee(&self, _: &FeeInput<'_>) -> Money {
        Money::ZERO
    }
}

/// A flat rate on notional, both sides: a cost assumption, not a venue fee.
#[derive(Debug, Clone, Copy)]
pub struct BpsOfNotional {
    pub bps: Decimal,
}

/// A flat fee per option contract (regulatory and clearing pass-through);
/// other asset classes pay nothing.
#[derive(Debug, Clone, Copy)]
pub struct PerContract {
    pub fee: Decimal,
}

impl FeeModel for PerContract {
    fn fee(&self, f: &FeeInput<'_>) -> Money {
        if f.inst.id.asset_class() == stratwright_core::AssetClass::EquityOption {
            Money(f.qty.0 * self.fee)
        } else {
            Money::ZERO
        }
    }
}

impl FeeModel for BpsOfNotional {
    fn fee(&self, f: &FeeInput<'_>) -> Money {
        Money(f.notional() * self.bps / Decimal::from(10_000))
    }
}

/// US equity regulatory fees on sells, as brokers pass them through: the SEC
/// section 31 fee (a rate per dollar sold) and FINRA's trading activity fee
/// (per share, capped per trade), each rounded up to the cent.
#[derive(Debug, Clone, Copy)]
pub struct EquityRegulatory {
    /// Dollars per dollar sold, e.g. 27.80 / 1,000,000.
    pub sec_rate: Decimal,
    /// Dollars per share sold.
    pub taf_per_share: Decimal,
    pub taf_max: Decimal,
}

impl EquityRegulatory {
    /// The rates in force when this was written (SEC $27.80 per million,
    /// TAF $0.000166 per share up to $8.30). They change: check before
    /// trusting a cost study to the cent.
    pub fn us_2025() -> Self {
        Self {
            sec_rate: Decimal::new(2780, 8),
            taf_per_share: Decimal::new(166, 6),
            taf_max: Decimal::new(830, 2),
        }
    }
}

impl FeeModel for EquityRegulatory {
    fn fee(&self, f: &FeeInput<'_>) -> Money {
        if f.side == Side::Buy {
            return Money::ZERO;
        }
        let up = |d: Decimal| d.round_dp_with_strategy(2, RoundingStrategy::AwayFromZero);
        let sec = up(f.notional() * self.sec_rate);
        let taf = up((f.qty.0 * self.taf_per_share).min(self.taf_max));
        Money(sec + taf)
    }
}

/// Crypto-style maker/taker rates on notional.
#[derive(Debug, Clone, Copy)]
pub struct MakerTaker {
    pub maker_bps: Decimal,
    pub taker_bps: Decimal,
}

impl FeeModel for MakerTaker {
    fn fee(&self, f: &FeeInput<'_>) -> Money {
        let bps = if f.maker {
            self.maker_bps
        } else {
            self.taker_bps
        };
        Money(f.notional() * bps / Decimal::from(10_000))
    }
}

/// Several fee models added together.
#[derive(Debug, Default)]
pub struct FeeSum(pub Vec<Box<dyn FeeModel>>);

impl FeeModel for FeeSum {
    fn fee(&self, f: &FeeInput<'_>) -> Money {
        self.0.iter().fold(Money::ZERO, |a, m| a + m.fee(f))
    }
}

// ── latency ─────────────────────────────────────────────────────────────────

/// How long a command takes to reach the venue. A fill can never happen
/// before `sent + delay`.
pub trait LatencyModel: fmt::Debug + Send {
    fn delay(&mut self, cmd: &Command) -> Duration;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct FixedLatency(pub Duration);

impl LatencyModel for FixedLatency {
    fn delay(&mut self, _: &Command) -> Duration {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;
    use stratwright_core::{InstrumentId, OrderKind, SymbolId};

    use super::*;

    fn intent(side: Side, kind: OrderKind) -> OrderIntent {
        OrderIntent {
            sym: SymbolId(0),
            side,
            qty: Qty(dec!(10)),
            kind,
            tif: TimeInForce::Day,
            extended_hours: false,
            position_intent: None,
        }
    }

    fn quote(bid: f64, ask: f64) -> Quote {
        Quote {
            sym: SymbolId(0),
            bid,
            ask,
            bid_size: 3.0,
            ask_size: 3.0,
        }
    }

    fn view(i: &OrderIntent, effective: Effective) -> OrderView<'_> {
        OrderView {
            intent: i,
            effective,
            remaining: i.qty,
            arrived: Timestamp::from_secs(100),
        }
    }

    #[test]
    fn quote_touch_market_pays_the_spread_and_limits_rest() {
        let m = SymMarket {
            quote_at: None,
            quote: Some(quote(9.9, 10.1)),
            ..Default::default()
        };
        let buy = intent(Side::Buy, OrderKind::Market);
        let f = QuoteTouch
            .fill(&view(&buy, Effective::Market), Trigger::Arrival, &m)
            .unwrap();
        assert_eq!((f.px, f.maker), (10.1, false));
        let sell = intent(Side::Sell, OrderKind::Market);
        assert_eq!(
            QuoteTouch
                .fill(&view(&sell, Effective::Market), Trigger::Arrival, &m)
                .unwrap()
                .px,
            9.9
        );
        // A buy limit at 10.0 does not cross 10.1 on arrival …
        let lim = intent(Side::Buy, OrderKind::Market);
        let v = view(&lim, Effective::Limit(10.0));
        assert!(QuoteTouch.fill(&v, Trigger::Arrival, &m).is_none());
        // … and fills at its own price, as maker, when the ask comes down.
        let q = quote(9.8, 9.95);
        let f = QuoteTouch.fill(&v, Trigger::Quote(&q), &m).unwrap();
        assert_eq!((f.px, f.maker), (10.0, true));
        // No quote, no fill.
        assert!(
            QuoteTouch
                .fill(&v, Trigger::Arrival, &SymMarket::default())
                .is_none()
        );
    }

    #[test]
    fn next_bar_open_never_uses_a_bar_that_started_before_arrival() {
        let bar = |close_at: i64| {
            (
                Timestamp::from_secs(close_at),
                Bar {
                    sym: SymbolId(0),
                    span_secs: 60,
                    open: 10.0,
                    high: 11.0,
                    low: 9.0,
                    close: 10.5,
                    volume: 100.0,
                },
            )
        };
        let i = intent(Side::Buy, OrderKind::Market);
        let v = view(&i, Effective::Market); // arrived at t=100
        let m = SymMarket::default();
        let (ts, b) = bar(130); // started at 70: in progress when we arrived
        assert!(NextBarOpen.fill(&v, Trigger::Bar(ts, &b), &m).is_none());
        let (ts, b) = bar(160); // started at 100
        assert_eq!(
            NextBarOpen.fill(&v, Trigger::Bar(ts, &b), &m).unwrap().px,
            10.0
        );
        let v = view(&i, Effective::Limit(9.5));
        assert_eq!(
            NextBarOpen.fill(&v, Trigger::Bar(ts, &b), &m).unwrap().px,
            9.5
        );
        let v = view(&i, Effective::Limit(8.0));
        assert!(NextBarOpen.fill(&v, Trigger::Bar(ts, &b), &m).is_none());
    }

    #[test]
    fn trade_through_needs_a_print_beyond_the_limit() {
        let i = intent(Side::Buy, OrderKind::Market);
        let v = view(&i, Effective::Limit(10.0));
        let at = |p| Trade {
            sym: SymbolId(0),
            price: p,
            size: 5.0,
        };
        let m = SymMarket::default();
        assert!(
            LimitTradeThrough
                .fill(&v, Trigger::Trade(&at(10.0)), &m)
                .is_none()
        );
        assert_eq!(
            LimitTradeThrough
                .fill(&v, Trigger::Trade(&at(9.99)), &m)
                .unwrap()
                .px,
            9.99
        );
    }

    #[test]
    fn participation_caps_quantity() {
        let m = SymMarket {
            quote_at: None,
            quote: Some(quote(9.9, 10.1)),
            ..Default::default()
        };
        let i = intent(Side::Buy, OrderKind::Market);
        let mut p = Participation {
            inner: QuoteTouch,
            max_frac: 1.0,
        };
        let f = p
            .fill(&view(&i, Effective::Market), Trigger::Arrival, &m)
            .unwrap();
        assert_eq!(f.qty, Some(Qty(dec!(3))), "3 shown at the ask");
    }

    fn bar_at(close_at: i64, span: u32, (open, high, low): (f64, f64, f64)) -> (Timestamp, Bar) {
        (
            Timestamp::from_secs(close_at),
            Bar {
                sym: SymbolId(0),
                span_secs: span,
                open,
                high,
                low,
                close: open,
                volume: 40.0,
            },
        )
    }

    fn px(f: Option<FillAt>) -> Option<(f64, bool)> {
        f.map(|f| (f.px, f.maker))
    }

    #[test]
    fn quote_touch_needs_a_two_sided_quote_and_sells_cross_down() {
        let m = SymMarket::default();
        let sell = intent(Side::Sell, OrderKind::Market);
        let v = view(&sell, Effective::Limit(10.0));
        // One-sided: nothing, even an ask under a buy's limit.
        assert_eq!(
            px(QuoteTouch.fill(&v, Trigger::Quote(&quote(0.0, 10.2)), &m)),
            None
        );
        let buy = intent(Side::Buy, OrderKind::Market);
        assert_eq!(
            px(QuoteTouch.fill(
                &view(&buy, Effective::Limit(10.0)),
                Trigger::Quote(&quote(0.0, 9.0)),
                &m
            )),
            None
        );
        // A sell limit rests until the bid reaches it, then fills at it.
        assert_eq!(
            px(QuoteTouch.fill(&v, Trigger::Quote(&quote(9.9, 10.1)), &m)),
            None
        );
        assert_eq!(
            px(QuoteTouch.fill(&v, Trigger::Quote(&quote(10.0, 10.1)), &m)),
            Some((10.0, true))
        );
        // Trades and bars never wake it.
        let t = Trade {
            sym: SymbolId(0),
            price: 11.0,
            size: 1.0,
        };
        assert_eq!(px(QuoteTouch.fill(&v, Trigger::Trade(&t), &m)), None);
    }

    #[test]
    fn next_quote_trades_at_the_touch_of_a_later_quote_only() {
        let m = SymMarket {
            quote: Some(quote(9.9, 10.1)),
            ..Default::default()
        };
        let buy = intent(Side::Buy, OrderKind::Market);
        let sell = intent(Side::Sell, OrderKind::Market);
        let q = quote(9.9, 10.1);
        assert_eq!(
            px(NextQuote.fill(&view(&buy, Effective::Market), Trigger::Arrival, &m)),
            None
        );
        assert_eq!(
            px(NextQuote.fill(
                &view(&buy, Effective::Market),
                Trigger::Quote(&quote(9.9, 0.0)),
                &m
            )),
            None,
            "one-sided"
        );
        assert_eq!(
            px(NextQuote.fill(&view(&buy, Effective::Market), Trigger::Quote(&q), &m)),
            Some((10.1, false))
        );
        assert_eq!(
            px(NextQuote.fill(&view(&sell, Effective::Market), Trigger::Quote(&q), &m)),
            Some((9.9, false))
        );
        // Limits: at the limit trades, beyond it does not.
        let lim = |i, l| NextQuote.fill(&view(i, Effective::Limit(l)), Trigger::Quote(&q), &m);
        assert_eq!(px(lim(&buy, 10.1)), Some((10.1, false)));
        assert_eq!(px(lim(&buy, 10.05)), None);
        assert_eq!(px(lim(&sell, 9.9)), Some((9.9, false)));
        assert_eq!(px(lim(&sell, 9.95)), None);
    }

    #[test]
    fn next_bar_open_takes_an_instant_bar_only_after_arrival_and_sells_at_the_better() {
        let m = SymMarket::default();
        let buy = intent(Side::Buy, OrderKind::Market);
        let v = view(&buy, Effective::Market); // arrived at 100
        // A zero-span bar (a print at an instant) at arrival is not after it.
        let (ts, b) = bar_at(100, 0, (10.0, 10.0, 10.0));
        assert_eq!(px(NextBarOpen.fill(&v, Trigger::Bar(ts, &b), &m)), None);
        let (ts, b) = bar_at(101, 0, (10.0, 10.0, 10.0));
        assert_eq!(
            px(NextBarOpen.fill(&v, Trigger::Bar(ts, &b), &m)),
            Some((10.0, false))
        );
        // A sell limit fills when the high reaches it, at the better of it
        // and the open.
        let sell = intent(Side::Sell, OrderKind::Market);
        let (ts, b) = bar_at(160, 60, (10.0, 11.0, 9.0));
        let at =
            |l| px(NextBarOpen.fill(&view(&sell, Effective::Limit(l)), Trigger::Bar(ts, &b), &m));
        assert_eq!(at(11.0), Some((11.0, true)));
        assert_eq!(at(9.5), Some((10.0, true)), "the open is better");
        assert_eq!(at(11.5), None);
        // Quotes never wake it.
        assert_eq!(
            px(NextBarOpen.fill(&v, Trigger::Quote(&quote(1.0, 2.0)), &m)),
            None
        );
    }

    #[test]
    fn mid_plus_slippage_moves_the_mark_against_the_order() {
        let m = SymMarket {
            quote: Some(quote(99.0, 101.0)),
            ..Default::default()
        };
        let mut model = MidPlusSlippage { bps: 10.0 };
        let buy = intent(Side::Buy, OrderKind::Market);
        let sell = intent(Side::Sell, OrderKind::Market);
        let close = |a: Option<(f64, bool)>, b: (f64, bool)| {
            let (a, maker) = a.expect("a fill");
            assert!(
                (a - b.0).abs() < 1e-9 && maker == b.1,
                "{a} {maker} vs {b:?}"
            );
        };
        close(
            px(model.fill(&view(&buy, Effective::Market), Trigger::Arrival, &m)),
            (100.1, false),
        );
        close(
            px(model.fill(&view(&sell, Effective::Market), Trigger::Arrival, &m)),
            (99.9, false),
        );
        // Limits fill at the slipped price when it is within them.
        close(
            px(model.fill(&view(&buy, Effective::Limit(100.2)), Trigger::Arrival, &m)),
            (100.1, true),
        );
        assert_eq!(
            px(model.fill(&view(&buy, Effective::Limit(100.0)), Trigger::Arrival, &m)),
            None
        );
        close(
            px(model.fill(&view(&sell, Effective::Limit(99.8)), Trigger::Arrival, &m)),
            (99.9, true),
        );
        assert_eq!(
            px(model.fill(&view(&sell, Effective::Limit(100.0)), Trigger::Arrival, &m)),
            None
        );
        // A bar closing by arrival is old news; a later one is not.
        let (ts, b) = bar_at(100, 60, (1.0, 1.0, 1.0));
        assert_eq!(
            px(model.fill(&view(&buy, Effective::Market), Trigger::Bar(ts, &b), &m)),
            None
        );
        let (ts, b) = bar_at(101, 60, (1.0, 1.0, 1.0));
        close(
            px(model.fill(&view(&buy, Effective::Market), Trigger::Bar(ts, &b), &m)),
            (100.1, false),
        );
        // No mark at all: nothing.
        assert_eq!(
            px(model.fill(
                &view(&buy, Effective::Market),
                Trigger::Arrival,
                &SymMarket::default()
            )),
            None
        );
    }

    #[test]
    fn trade_through_on_bars_and_for_sells() {
        let m = SymMarket::default();
        let buy = intent(Side::Buy, OrderKind::Market);
        let sell = intent(Side::Sell, OrderKind::Market);
        // A bar that began before arrival is skipped.
        let (ts, b) = bar_at(130, 60, (10.0, 11.0, 9.0));
        assert_eq!(
            px(LimitTradeThrough.fill(&view(&buy, Effective::Market), Trigger::Bar(ts, &b), &m)),
            None
        );
        let (ts, b) = bar_at(160, 60, (10.0, 11.0, 9.0));
        let on_bar = |i, e| px(LimitTradeThrough.fill(&view(i, e), Trigger::Bar(ts, &b), &m));
        assert_eq!(
            on_bar(&buy, Effective::Market),
            Some((10.0, false)),
            "the open"
        );
        assert_eq!(on_bar(&buy, Effective::Limit(9.5)), Some((9.5, true)));
        assert_eq!(
            on_bar(&buy, Effective::Limit(10.5)),
            Some((10.0, true)),
            "the open is better"
        );
        assert_eq!(
            on_bar(&buy, Effective::Limit(9.0)),
            None,
            "touched, not traded through"
        );
        assert_eq!(on_bar(&sell, Effective::Limit(10.5)), Some((10.5, true)));
        assert_eq!(
            on_bar(&sell, Effective::Limit(9.5)),
            Some((10.0, true)),
            "the open is better"
        );
        assert_eq!(
            on_bar(&sell, Effective::Limit(11.0)),
            None,
            "touched, not traded through"
        );
        // A market order takes the next print; quotes never wake it.
        let t = Trade {
            sym: SymbolId(0),
            price: 10.2,
            size: 1.0,
        };
        assert_eq!(
            px(LimitTradeThrough.fill(&view(&sell, Effective::Market), Trigger::Trade(&t), &m)),
            Some((10.2, false))
        );
        assert_eq!(
            px(LimitTradeThrough.fill(
                &view(&buy, Effective::Market),
                Trigger::Quote(&quote(1.0, 2.0)),
                &m
            )),
            None
        );
    }

    #[test]
    fn participation_caps_by_the_volume_on_the_side_that_trades() {
        let i = intent(Side::Sell, OrderKind::Market);
        let v = view(&i, Effective::Market); // 10 to sell
        let m = SymMarket::default();
        let mut half = Participation {
            inner: NextQuote,
            max_frac: 0.5,
        };
        // A sell takes from the bid: 8 shown, half is 4 (the ask's 100 is
        // the other side).
        let q = Quote {
            sym: SymbolId(0),
            bid: 9.9,
            ask: 10.1,
            bid_size: 8.0,
            ask_size: 100.0,
        };
        assert_eq!(
            half.fill(&v, Trigger::Quote(&q), &m).unwrap().qty,
            Some(Qty(dec!(4)))
        );
        // Unreported size does not cap; too little to take one share stops.
        let none = Quote { bid_size: 0.0, ..q };
        assert_eq!(half.fill(&v, Trigger::Quote(&none), &m).unwrap().qty, None);
        let one = Quote { bid_size: 1.0, ..q };
        assert!(half.fill(&v, Trigger::Quote(&one), &m).is_none());
        // A trade's size and a bar's volume cap too.
        let mut through = Participation {
            inner: LimitTradeThrough,
            max_frac: 0.5,
        };
        let t = Trade {
            sym: SymbolId(0),
            price: 10.0,
            size: 6.0,
        };
        assert_eq!(
            through.fill(&v, Trigger::Trade(&t), &m).unwrap().qty,
            Some(Qty(dec!(3)))
        );
        let (ts, b) = bar_at(160, 60, (10.0, 11.0, 9.0)); // volume 40
        assert_eq!(
            through.fill(&v, Trigger::Bar(ts, &b), &m).unwrap().qty,
            Some(Qty(dec!(10))),
            "20 > 10 left"
        );
    }

    #[test]
    fn per_contract_and_bps_fees() {
        let opt = Instrument::with_defaults(InstrumentId::parse_occ("SPY270115P00600000").unwrap());
        let spy = Instrument::with_defaults(InstrumentId::Equity {
            ticker: "SPY".into(),
        });
        let at = |inst, qty, px| FeeInput {
            inst,
            side: Side::Sell,
            qty: Qty(qty),
            px: Price(px),
            maker: false,
            tif: TimeInForce::Day,
        };
        let pc = PerContract { fee: dec!(0.65) };
        assert_eq!(pc.fee(&at(&opt, dec!(3), dec!(2))), Money(dec!(1.95)));
        assert_eq!(pc.fee(&at(&spy, dec!(3), dec!(2))), Money::ZERO);
        // 3 contracts × 2.00 × 100 = 600 notional; 2 bps is 0.12.
        let bps = BpsOfNotional { bps: dec!(2) };
        assert_eq!(bps.fee(&at(&opt, dec!(3), dec!(2))), Money(dec!(0.12)));
        assert_eq!(NoFees.fee(&at(&opt, dec!(3), dec!(2))), Money::ZERO);
    }

    #[test]
    fn fees() {
        let inst = Instrument::with_defaults(InstrumentId::Equity {
            ticker: "SPY".into(),
        });
        let (q, p) = (Qty(dec!(100)), Price(dec!(500)));
        let at = |side, maker| FeeInput {
            inst: &inst,
            side,
            qty: q,
            px: p,
            maker,
            tif: TimeInForce::Day,
        };
        let reg = EquityRegulatory::us_2025();
        assert_eq!(reg.fee(&at(Side::Buy, false)), Money::ZERO);
        // 50,000 × 27.80e-6 = 1.39; TAF 100 × 0.000166 = 0.0166 → 0.02.
        assert_eq!(reg.fee(&at(Side::Sell, false)), Money(dec!(1.41)));
        let mt = MakerTaker {
            maker_bps: dec!(15),
            taker_bps: dec!(25),
        };
        assert_eq!(mt.fee(&at(Side::Buy, true)), Money(dec!(75)));
        assert_eq!(mt.fee(&at(Side::Buy, false)), Money(dec!(125)));
        let sum = FeeSum(vec![
            Box::new(reg),
            Box::new(BpsOfNotional { bps: dec!(1) }),
        ]);
        assert_eq!(sum.fee(&at(Side::Sell, false)), Money(dec!(6.41)));
    }
}
