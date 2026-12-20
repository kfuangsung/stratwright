//! The cash ledger, in decimal. Positions use average cost.
//!
//! Live, the broker is the truth for positions and cash and this ledger is a
//! cache, reconciled on start, after every reconnect and periodically
//! (phase 4). In a backtest it *is* the account.

use std::{collections::BTreeMap, fmt};

use rust_decimal::Decimal;

use crate::{Money, Price, Qty, Side, SymbolId, notional};

/// One execution, as the ledger books it. The multiplier travels on every
/// fill so per-share versus per-contract confusion cannot happen.
///
/// A fill carries `value = qty × price` rather than a price, because a fill
/// implied from cumulative averages has an exact value but usually no exact
/// per-unit price (see [`crate::FillDelta`]). Booking the value keeps cash
/// exact.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Fill {
    pub sym: SymbolId,
    pub side: Side,
    /// Positive.
    pub qty: Qty,
    /// `qty × price`, before the multiplier. Positive.
    pub value: Decimal,
    pub fee: Money,
    pub multiplier: u32,
}

impl Fill {
    /// A fill of `qty` at a single price.
    pub fn at_price(
        sym: SymbolId,
        side: Side,
        qty: Qty,
        px: Price,
        fee: Money,
        multiplier: u32,
    ) -> Self {
        Self {
            sym,
            side,
            qty,
            value: qty.0 * px.0,
            fee,
            multiplier,
        }
    }

    /// The per-unit price, rounded where `value / qty` is inexact.
    pub fn px(&self) -> Price {
        Price(self.value / self.qty.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Position {
    /// Signed: negative is short.
    pub qty: Qty,
    /// Average cost per unit of the open quantity; zero when flat.
    pub avg_cost: Price,
    /// Realized P&L on this symbol so far, before fees.
    pub realized: Money,
    pub multiplier: u32,
}

/// No mark price was available for a symbol with an open position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MissingMark(pub SymbolId);

impl fmt::Display for MissingMark {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "no mark price for symbol {}", self.0)
    }
}

impl std::error::Error for MissingMark {}

/// A fill whose multiplier differs from the position it adds to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MultiplierMismatch {
    pub sym: SymbolId,
    pub position: u32,
    pub fill: u32,
}

impl fmt::Display for MultiplierMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "fill multiplier {} differs from position multiplier {} on symbol {}",
            self.fill, self.position, self.sym
        )
    }
}

impl std::error::Error for MultiplierMismatch {}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Ledger {
    initial_cash: Money,
    cash: Money,
    fees: Money,
    realized: Money,
    positions: BTreeMap<SymbolId, Position>,
}

impl Ledger {
    pub fn new(initial_cash: Money) -> Self {
        Self {
            initial_cash,
            cash: initial_cash,
            fees: Money::ZERO,
            realized: Money::ZERO,
            positions: BTreeMap::new(),
        }
    }

    pub fn initial_cash(&self) -> Money {
        self.initial_cash
    }

    pub fn cash(&self) -> Money {
        self.cash
    }

    /// Total fees paid.
    pub fn fees(&self) -> Money {
        self.fees
    }

    /// Total realized P&L, before fees.
    pub fn realized(&self) -> Money {
        self.realized
    }

    pub fn position(&self, sym: SymbolId) -> Option<&Position> {
        self.positions.get(&sym)
    }

    /// Signed quantity held, zero if none.
    pub fn qty(&self, sym: SymbolId) -> Qty {
        self.positions.get(&sym).map_or(Qty::ZERO, |p| p.qty)
    }

    /// Every symbol ever traded, in `SymbolId` order (flat ones included).
    pub fn positions(&self) -> impl Iterator<Item = (SymbolId, &Position)> {
        self.positions.iter().map(|(s, p)| (*s, p))
    }

    pub fn apply(&mut self, f: &Fill) -> Result<(), MultiplierMismatch> {
        let pos = self.positions.entry(f.sym).or_insert(Position {
            qty: Qty::ZERO,
            avg_cost: Price::ZERO,
            realized: Money::ZERO,
            multiplier: f.multiplier,
        });
        if pos.multiplier != f.multiplier {
            return Err(MultiplierMismatch {
                sym: f.sym,
                position: pos.multiplier,
                fill: f.multiplier,
            });
        }

        let sign = f.side.sign();
        let dq = sign * f.qty.0;
        let q = pos.qty.0;
        let mult = Decimal::from(f.multiplier);

        if q.is_zero() || q.is_sign_positive() == dq.is_sign_positive() {
            // Opening or adding: blend the average cost.
            let new_q = q + dq;
            pos.avg_cost = Price((q.abs() * pos.avg_cost.0 + f.value) / new_q.abs());
            pos.qty = Qty(new_q);
        } else {
            // Reducing, closing or flipping.
            let closing = f.qty.0.min(q.abs());
            // The closed part's value; exact when the whole fill closes.
            let closed_value = if closing == f.qty.0 {
                f.value
            } else {
                closing * f.px().0
            };
            let dir = if q.is_sign_positive() {
                Decimal::ONE
            } else {
                Decimal::NEGATIVE_ONE
            };
            let pnl = Money((closed_value - closing * pos.avg_cost.0) * dir * mult);
            pos.realized += pnl;
            self.realized += pnl;
            let new_q = q + dq;
            pos.avg_cost = if new_q.is_zero() {
                Price::ZERO
            } else if new_q.is_sign_positive() != q.is_sign_positive() {
                f.px() // the remainder opened a new position at this fill's price
            } else {
                pos.avg_cost
            };
            pos.qty = Qty(new_q);
        }

        self.cash -= Money(sign * f.value * mult) + f.fee;
        self.fees += f.fee;
        Ok(())
    }

    /// Takes in a position held before this ledger began, at `avg_cost`
    /// per unit, without moving cash: a transfer, not a trade. It adds to a
    /// position on the same side, blending the average cost. Refused for a
    /// zero quantity, a negative cost, a position held on the other side,
    /// or another multiplier.
    pub fn adopt(
        &mut self,
        sym: SymbolId,
        qty: Qty,
        avg_cost: Price,
        multiplier: u32,
    ) -> Result<(), String> {
        if qty.is_zero() {
            return Err("a zero quantity".into());
        }
        if avg_cost.0.is_sign_negative() {
            return Err(format!("a negative average cost {}", avg_cost.0));
        }
        if let Some(p) = self.positions.get(&sym) {
            if p.multiplier != multiplier {
                return Err(format!(
                    "multiplier {multiplier}, but the position's is {}",
                    p.multiplier
                ));
            }
            if !p.qty.is_zero() && p.qty.0.is_sign_positive() != qty.0.is_sign_positive() {
                return Err(format!("{} held on the other side", p.qty.0));
            }
        }
        let pos = self.positions.entry(sym).or_insert(Position {
            qty: Qty::ZERO,
            avg_cost: Price::ZERO,
            realized: Money::ZERO,
            multiplier,
        });
        let (q, dq) = (pos.qty.0, qty.0);
        pos.avg_cost = Price((q.abs() * pos.avg_cost.0 + dq.abs() * avg_cost.0) / (q + dq).abs());
        pos.qty = Qty(q + dq);
        Ok(())
    }

    /// Books an account event. Splits scale quantity up and average cost
    /// down so the position's cost basis is unchanged; a split that leaves a
    /// fractional share keeps it (venues pay cash in lieu, which arrives as
    /// its own `Cash` event).
    pub fn apply_account(&mut self, ev: &crate::AccountEvent) -> Result<(), MultiplierMismatch> {
        match ev {
            crate::AccountEvent::OptionExpiry { fills, .. } => {
                for f in fills {
                    self.apply(f)?;
                }
            }
            crate::AccountEvent::Split { sym, from, to } => {
                if let Some(p) = self.positions.get_mut(sym)
                    && *from > 0
                    && *to > 0
                {
                    let (f, t) = (Decimal::from(*from), Decimal::from(*to));
                    p.qty = Qty(p.qty.0 * t / f);
                    p.avg_cost = Price(p.avg_cost.0 * f / t);
                }
            }
            crate::AccountEvent::Cash { amount, .. } => self.cash += *amount,
            crate::AccountEvent::AssetFee { sym, qty } => {
                if let Some(p) = self.positions.get_mut(sym) {
                    p.qty -= *qty;
                    self.fees += notional(*qty, p.avg_cost, p.multiplier);
                    if p.qty.is_zero() {
                        p.avg_cost = Price::ZERO;
                    }
                }
            }
        }
        Ok(())
    }

    /// `cash + Σ qty × mark × multiplier` over open positions.
    pub fn equity(&self, mark: impl Fn(SymbolId) -> Option<Price>) -> Result<Money, MissingMark> {
        let mut e = self.cash;
        for (&sym, p) in &self.positions {
            if !p.qty.is_zero() {
                e += notional(p.qty, mark(sym).ok_or(MissingMark(sym))?, p.multiplier);
            }
        }
        Ok(e)
    }

    /// `Σ qty × (mark − avg_cost) × multiplier` over open positions.
    pub fn unrealized(
        &self,
        mark: impl Fn(SymbolId) -> Option<Price>,
    ) -> Result<Money, MissingMark> {
        let mut u = Money::ZERO;
        for (&sym, p) in &self.positions {
            if !p.qty.is_zero() {
                let m = mark(sym).ok_or(MissingMark(sym))?;
                u += notional(p.qty, m - p.avg_cost, p.multiplier);
            }
        }
        Ok(u)
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use rust_decimal_macros::dec;

    use super::*;

    fn f(side: Side, qty: Decimal, px: Decimal, mult: u32) -> Fill {
        Fill::at_price(SymbolId(0), side, Qty(qty), Price(px), Money::ZERO, mult)
    }

    #[test]
    fn short_put_round_trip_counts_per_contract() {
        // Sell 2 puts at 1.25, buy back at 0.40: +170 on contracts, not +1.70.
        let mut l = Ledger::new(Money(dec!(10000)));
        l.apply(&f(Side::Sell, dec!(2), dec!(1.25), 100)).unwrap();
        assert_eq!(l.cash(), Money(dec!(10250)));
        assert_eq!(l.qty(SymbolId(0)), Qty(dec!(-2)));
        l.apply(&f(Side::Buy, dec!(2), dec!(0.40), 100)).unwrap();
        assert_eq!(l.realized(), Money(dec!(170)));
        assert_eq!(l.cash(), Money(dec!(10170)));
        assert_eq!(l.position(SymbolId(0)).unwrap().avg_cost, Price::ZERO);
    }

    #[test]
    fn adding_blends_and_flipping_reopens_at_fill_price() {
        let mut l = Ledger::new(Money(dec!(0)));
        l.apply(&f(Side::Buy, dec!(10), dec!(10), 1)).unwrap();
        l.apply(&f(Side::Buy, dec!(10), dec!(12), 1)).unwrap();
        assert_eq!(l.position(SymbolId(0)).unwrap().avg_cost, Price(dec!(11)));
        l.apply(&f(Side::Sell, dec!(25), dec!(13), 1)).unwrap();
        let p = *l.position(SymbolId(0)).unwrap();
        assert_eq!(p.qty, Qty(dec!(-5)));
        assert_eq!(p.avg_cost, Price(dec!(13)));
        assert_eq!(l.realized(), Money(dec!(40)));
    }

    #[test]
    fn equity_needs_marks_only_for_open_positions() {
        let mut l = Ledger::new(Money(dec!(1000)));
        l.apply(&f(Side::Buy, dec!(1), dec!(100), 1)).unwrap();
        assert_eq!(l.equity(|_| None), Err(MissingMark(SymbolId(0))));
        assert_eq!(l.equity(|_| Some(Price(dec!(110)))), Ok(Money(dec!(1010))));
        l.apply(&f(Side::Sell, dec!(1), dec!(110), 1)).unwrap();
        assert_eq!(l.equity(|_| None), Ok(Money(dec!(1010))));
    }

    #[test]
    fn an_asset_fee_shrinks_the_position_and_keeps_the_pnl_identity() {
        use crate::AccountEvent;
        // Alpaca: buy 0.0003 BTC at 48096.2, receive 0.00029925.
        let mut l = Ledger::new(Money(dec!(1000)));
        l.apply(&f(Side::Buy, dec!(0.0003), dec!(48096.2), 1))
            .unwrap();
        l.apply_account(&AccountEvent::AssetFee {
            sym: SymbolId(0),
            qty: Qty(dec!(0.00000075)),
        })
        .unwrap();
        assert_eq!(l.qty(SymbolId(0)), Qty(dec!(0.00029925)));
        assert_eq!(l.fees(), Money(dec!(0.00000075) * dec!(48096.2)));
        let m = |_| Some(Price(dec!(50000)));
        let eq = l.equity(m).unwrap();
        assert_eq!(
            eq,
            Money(dec!(1000) + l.realized().0 + l.unrealized(m).unwrap().0 - l.fees().0)
        );
        // Selling what is left closes the position.
        l.apply(&f(Side::Sell, dec!(0.00029925), dec!(50000), 1))
            .unwrap();
        assert_eq!(l.qty(SymbolId(0)), Qty::ZERO);
    }

    #[test]
    fn splits_keep_cost_basis_and_expiries_book_their_fills() {
        use crate::{AccountEvent, CashReason, ExpiryKind};
        let mut l = Ledger::new(Money(dec!(10000)));
        l.apply(&f(Side::Buy, dec!(10), dec!(300), 1)).unwrap();
        l.apply_account(&AccountEvent::Split {
            sym: SymbolId(0),
            from: 1,
            to: 3,
        })
        .unwrap();
        let p = *l.position(SymbolId(0)).unwrap();
        assert_eq!((p.qty, p.avg_cost), (Qty(dec!(30)), Price(dec!(100))));
        l.apply_account(&AccountEvent::Cash {
            amount: Money(dec!(4.5)),
            reason: CashReason::Dividend(SymbolId(0)),
        })
        .unwrap();
        assert_eq!(l.cash(), Money(dec!(7004.5)));
        // A long call (symbol 2) exercised at strike 90: contract closed at
        // zero, 100 shares of symbol 0 bought at 90.
        l.apply(&Fill::at_price(
            SymbolId(2),
            Side::Buy,
            Qty(dec!(1)),
            Price(dec!(12)),
            Money::ZERO,
            100,
        ))
        .unwrap();
        let ex = AccountEvent::OptionExpiry {
            option: SymbolId(2),
            kind: ExpiryKind::Exercised,
            venue_ref: None,
            fills: vec![
                Fill::at_price(
                    SymbolId(2),
                    Side::Sell,
                    Qty(dec!(1)),
                    Price::ZERO,
                    Money::ZERO,
                    100,
                ),
                Fill::at_price(
                    SymbolId(0),
                    Side::Buy,
                    Qty(dec!(100)),
                    Price(dec!(90)),
                    Money::ZERO,
                    1,
                ),
            ],
        };
        l.apply_account(&ex).unwrap();
        assert_eq!(l.qty(SymbolId(2)), Qty::ZERO);
        assert_eq!(l.qty(SymbolId(0)), Qty(dec!(130)));
        assert_eq!(l.cash(), Money(dec!(7004.5) - dec!(1200) - dec!(9000)));
    }

    #[test]
    fn multiplier_mismatch_is_refused() {
        let mut l = Ledger::new(Money::ZERO);
        l.apply(&f(Side::Buy, dec!(1), dec!(1), 100)).unwrap();
        let before = l.clone();
        assert!(l.apply(&f(Side::Buy, dec!(1), dec!(1), 1)).is_err());
        assert_eq!(l, before);
    }

    fn fills() -> impl Strategy<Value = Vec<Fill>> {
        let one = (0u32..3, any::<bool>(), 1u32..=20, 1u32..=10_000, 0u32..=100).prop_map(
            |(s, buy, q, px, fee)| {
                Fill::at_price(
                    SymbolId(s),
                    if buy { Side::Buy } else { Side::Sell },
                    Qty(Decimal::from(q)),
                    Price(Decimal::new(px.into(), 2)),
                    Money(Decimal::new(fee.into(), 2)),
                    // symbol 2 is an option contract
                    if s == 2 { 100 } else { 1 },
                )
            },
        );
        prop::collection::vec(one, 0..60)
    }

    proptest! {
        /// equity = cash + Σ qty × mark × multiplier, and the books balance.
        #[test]
        fn books_balance(fills in fills(), marks in prop::array::uniform3(1u32..=10_000)) {
            let start = Money(dec!(100000));
            let mut l = Ledger::new(start);
            let mut cash = start.0;
            let mut qty = [Decimal::ZERO; 3];
            for f in &fills {
                l.apply(f).unwrap();
                let dq = f.side.sign() * f.qty.0;
                cash -= f.side.sign() * f.value * Decimal::from(f.multiplier) + f.fee.0;
                qty[f.sym.0 as usize] += dq;
            }
            let mark = |s: SymbolId| Some(Price(Decimal::new(marks[s.0 as usize].into(), 2)));
            let mult = |s: usize| Decimal::from(if s == 2 { 100u32 } else { 1 });

            // Cash moves by exactly the traded notional plus fees.
            prop_assert_eq!(l.cash().0, cash);
            for (s, q) in qty.iter().enumerate() {
                prop_assert_eq!(l.qty(SymbolId(s as u32)).0, *q);
            }
            // The design's invariant, computed independently of `equity()`.
            let mut want = cash;
            for (s, q) in qty.iter().enumerate() {
                want += q * mark(SymbolId(s as u32)).unwrap().0 * mult(s);
            }
            let equity = l.equity(mark).unwrap();
            prop_assert_eq!(equity.0, want);
            // P&L attribution: equity = start + realized + unrealized − fees.
            // Average cost divides, so this one holds to rounding, not exactly.
            let attributed = start.0 + l.realized().0 + l.unrealized(mark).unwrap().0 - l.fees().0;
            prop_assert!((equity.0 - attributed).abs() < dec!(0.000001), "{} vs {}", equity, attributed);
        }
    }

    #[test]
    fn an_adopted_position_moves_no_cash_and_closes_against_its_cost() {
        let (s, put) = (SymbolId(0), SymbolId(1));
        let mut l = Ledger::new(Money(dec!(10000)));
        l.adopt(s, Qty(dec!(100)), Price(dec!(50)), 1).unwrap();
        l.adopt(put, Qty(dec!(-2)), Price(dec!(3)), 100).unwrap();
        assert_eq!(l.cash(), Money(dec!(10000)), "a transfer, not a trade");
        assert_eq!(l.qty(s), Qty(dec!(100)));
        assert_eq!(l.position(put).unwrap().avg_cost, Price(dec!(3)));
        // More on the same side blends the cost.
        l.adopt(s, Qty(dec!(100)), Price(dec!(60)), 1).unwrap();
        assert_eq!(l.position(s).unwrap().avg_cost, Price(dec!(55)));
        assert_eq!(l.qty(s), Qty(dec!(200)));
        // Buying the puts back at 1 realizes (3 - 1) x 2 x 100.
        l.apply(&Fill {
            sym: put,
            ..f(Side::Buy, dec!(2), dec!(1), 100)
        })
        .unwrap();
        assert_eq!(l.realized(), Money(dec!(400)));
        assert_eq!(l.cash(), Money(dec!(9800)));
        assert_eq!(l.qty(put), Qty::ZERO);
        // Adopting onto a flat position starts it afresh.
        l.adopt(put, Qty(dec!(1)), Price(dec!(2)), 100).unwrap();
        assert_eq!(l.position(put).unwrap().avg_cost, Price(dec!(2)));
    }

    #[test]
    fn adopt_refuses_what_it_cannot_book_and_changes_nothing() {
        let s = SymbolId(0);
        let mut l = Ledger::new(Money(dec!(1000)));
        l.adopt(s, Qty(dec!(10)), Price(dec!(5)), 1).unwrap();
        let before = l.clone();
        assert_eq!(
            l.adopt(s, Qty(dec!(-3)), Price(dec!(5)), 1),
            Err("10 held on the other side".into())
        );
        assert_eq!(
            l.adopt(s, Qty(dec!(3)), Price(dec!(5)), 100),
            Err("multiplier 100, but the position's is 1".into())
        );
        assert_eq!(
            l.adopt(s, Qty::ZERO, Price(dec!(5)), 1),
            Err("a zero quantity".into())
        );
        assert_eq!(
            l.adopt(s, Qty(dec!(1)), Price(dec!(-1)), 1),
            Err("a negative average cost -1".into())
        );
        assert_eq!(l, before);
    }
}
