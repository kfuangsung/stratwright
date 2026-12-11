//! Decimal newtypes for the things that must not drift: prices on orders,
//! quantities and money. Market data stays `f64` (see [`crate::market`]).

use std::{
    fmt,
    ops::{Add, AddAssign, Neg, Sub, SubAssign},
};

use rust_decimal::Decimal;

macro_rules! decimal_newtype {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
        #[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
        pub struct $name(pub Decimal);

        impl $name {
            pub const ZERO: Self = Self(Decimal::ZERO);

            pub const fn new(d: Decimal) -> Self {
                Self(d)
            }

            pub const fn get(self) -> Decimal {
                self.0
            }

            pub fn is_zero(self) -> bool {
                self.0.is_zero()
            }

            pub fn abs(self) -> Self {
                Self(self.0.abs())
            }

            /// For analytics and reports. Never feed the result back into money.
            pub fn to_f64(self) -> f64 {
                use rust_decimal::prelude::ToPrimitive;
                self.0.to_f64().unwrap_or(f64::NAN)
            }
        }

        impl From<Decimal> for $name {
            fn from(d: Decimal) -> Self {
                Self(d)
            }
        }

        impl Add for $name {
            type Output = Self;
            fn add(self, rhs: Self) -> Self {
                Self(self.0 + rhs.0)
            }
        }

        impl Sub for $name {
            type Output = Self;
            fn sub(self, rhs: Self) -> Self {
                Self(self.0 - rhs.0)
            }
        }

        impl Neg for $name {
            type Output = Self;
            fn neg(self) -> Self {
                Self(-self.0)
            }
        }

        impl AddAssign for $name {
            fn add_assign(&mut self, rhs: Self) {
                self.0 += rhs.0;
            }
        }

        impl SubAssign for $name {
            fn sub_assign(&mut self, rhs: Self) {
                self.0 -= rhs.0;
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(&self.0, f)
            }
        }
    };
}

decimal_newtype!(
    /// A price per unit (per share, per coin, or per option *share*: an
    /// option quoted at 1.25 costs 1.25 × multiplier per contract).
    Price
);
decimal_newtype!(
    /// A quantity. Signed where it is a position (negative is short);
    /// always positive on an order, whose direction is its [`crate::Side`].
    Qty
);
decimal_newtype!(
    /// An amount of the account currency.
    Money
);

/// `qty × price × multiplier`: the one place a quantity becomes money. Every
/// call site passes the multiplier, so per-share versus per-contract
/// confusion cannot happen silently (option P&L booked per share is a classic bug).
pub fn notional(qty: Qty, price: Price, multiplier: u32) -> Money {
    Money(qty.0 * price.0 * Decimal::from(multiplier))
}

impl Qty {
    /// A quantity from market data (a bar's volume, a quote's size). Same
    /// crossing rules as [`Price::from_f64`], except zero is allowed.
    pub fn from_f64(x: f64) -> Option<Qty> {
        Decimal::try_from(x)
            .ok()
            .filter(|d| *d >= Decimal::ZERO)
            .map(Qty)
    }
}

impl Price {
    /// Market data is `f64`; money is decimal. This is the one place an `f64`
    /// becomes a [`Price`] (enforced by `scripts/check-invariants.sh`).
    /// Non-finite, zero and negative inputs give `None`.
    pub fn from_f64(x: f64) -> Option<Price> {
        Decimal::try_from(x)
            .ok()
            .filter(|d| *d > Decimal::ZERO)
            .map(Price)
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use super::*;

    #[test]
    fn notional_applies_the_multiplier() {
        assert_eq!(
            notional(Qty(dec!(2)), Price(dec!(1.25)), 100),
            Money(dec!(250))
        );
        assert_eq!(
            notional(Qty(dec!(-3)), Price(dec!(10)), 1),
            Money(dec!(-30))
        );
    }

    #[test]
    fn arithmetic_is_exact() {
        let a = Money(dec!(0.1)) + Money(dec!(0.2));
        assert_eq!(a, Money(dec!(0.3)));
        assert_eq!(-Qty(dec!(5)), Qty(dec!(-5)));
        assert_eq!(Qty(dec!(-5)).abs(), Qty(dec!(5)));
    }
}
