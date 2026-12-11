//! Three capability profiles, checked against docs on 2026-12-10.
//!
//! Provenance tags on each value:
//! - `[docs]`: confirmed on the venue's documentation page named in
//!   `docs/phase0/venue-capabilities.md`.
//! - `[alpacars]`: read from alpacars 0.10 source.
//! - `[unverified]`: believed true, but the docs page failed to load or did
//!   not say; must be confirmed before the adapter that uses it ships.

use std::collections::BTreeSet;

use rust_decimal_macros::dec;

use crate::{
    AccountModel, AssetCaps, AssetClass, ClientIdRules, ExerciseStyle, Hours, OrderType as O,
    RateLimit, TimeInForce as T, VenueCapabilities,
};

fn set<X: Ord + Copy>(xs: &[X]) -> BTreeSet<X> {
    xs.iter().copied().collect()
}

pub fn alpaca() -> VenueCapabilities {
    VenueCapabilities {
        name: "alpaca",
        assets: vec![
            (
                AssetClass::Equity,
                AssetCaps {
                    order_types: set(&[
                        O::Market,
                        O::Limit,
                        O::Stop,
                        O::StopLimit,
                        O::TrailingStop,
                    ]), // [docs]
                    tifs: set(&[T::Day, T::Gtc, T::Opg, T::Cls, T::Ioc, T::Fok]), // [alpacars] enum
                    fractional_qty: true, // [docs] market/limit/stop/stop-limit, DAY only: a finer rule than this flag
                    shorting: true,       // [unverified] margin accounts only
                    hours: Hours::Exchange { extended: true },
                    max_legs: None,
                    tick: dec!(0.01), // [docs] 2 decimals at or above $1; 4 decimals below $1
                    lot: dec!(0),
                    exercise: None,
                },
            ),
            (
                AssetClass::Crypto,
                AssetCaps {
                    order_types: set(&[O::Market, O::Limit, O::StopLimit]), // [unverified] crypto page 404'd
                    tifs: set(&[T::Gtc, T::Ioc]), // [docs] "only supports gtc, and ioc"
                    fractional_qty: true,
                    shorting: false,
                    hours: Hours::AlwaysOpen,
                    max_legs: None,
                    tick: dec!(0), // per pair; from the asset list in phase 1
                    lot: dec!(0),
                    exercise: None,
                },
            ),
            (
                AssetClass::EquityOption,
                AssetCaps {
                    // [docs] stop and stop_limit are single-leg only, a rule finer than this set.
                    order_types: set(&[O::Market, O::Limit, O::Stop, O::StopLimit]),
                    tifs: set(&[T::Day, T::Gtc]), // [docs] "must be day or gtc"
                    fractional_qty: false,
                    shorting: true, // sell-to-open, subject to options approval level
                    hours: Hours::Exchange { extended: false },
                    max_legs: Some(4), // [unverified] mleg page 404'd
                    tick: dec!(0.01),  // [unverified] $0.05 outside the penny program
                    lot: dec!(1),
                    exercise: Some(ExerciseStyle::American),
                },
            ),
        ],
        account_model: AccountModel::Netting,
        client_ids: ClientIdRules::FreeText {
            max_len: 128,
            fresh_on_replace: true,
        }, // [unverified] 128; fresh-on-replace required
        rate_limit: RateLimit {
            requests: 200,
            per_secs: 60,
        }, // [unverified] rate-limit page 404'd
        replace_supported: true, // [alpacars] replace_order_by_id
    }
}

/// Interactive Brokers, through the TWS API. Most IBKR doc pages failed to
/// load in phase 0; the shape (integer ids, orderRef, combos) is the point.
pub fn ibkr() -> VenueCapabilities {
    let exchange = Hours::Exchange { extended: true }; // [unverified] outsideRth flag
    VenueCapabilities {
        name: "ibkr",
        assets: vec![
            (
                AssetClass::Equity,
                AssetCaps {
                    order_types: set(&[
                        O::Market,
                        O::Limit,
                        O::Stop,
                        O::StopLimit,
                        O::TrailingStop,
                        O::MarketOnClose,
                        O::LimitOnClose,
                    ]), // [unverified]
                    tifs: set(&[T::Day, T::Gtc, T::Ioc, T::Fok, T::Gtd, T::Opg]), // [unverified]
                    fractional_qty: false, // [unverified] API fractional support is restricted
                    shorting: true,
                    hours: exchange,
                    max_legs: None,
                    tick: dec!(0.01),
                    lot: dec!(0),
                    exercise: None,
                },
            ),
            (
                AssetClass::EquityOption,
                AssetCaps {
                    order_types: set(&[O::Market, O::Limit, O::Stop, O::StopLimit]), // [unverified]
                    tifs: set(&[T::Day, T::Gtc, T::Ioc, T::Fok, T::Gtd]),            // [unverified]
                    fractional_qty: false,
                    shorting: true,
                    hours: Hours::Exchange { extended: false },
                    max_legs: Some(6), // [unverified] BAG combos; combo page 404'd
                    tick: dec!(0.01),
                    lot: dec!(1),
                    exercise: Some(ExerciseStyle::American),
                },
            ),
        ],
        account_model: AccountModel::Netting,
        // [docs] ids start at nextValidId and only increase.
        client_ids: ClientIdRules::VenueIntegerWithRef { ref_max_len: 64 }, // [unverified] orderRef length
        rate_limit: RateLimit {
            requests: 50,
            per_secs: 1,
        }, // [unverified] TWS pacing
        replace_supported: true, // TWS modifies by re-placing the same order id
    }
}

/// Kraken spot. No equities or options: the profile proves crypto-only
/// venues fit, with maker/taker fees and per-pair tick and lot rules.
pub fn kraken() -> VenueCapabilities {
    VenueCapabilities {
        name: "kraken",
        assets: vec![(
            AssetClass::Crypto,
            AssetCaps {
                // [docs] also take-profit(-limit), trailing-stop-limit, iceberg,
                // settle-position, which the neutral OrderType does not model yet.
                order_types: set(&[O::Market, O::Limit, O::Stop, O::StopLimit, O::TrailingStop]),
                tifs: set(&[T::Gtc, T::Ioc, T::Gtd, T::Fok]), // [docs]
                fractional_qty: true,
                shorting: false, // spot; margin shorting is a separate product
                hours: Hours::AlwaysOpen,
                max_legs: None,
                tick: dec!(0), // [docs] per pair: AssetPairs.tick_size
                lot: dec!(0),  // [docs] per pair: lot_decimals, ordermin, costmin
                exercise: None,
            },
        )],
        account_model: AccountModel::Netting,
        // [docs] cl_ord_id: a UUID, or free text up to 18 chars. Too short for
        // `{strategy}-{uuid}`, so the adapter must map ids, like IBKR.
        client_ids: ClientIdRules::FreeText {
            max_len: 18,
            fresh_on_replace: true,
        },
        // [docs] counter/decay per pair; Starter tier: threshold 60, decays 1/s.
        rate_limit: RateLimit {
            requests: 60,
            per_secs: 60,
        },
        replace_supported: true, // [unverified] AmendOrder / EditOrder
    }
}
