//! The core types' small API, each pinned: predicates over every variant,
//! accessors, conversions, error texts, feeds and the ledger's edge cases.

use std::sync::Arc;

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use stratwright_core::{
    AccountEvent, AccountId, Adjustment, AssetClass, BadClientOrderId, ChainRequest, ClientOrderId,
    ConfigChange, CorporateAction, CustomEvent, Event, EventKind, Feed, Fill, Instrument,
    InstrumentId, Instruments, Ledger, MissingMark, Money, OccError, Order, OrderIntent, OrderKind,
    OrderStatus, OrderType, OrderUpdate, PositionIntent, Price, Qty, Quote, RejectReason, Right,
    SessionEvent, SessionPhase, Side, SliceFeed, StrategyId, SymbolId, TimeInForce, Timestamp,
    UpdateOutcome, VecFeed, VenueOrderStatus, Violation, ledger::MultiplierMismatch,
    order::TransitionError,
};

const SPY: SymbolId = SymbolId(0);

fn t(s: i64) -> Timestamp {
    Timestamp::from_secs(1_700_000_000 + s)
}

fn put(underlying: &str, expiry: (i16, i8, i8), strike: Decimal) -> InstrumentId {
    InstrumentId::EquityOption {
        underlying: underlying.into(),
        expiry: jiff::civil::date(expiry.0, expiry.1, expiry.2),
        right: Right::Put,
        strike: Price(strike),
    }
}

#[test]
fn a_chain_request_matches_on_every_bound_inclusively() {
    let req = ChainRequest {
        underlying: "SPY".into(),
        expiry_from: jiff::civil::date(2027, 1, 1),
        expiry_to: jiff::civil::date(2027, 1, 31),
        right: Some(Right::Put),
        strike_min: Some(Price(dec!(600))),
        strike_max: Some(Price(dec!(610))),
    };
    let ok = put("SPY", (2027, 1, 15), dec!(605));
    assert!(req.matches(&ok));
    // Each bound, at it and just past it.
    assert!(req.matches(&put("SPY", (2027, 1, 1), dec!(605))));
    assert!(req.matches(&put("SPY", (2027, 1, 31), dec!(605))));
    assert!(!req.matches(&put("SPY", (2026, 12, 31), dec!(605))));
    assert!(!req.matches(&put("SPY", (2027, 2, 1), dec!(605))));
    assert!(req.matches(&put("SPY", (2027, 1, 15), dec!(600))));
    assert!(req.matches(&put("SPY", (2027, 1, 15), dec!(610))));
    assert!(!req.matches(&put("SPY", (2027, 1, 15), dec!(599.5))));
    assert!(!req.matches(&put("SPY", (2027, 1, 15), dec!(610.5))));
    // Another underlying, the other right, not an option.
    assert!(!req.matches(&put("QQQ", (2027, 1, 15), dec!(605))));
    let InstrumentId::EquityOption {
        underlying,
        expiry,
        strike,
        ..
    } = ok.clone()
    else {
        unreachable!()
    };
    let call = InstrumentId::EquityOption {
        underlying,
        expiry,
        right: Right::Call,
        strike,
    };
    assert!(!req.matches(&call));
    assert!(!req.matches(&InstrumentId::equity("SPY")));
    // Open bounds take everything else.
    let any = ChainRequest {
        right: None,
        strike_min: None,
        strike_max: None,
        ..req
    };
    assert!(any.matches(&call));
    assert!(any.matches(&put("SPY", (2027, 1, 15), dec!(1))));
}

#[test]
fn config_lines_skip_blanks_and_comments_and_name_a_bad_line() {
    let c = |text: &str| ConfigChange {
        target: None,
        text: text.into(),
    };
    assert_eq!(
        c("  a = 1 \n\n# note\n   # indented note\nb=two=2\n").pairs(),
        Ok(vec![("a", "1"), ("b", "two=2")])
    );
    assert_eq!(c("").pairs(), Ok(vec![]));
    assert_eq!(
        c("a=1\nnonsense\n").pairs(),
        Err("not key=value: nonsense".into())
    );
}

#[test]
fn venue_statuses_that_are_working() {
    use VenueOrderStatus as V;
    for s in [V::PendingNew, V::New, V::Accepted, V::PartiallyFilled] {
        assert!(s.is_working(), "{s:?}");
    }
    for s in [
        V::PendingCancel,
        V::PendingReplace,
        V::Filled,
        V::Canceled,
        V::Expired,
        V::Rejected,
        V::Replaced,
        V::DoneForDay,
        V::Other("held".into()),
    ] {
        assert!(!s.is_working(), "{s:?}");
    }
}

#[test]
fn order_statuses_that_are_open() {
    use OrderStatus as S;
    for s in [
        S::PendingNew,
        S::Accepted,
        S::PartiallyFilled,
        S::PendingCancel,
        S::PendingReplace,
    ] {
        assert!(s.is_open() && !s.is_terminal(), "{s:?}");
    }
    for s in [S::Filled, S::Canceled, S::Rejected, S::Expired, S::Replaced] {
        assert!(!s.is_open() && s.is_terminal(), "{s:?}");
    }
}

#[test]
fn position_intents_say_their_side_and_whether_they_close() {
    use PositionIntent as P;
    assert!(P::BuyToClose.is_close() && P::SellToClose.is_close());
    assert!(!P::BuyToOpen.is_close() && !P::SellToOpen.is_close());
    let buy = OrderIntent {
        sym: SPY,
        side: Side::Buy,
        qty: Qty(dec!(1)),
        kind: OrderKind::Market,
        tif: TimeInForce::Day,
        extended_hours: false,
        position_intent: None,
    };
    assert!(!buy.is_close());
    let close = buy.with_position_intent(P::SellToClose);
    assert_eq!(
        (close.side, close.position_intent),
        (Side::Sell, Some(P::SellToClose))
    );
    assert!(close.is_close());
    let open = buy.with_position_intent(P::BuyToOpen);
    assert_eq!(open.side, Side::Buy);
    assert!(!open.is_close());
}

#[test]
fn order_kinds_give_their_prices() {
    let (l, s) = (Price(dec!(10)), Price(dec!(9)));
    assert_eq!(OrderKind::Market.stop(), None);
    assert_eq!(OrderKind::Limit { limit: l }.stop(), None);
    assert_eq!(OrderKind::Stop { stop: s }.stop(), Some(s));
    assert_eq!(OrderKind::StopLimit { stop: s, limit: l }.stop(), Some(s));
    assert_eq!(OrderKind::StopLimit { stop: s, limit: l }.limit(), Some(l));
}

#[test]
fn an_orders_accessors_follow_its_reports() {
    let intent = OrderIntent {
        sym: SPY,
        side: Side::Buy,
        qty: Qty(dec!(10)),
        kind: OrderKind::Limit {
            limit: Price(dec!(100)),
        },
        tif: TimeInForce::Day,
        extended_hours: false,
        position_intent: None,
    };
    let cid = ClientOrderId::from_random_bits(1);
    let mut o = Order::new(cid, StrategyId(0), AccountId(0), intent, t(0));
    assert_eq!((o.remaining(), o.updated()), (Qty(dec!(10)), t(0)));
    o.apply(&OrderUpdate::Accepted, t(1));
    let fill = |cum, avg| OrderUpdate::Fill {
        cum_qty: Qty(cum),
        avg_px: Price(avg),
        cum_fee: Money::ZERO,
    };
    let UpdateOutcome::Applied {
        fill: Some(delta), ..
    } = o.apply(&fill(dec!(4), dec!(99)), t(2))
    else {
        panic!()
    };
    assert_eq!(delta.px(), Price(dec!(99)));
    assert_eq!((o.remaining(), o.updated()), (Qty(dec!(6)), t(2)));
    // A second fill at a new average: its own price is implied.
    let UpdateOutcome::Applied {
        fill: Some(delta), ..
    } = o.apply(&fill(dec!(6), dec!(100)), t(3))
    else {
        panic!()
    };
    assert_eq!((delta.qty, delta.px()), (Qty(dec!(2)), Price(dec!(102))));
    // The whole quantity is a fill, not an overfill.
    assert!(matches!(
        o.apply(&fill(dec!(10), dec!(100)), t(4)),
        UpdateOutcome::Applied {
            to: OrderStatus::Filled,
            ..
        }
    ));
    assert_eq!(o.remaining(), Qty::ZERO);
    assert!(!o.had_late_fill());
    assert_eq!(o.replaced_by(), None);

    // Replaced, then a late fill.
    let mut o = Order::new(cid, StrategyId(0), AccountId(0), intent, t(0));
    o.apply(&OrderUpdate::Accepted, t(1));
    o.request_replace(t(2)).unwrap();
    let new_cid = ClientOrderId::from_random_bits(2);
    o.apply(&OrderUpdate::Replaced { new_cid }, t(3));
    assert_eq!(o.replaced_by(), Some(new_cid));
    assert!(matches!(
        o.apply(&fill(dec!(1), dec!(100)), t(4)),
        UpdateOutcome::LateFill(_)
    ));
    assert!(o.had_late_fill());
    assert_eq!(o.updated(), t(4));
}

#[test]
fn error_and_reason_texts() {
    let cases: Vec<(String, &str)> = vec![
        (
            Violation::AssetClassNotTraded(AssetClass::Crypto).to_string(),
            "venue does not trade Crypto",
        ),
        (
            Violation::OrderType(OrderType::Stop).to_string(),
            "venue does not accept Stop orders for this asset class",
        ),
        (
            Violation::TimeInForce(TimeInForce::Gtc).to_string(),
            "venue does not accept time in force Gtc for this asset class",
        ),
        (
            Violation::NonPositiveQty.to_string(),
            "quantity must be positive",
        ),
        (
            Violation::FractionalQty.to_string(),
            "fractional quantity not allowed",
        ),
        (
            Violation::NotOnLot { lot: dec!(100) }.to_string(),
            "quantity is not a multiple of the lot size 100",
        ),
        (
            Violation::NotOnTick { tick: dec!(0.01) }.to_string(),
            "price is not a multiple of the tick size 0.01",
        ),
        (
            Violation::NonPositivePrice.to_string(),
            "order prices must be positive",
        ),
        (
            Violation::ExtendedHours.to_string(),
            "extended hours not available for this asset class",
        ),
        (BadClientOrderId.to_string(), "not a hyphenated UUID"),
        (OccError::TooShort.to_string(), "shorter than an OCC symbol"),
        (OccError::NotAscii.to_string(), "not ASCII"),
        (OccError::EmptyUnderlying.to_string(), "no underlying"),
        (OccError::BadDate.to_string(), "invalid expiry date"),
        (OccError::BadRight.to_string(), "right is not P or C"),
        (OccError::BadStrike.to_string(), "strike is not 8 digits"),
        (
            MissingMark(SymbolId(3)).to_string(),
            "no mark price for symbol 3",
        ),
        (
            MultiplierMismatch {
                sym: SymbolId(2),
                position: 100,
                fill: 1,
            }
            .to_string(),
            "fill multiplier 1 differs from position multiplier 100 on symbol 2",
        ),
        (RejectReason::Risk("cap".into()).to_string(), "risk: cap"),
        (
            RejectReason::InsufficientBuyingPower.to_string(),
            "insufficient buying power",
        ),
        (RejectReason::MarketClosed.to_string(), "market closed"),
        (RejectReason::RateLimited.to_string(), "rate limited"),
        (
            RejectReason::DuplicateClientId.to_string(),
            "duplicate client order id",
        ),
        (
            RejectReason::Unsupported("combo".into()).to_string(),
            "unsupported: combo",
        ),
        (
            RejectReason::Other("venue said no".into()).to_string(),
            "venue said no",
        ),
        (
            TransitionError {
                status: OrderStatus::Filled,
                action: "cancel",
            }
            .to_string(),
            "cannot cancel an order that is Filled",
        ),
    ];
    for (got, want) in cases {
        assert_eq!(got, want);
    }
    let custom = CustomEvent {
        from: StrategyId(4),
        topic: 7,
        payload: Arc::new("secret"),
    };
    let dbg = format!("{custom:?}");
    assert!(
        dbg.starts_with("CustomEvent") && dbg.contains("topic: 7") && !dbg.contains("secret"),
        "{dbg}"
    );
}

#[test]
fn ids_give_back_their_bits() {
    let id = ClientOrderId::from_random_bits(u128::MAX);
    // Version 4 and the RFC 4122 variant forced, every other bit kept.
    let want = (!(0xF << 76) & !(0b11 << 62)) | (0x4 << 76) | (0b10 << 62);
    assert_eq!(id.as_u128(), want);
    assert_eq!(
        ClientOrderId::from_random_bits(0).as_u128(),
        (0x4 << 76) | (0b10 << 62)
    );
    let parsed: ClientOrderId = id.to_string().parse().unwrap();
    assert_eq!(parsed, id);
}

#[test]
fn occ_symbols_need_a_whole_tenth_of_a_cent_strike_in_range() {
    let p = |strike| put("SPY", (2027, 1, 15), strike);
    assert_eq!(
        p(dec!(605.5)).to_occ().as_deref(),
        Some("SPY270115P00605500")
    );
    assert_eq!(
        p(dec!(99999.999)).to_occ().as_deref(),
        Some("SPY270115P99999999")
    );
    assert_eq!(p(dec!(0.0005)).to_occ(), None, "a fraction of a tenth");
    assert_eq!(p(dec!(-1)).to_occ(), None, "negative");
    assert_eq!(p(dec!(100000)).to_occ(), None, "nine digits");
}

#[test]
fn instruments_convert_look_up_and_iterate() {
    let spy = Instrument::with_defaults(InstrumentId::equity("SPY"));
    let btc = Instrument::with_defaults(InstrumentId::crypto("BTC", "USD"));
    let mut reg = Instruments::new();
    assert!(reg.is_empty());
    reg.intern(spy.clone());
    assert!(!reg.is_empty());
    let reg = Instruments::from(vec![spy.clone(), btc.clone(), spy.clone()]);
    assert_eq!(reg.len(), 2, "a repeat keeps its first entry");
    assert_eq!(reg.lookup(&btc.id), Some(SymbolId(1)));
    assert_eq!(reg.lookup(&InstrumentId::equity("QQQ")), None);
    let ids: Vec<(SymbolId, InstrumentId)> = reg.iter().map(|(s, i)| (s, i.id.clone())).collect();
    assert_eq!(
        ids,
        [(SymbolId(0), spy.id.clone()), (SymbolId(1), btc.id.clone())]
    );
    let back: Vec<Instrument> = reg.into();
    assert_eq!(back, [spy, btc]);
}

#[test]
fn a_ledger_flips_splits_and_ignores_a_zero_split() {
    let mut l = Ledger::new(Money(dec!(10000)));
    assert_eq!(l.initial_cash(), Money(dec!(10000)));
    let buy = Fill::at_price(
        SPY,
        Side::Buy,
        Qty(dec!(10)),
        Price(dec!(100)),
        Money::ZERO,
        1,
    );
    l.apply(&buy).unwrap();
    // Sell 15 at 110: 10 close (10 realized each), 5 open short at 110.
    let sell = Fill::at_price(
        SPY,
        Side::Sell,
        Qty(dec!(15)),
        Price(dec!(110)),
        Money::ZERO,
        1,
    );
    l.apply(&sell).unwrap();
    let p = l.position(SPY).unwrap();
    assert_eq!(
        (p.qty, p.avg_cost, p.realized),
        (Qty(dec!(-5)), Price(dec!(110)), Money(dec!(100)))
    );
    assert_eq!(l.realized(), Money(dec!(100)));
    let all: Vec<SymbolId> = l.positions().map(|(s, _)| s).collect();
    assert_eq!(all, [SPY]);

    // 3-for-2: the short of 5 becomes 7.5 at 2/3 the cost.
    let split = |from, to| AccountEvent::Split { sym: SPY, from, to };
    l.apply_account(&split(2, 3)).unwrap();
    let p = l.position(SPY).unwrap();
    assert_eq!(p.qty, Qty(dec!(-7.5)));
    assert_eq!(p.avg_cost.0.round_dp(10), dec!(73.3333333333));
    // A split with a zero side is ignored.
    l.apply_account(&split(0, 3)).unwrap();
    l.apply_account(&split(2, 0)).unwrap();
    assert_eq!(l.position(SPY).unwrap().qty, Qty(dec!(-7.5)));

    // An option's profit is per contract: 100 shares each.
    let opt = SymbolId(1);
    let mut l = Ledger::new(Money(dec!(10000)));
    let at = |side, px| Fill::at_price(opt, side, Qty(dec!(2)), Price(px), Money::ZERO, 100);
    l.apply(&at(Side::Buy, dec!(1.5))).unwrap();
    l.apply(&at(Side::Sell, dec!(2))).unwrap();
    assert_eq!(l.realized(), Money(dec!(100)), "0.5 × 2 × 100");
    assert_eq!(l.cash(), Money(dec!(10100)));
}

#[test]
fn feeds_peek_take_and_say_their_span() {
    let ev = |s, phase| Event::new(t(s), EventKind::Session(SessionEvent::new(phase)));
    let events = vec![ev(2, SessionPhase::Close), ev(1, SessionPhase::Open)];
    let mut f = VecFeed::new(events.clone());
    assert!(!f.is_empty());
    assert_eq!(f.span(), Some((t(1), t(2))));
    assert_eq!(f.peek().map(|e| e.ts), Some(t(1)));
    assert_eq!(f.next().map(|e| e.ts), Some(t(1)));
    assert_eq!(f.next().map(|e| e.ts), Some(t(2)));
    assert!(f.next().is_none() && f.is_empty());
    assert_eq!(VecFeed::new(vec![]).span(), None);

    let mut boxed: Box<dyn Feed> = Box::new(VecFeed::new(events.clone()));
    assert_eq!(boxed.peek().map(|e| e.ts), Some(t(1)));
    assert_eq!(boxed.next().map(|e| e.ts), Some(t(1)));
    assert_eq!(boxed.next().map(|e| e.ts), Some(t(2)));
    assert!(boxed.next().is_none());

    let sorted: Arc<[Event]> = VecFeed::new(events).into_events().into();
    assert!(!SliceFeed::all(sorted.clone()).is_empty());
    assert!(SliceFeed::window(sorted, t(3), t(9)).is_empty());
}

#[test]
fn adjustments_quotes_and_market_numbers() {
    for a in [Adjustment::Raw, Adjustment::Split, Adjustment::All] {
        assert_eq!(a.as_str().parse::<Adjustment>(), Ok(a));
    }
    assert_eq!(
        (
            Adjustment::Raw.as_str(),
            Adjustment::Split.as_str(),
            Adjustment::All.as_str()
        ),
        ("raw", "split", "all")
    );
    assert!("dividends".parse::<Adjustment>().is_err());

    let q = |bid, ask| Quote {
        sym: SPY,
        bid,
        ask,
        bid_size: 1.0,
        ask_size: 1.0,
    };
    assert!(q(1.0, 1.1).is_two_sided());
    assert!(q(1.0, 1.0).is_two_sided(), "locked is not crossed");
    assert!(!q(0.0, 1.1).is_two_sided(), "no bid");
    assert!(!q(1.0, 0.0).is_two_sided(), "no ask");
    assert!(!q(1.2, 1.1).is_two_sided(), "crossed");

    assert_eq!(Qty::from_f64(0.0), Some(Qty::ZERO));
    assert_eq!(Qty::from_f64(1.5), Some(Qty(dec!(1.5))));
    assert_eq!(Qty::from_f64(-1.0), None);
    assert_eq!(Qty::from_f64(f64::NAN), None);
    assert_eq!(Price::from_f64(1.25), Some(Price(dec!(1.25))));
    assert_eq!(Price::from_f64(0.0), None);
    assert_eq!(Price::from_f64(-1.0), None);
    assert_eq!(Price::from_f64(f64::INFINITY), None);
}

#[test]
fn a_corporate_action_names_its_symbol() {
    let s = SymbolId(5);
    assert_eq!(
        CorporateAction::Split {
            sym: s,
            from: 1,
            to: 2
        }
        .sym(),
        s
    );
    assert_eq!(
        CorporateAction::CashDividend {
            sym: s,
            per_share: dec!(0.5)
        }
        .sym(),
        s
    );
}
