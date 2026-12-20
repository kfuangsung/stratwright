//! `adopt::plan`: which of the venue's positions the `[[adopt]]` rules hand
//! to which strategy, and every reason to refuse instead.

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use stratwright_core::{
    AccountOrder, AccountPosition, AccountSnapshot, Instrument, InstrumentId, Instruments, Money,
    Price, Qty, Side, UnmodelledEntry, UnmodelledKind, VenueOrderStatus,
};
use stratwright_live::adopt::{AdoptRule, plan};

/// Short puts and long shares to the seller, long puts to the hedge, all
/// on SPY.
fn rules() -> Vec<AdoptRule> {
    toml::from_str::<Rules>(
        r#"
[[adopt]]
root = "SPY"
asset = "option"
direction = "short"
right = "put"
strategy = "seller"

[[adopt]]
root = "SPY"
asset = "option"
direction = "long"
right = "put"
strategy = "hedge"

[[adopt]]
root = "SPY"
asset = "equity"
direction = "long"
strategy = "seller"
"#,
    )
    .unwrap()
    .adopt
}

#[derive(serde::Deserialize)]
struct Rules {
    adopt: Vec<AdoptRule>,
}

fn names() -> Vec<String> {
    vec!["seller".into(), "hedge".into()]
}

fn position(
    id: InstrumentId,
    qty: Decimal,
    avg: Decimal,
    mark: Decimal,
    mult: u32,
) -> AccountPosition {
    AccountPosition {
        id,
        sym: None,
        qty: Qty(qty),
        qty_available: Some(Qty(qty)),
        avg_entry_price: Some(Price(avg)),
        current_price: Some(Price(mark)),
        market_value: Some(Money(qty * mark * Decimal::from(mult))),
        unrealized_pl: None,
        unrealized_plpc: None,
    }
}

fn occ(s: &str) -> InstrumentId {
    InstrumentId::parse_occ(s).unwrap()
}

fn account(positions: Vec<AccountPosition>) -> AccountSnapshot {
    AccountSnapshot {
        as_of: None,
        cash: Some(Money(dec!(50000))),
        equity: None,
        last_equity: None,
        buying_power: None,
        options_buying_power: None,
        maintenance_margin: None,
        positions,
        orders: vec![],
        unmodelled: vec![],
    }
}

/// The book another program left: a short put, a long put, shares, and
/// positions on other roots.
fn book() -> AccountSnapshot {
    account(vec![
        position(
            occ("SPY270115P00500000"),
            dec!(-2),
            dec!(4.2),
            dec!(3.9),
            100,
        ),
        position(
            occ("SPY270115P00400000"),
            dec!(1),
            dec!(1.5),
            dec!(1.1),
            100,
        ),
        position(
            InstrumentId::equity("SPY"),
            dec!(100),
            dec!(480),
            dec!(495),
            1,
        ),
        position(
            InstrumentId::equity("QQQ"),
            dec!(-5),
            dec!(400),
            dec!(410),
            1,
        ),
        position(occ("QQQ270115C00500000"), dec!(-1), dec!(2), dec!(2), 100),
        position(
            InstrumentId::crypto("BTC", "USD"),
            dec!(0.1),
            dec!(90000),
            dec!(95000),
            1,
        ),
    ])
}

fn refused(rules: &[AdoptRule], a: &AccountSnapshot) -> Vec<String> {
    plan(rules, a, &Instruments::new(), &names()).unwrap_err()
}

#[test]
fn each_position_on_a_rules_root_goes_to_the_strategy_its_rule_names() {
    let got = plan(&rules(), &book(), &Instruments::new(), &names()).unwrap();
    let summary: Vec<(String, &str, Decimal, Decimal, u32)> = got
        .iter()
        .map(|a| {
            (
                a.instrument.id.to_string(),
                a.strategy.as_str(),
                a.qty.0,
                a.avg_cost.0,
                a.instrument.multiplier,
            )
        })
        .collect();
    assert_eq!(
        summary,
        vec![
            (
                "SPY270115P00500000".into(),
                "seller",
                dec!(-2),
                dec!(4.2),
                100
            ),
            (
                "SPY270115P00400000".into(),
                "hedge",
                dec!(1),
                dec!(1.5),
                100
            ),
            ("SPY".into(), "seller", dec!(100), dec!(480), 1),
        ],
        "other roots and crypto are another program's"
    );
    // An instrument the engine knows keeps its facts (its tick).
    let mut known = Instruments::new();
    let mut spy = Instrument::with_defaults(InstrumentId::equity("SPY"));
    spy.tick = Price(dec!(0.01));
    known.intern(spy.clone());
    let got = plan(&rules(), &book(), &known, &names()).unwrap();
    assert_eq!(got[2].instrument, spy);
    // No rules, nothing in scope.
    assert_eq!(plan(&[], &book(), &known, &names()), Ok(vec![]));
}

#[test]
fn a_position_on_a_rules_root_that_no_rule_or_two_rules_match_refuses() {
    let mut a = book();
    a.positions.push(position(
        occ("SPY270115C00550000"),
        dec!(-1),
        dec!(3),
        dec!(3),
        100,
    ));
    assert_eq!(
        refused(&rules(), &a),
        vec!["SPY270115C00550000 short 1: no rule matches"]
    );
    let mut overlapping = rules();
    overlapping.push(AdoptRule {
        right: None,
        ..overlapping[0].clone()
    });
    assert_eq!(
        refused(&overlapping, &book()),
        vec!["SPY270115P00500000 short 2: rules 1, 4 all match"]
    );
}

#[test]
fn a_rule_must_name_exactly_one_strategy_and_an_equity_rule_no_right() {
    let mut bad = rules();
    bad[1].strategy = "nobody".into();
    bad[2].right = Some(stratwright_live::adopt::OptionRight::Call);
    let got = plan(
        &bad,
        &account(vec![]),
        &Instruments::new(),
        &["seller".into(), "seller".into()],
    )
    .unwrap_err();
    assert_eq!(
        got,
        vec![
            r#"rule 1: 2 strategies are named "seller""#,
            r#"rule 2: no strategy is named "nobody""#,
            "rule 3: an equity rule cannot name a right",
            r#"rule 3: 2 strategies are named "seller""#,
        ]
    );
}

#[test]
fn open_orders_and_unreadable_entries_on_a_rules_root_refuse_and_every_problem_is_listed() {
    let order = |id: InstrumentId, venue_id: &str| AccountOrder {
        venue_id: venue_id.into(),
        client_id: "old-program-1".into(),
        cid: None,
        id,
        sym: None,
        side: Side::Buy,
        position_intent: None,
        qty: Some(Qty(dec!(2))),
        filled_qty: Qty(dec!(1)),
        limit_price: Some(Price(dec!(3.5))),
        status: VenueOrderStatus::PartiallyFilled,
    };
    let entry = |symbol: &str| UnmodelledEntry {
        kind: UnmodelledKind::Position,
        symbol: symbol.into(),
        asset_class: Some("unknown".into()),
        qty: Some(dec!(1)),
        side: Some(Side::Buy),
        reason: "unknown asset class".into(),
    };
    let mut a = book();
    a.orders = vec![
        order(occ("SPY270115P00500000"), "v-1"),
        order(InstrumentId::equity("QQQ"), "v-2"),
    ];
    a.unmodelled = vec![entry("SPY270115X00500000"), entry("SPYG"), entry("QQQ")];
    a.positions[0].avg_entry_price = None;
    a.positions[1].market_value = Some(Money(dec!(11)));
    assert_eq!(
        refused(&rules(), &a),
        vec![
            "SPY270115P00500000 short 2: the venue gives no average entry price",
            "SPY270115P00400000 long 1: the venue's value implies 10 a contract, not 100; adopt it by hand",
            "open order v-1 (old-program-1): SPY270115P00500000 Buy 2, filled 1, limit 3.5; cancel it first",
            "Position SPY270115X00500000 on SPY not read (unknown asset class): no rule can be checked against it",
        ]
    );
    // Without a mark or a value there is nothing to check the multiplier by.
    let mut b = book();
    b.positions[1].market_value = None;
    assert!(plan(&rules(), &b, &Instruments::new(), &names()).is_ok());
    // Half a unit either way is rounding (1.1 a contract at 100.5 units);
    // past it, the venue counts contracts some other way.
    b.positions[1].market_value = Some(Money(dec!(110.55)));
    assert!(plan(&rules(), &b, &Instruments::new(), &names()).is_ok());
    b.positions[1].market_value = Some(Money(dec!(109.45)));
    assert!(plan(&rules(), &b, &Instruments::new(), &names()).is_ok());
    b.positions[1].market_value = Some(Money(dec!(110.56)));
    assert_eq!(
        refused(&rules(), &b),
        vec![
            "SPY270115P00400000 long 1: the venue's value implies 100.51 a contract, not 100; adopt it by hand"
        ]
    );
}

#[test]
fn rules_read_from_toml_strictly() {
    let bad = |text: &str| toml::from_str::<Rules>(text).is_err();
    assert!(bad(
        "[[adopt]]\nroot = \"SPY\"\nasset = \"future\"\ndirection = \"long\"\nstrategy = \"s\""
    ));
    assert!(bad(
        "[[adopt]]\nroot = \"SPY\"\nasset = \"option\"\ndirection = \"up\"\nstrategy = \"s\""
    ));
    assert!(bad(
        "[[adopt]]\nroot = \"SPY\"\nasset = \"option\"\ndirection = \"long\"\nstrategy = \"s\"\nqty = 1"
    ));
    assert!(bad(
        "[[adopt]]\nroot = \"SPY\"\nasset = \"option\"\ndirection = \"long\""
    ));
    assert!(!bad(
        "[[adopt]]\nroot = \"SPY\"\nasset = \"option\"\ndirection = \"long\"\nright = \"call\"\nstrategy = \"s\""
    ));
}
