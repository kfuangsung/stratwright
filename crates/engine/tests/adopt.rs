//! `Engine::adopt`: a position the venue already holds, booked for one
//! strategy before the engine starts.

use std::sync::{Arc, Mutex};

use rust_decimal_macros::dec;
use stratwright_core::{
    Adoption, Command, Instrument, InstrumentId, Instruments, Money, Price, Qty, SymbolId,
    Timestamp, VenueCapabilities,
};
use stratwright_engine::{Ctx, Engine, EngineConfig, EngineError, Strategy};

/// What a strategy saw held.
type Seen = Arc<Mutex<Vec<(SymbolId, Qty)>>>;

/// Records what the account's book holds when it starts.
struct Looker {
    name: &'static str,
    seen: Seen,
}

impl Strategy for Looker {
    fn name(&self) -> &str {
        self.name
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        let held: Vec<(SymbolId, Qty)> = ctx
            .portfolio()
            .positions()
            .map(|(s, p)| (s, p.qty))
            .collect();
        *self.seen.lock().unwrap() = held;
    }
    fn on_event(&mut self, _: &stratwright_core::Event, _: &mut Ctx<'_>) {}
}

fn engine(names: &[&'static str]) -> (Engine, Vec<Seen>) {
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    let mut e = Engine::new(
        EngineConfig::new(VenueCapabilities::permissive(), Money(dec!(10000))),
        inst,
    );
    let mut seen = vec![];
    for n in names {
        let s = Arc::new(Mutex::new(vec![]));
        e.add_strategy(Box::new(Looker {
            name: n,
            seen: s.clone(),
        }))
        .unwrap();
        seen.push(s);
    }
    (e, seen)
}

fn put() -> Instrument {
    Instrument::with_defaults(InstrumentId::parse_occ("SPY270115P00500000").unwrap())
}

fn adoption(strategy: &str, instrument: Instrument, qty: Qty, avg: Price) -> Adoption {
    Adoption {
        strategy: strategy.into(),
        instrument,
        qty,
        avg_cost: avg,
    }
}

#[test]
fn an_adopted_position_is_in_the_books_from_on_start_and_cash_does_not_move() {
    let (mut e, seen) = engine(&["seller", "hedge"]);
    let spy = adoption(
        "seller",
        Instrument::with_defaults(InstrumentId::equity("SPY")),
        Qty(dec!(100)),
        Price(dec!(480)),
    );
    // A known instrument: nothing to register.
    assert_eq!(e.adopt(&spy).unwrap(), vec![]);
    // A new contract is registered, and the venue told.
    let short = adoption("seller", put(), Qty(dec!(-2)), Price(dec!(4.2)));
    let cmds = e.adopt(&short).unwrap();
    let contract = SymbolId(1);
    assert_eq!(
        cmds,
        vec![Command::Register {
            sym: contract,
            instrument: put()
        }]
    );
    // The hedge's contract: another strike (a venue reports one net
    // position a contract).
    let lower = Instrument::with_defaults(InstrumentId::parse_occ("SPY270115P00400000").unwrap());
    let long = adoption("hedge", lower, Qty(dec!(1)), Price(dec!(1.5)));
    assert_eq!(e.adopt(&long).unwrap().len(), 1);
    let hedged = SymbolId(2);

    // The account holds the net; each strategy its own.
    assert_eq!(e.ledger().qty(SymbolId(0)), Qty(dec!(100)));
    assert_eq!(e.ledger().qty(contract), Qty(dec!(-2)));
    assert_eq!(e.ledger().qty(hedged), Qty(dec!(1)));
    assert_eq!(e.ledger().cash(), Money(dec!(10000)));
    let seller = stratwright_core::StrategyId(0);
    let hedge = stratwright_core::StrategyId(1);
    assert_eq!(
        e.strategy_ledger(seller).unwrap().qty(contract),
        Qty(dec!(-2))
    );
    assert_eq!(
        e.strategy_ledger(seller)
            .unwrap()
            .position(contract)
            .unwrap()
            .avg_cost,
        Price(dec!(4.2))
    );
    assert_eq!(e.strategy_ledger(hedge).unwrap().qty(hedged), Qty(dec!(1)));
    assert_eq!(e.strategy_ledger(hedge).unwrap().qty(contract), Qty::ZERO);
    assert_eq!(e.instruments().get(contract).unwrap().multiplier, 100);

    // Every strategy sees the account's book from its first callback.
    e.start(Timestamp::from_secs(1_790_000_000)).unwrap();
    let all = vec![
        (SymbolId(0), Qty(dec!(100))),
        (contract, Qty(dec!(-2))),
        (hedged, Qty(dec!(1))),
    ];
    assert_eq!(*seen[0].lock().unwrap(), all);
    assert_eq!(*seen[1].lock().unwrap(), all);
}

#[test]
fn adopt_refuses_and_changes_nothing() {
    let (mut e, _) = engine(&["seller", "twin", "twin"]);
    let refused = |e: &mut Engine, a: &Adoption| -> String {
        let before = e.snapshot();
        let err = e.adopt(a).unwrap_err();
        assert_eq!(e.snapshot(), before, "{err}");
        match err {
            EngineError::Adoption(why) => why,
            other => panic!("{other:?}"),
        }
    };
    let ok = adoption("seller", put(), Qty(dec!(-1)), Price(dec!(4)));

    assert_eq!(
        refused(
            &mut e,
            &adoption("nobody", put(), Qty(dec!(1)), Price(dec!(4)))
        ),
        r#"no strategy is named "nobody""#
    );
    assert_eq!(
        refused(
            &mut e,
            &adoption("twin", put(), Qty(dec!(1)), Price(dec!(4)))
        ),
        r#"2 strategies are named "twin""#
    );
    let mut odd = put();
    odd.multiplier = 10;
    e.adopt(&ok).unwrap();
    assert_eq!(
        refused(
            &mut e,
            &adoption("seller", odd, Qty(dec!(-1)), Price(dec!(4)))
        ),
        "SPY270115P00500000 has multiplier 100, not 10"
    );
    assert_eq!(
        refused(
            &mut e,
            &adoption("seller", put(), Qty(dec!(1)), Price(dec!(4)))
        ),
        "SPY270115P00500000: -1 held on the other side"
    );
    // A new contract refused by the ledger is not registered either.
    let other = Instrument::with_defaults(InstrumentId::parse_occ("SPY270115C00600000").unwrap());
    assert_eq!(
        refused(
            &mut e,
            &adoption("seller", other, Qty::ZERO, Price(dec!(1)))
        ),
        "SPY270115C00600000: a zero quantity"
    );
    assert_eq!(e.instruments().len(), 2);

    e.start(Timestamp::from_secs(1_790_000_000)).unwrap();
    assert_eq!(refused(&mut e, &ok), "only before the engine first starts");
    e.stop(Timestamp::from_secs(1_790_000_001)).unwrap();
    assert_eq!(
        refused(&mut e, &ok),
        "only before the engine first starts",
        "nor after a session"
    );
    // Started at the earliest instant, the clock has not moved: still too late.
    let (mut e, _) = engine(&["seller"]);
    e.start(Timestamp::MIN).unwrap();
    assert_eq!(refused(&mut e, &ok), "only before the engine first starts");
}

/// The account's cash is set in place of the configured cash only before
/// anything is adopted or the engine starts; refused, it changes nothing.
#[test]
fn cash_is_set_only_on_a_fresh_engine() {
    let (mut e, _) = engine(&["seller"]);
    e.set_cash(Money(dec!(25000))).unwrap();
    assert_eq!(e.ledger().cash(), Money(dec!(25000)));
    assert_eq!(e.ledger().initial_cash(), Money(dec!(25000)));
    // Again, still fresh: the last one stands.
    e.set_cash(Money(dec!(-50))).unwrap();
    assert_eq!(e.ledger().cash(), Money(dec!(-50)));
    let refused = |e: &mut Engine| -> String {
        let before = e.snapshot();
        let err = e.set_cash(Money(dec!(1))).unwrap_err();
        assert_eq!(e.snapshot(), before, "{err}");
        match err {
            EngineError::Adoption(why) => why,
            other => panic!("{other:?}"),
        }
    };
    e.adopt(&adoption("seller", put(), Qty(dec!(-1)), Price(dec!(4))))
        .unwrap();
    assert_eq!(refused(&mut e), "cash is set before anything is adopted");
    assert_eq!(e.ledger().cash(), Money(dec!(-50)), "adopting moved none");

    let (mut e, _) = engine(&["seller"]);
    e.start(Timestamp::from_secs(1)).unwrap();
    assert_eq!(
        refused(&mut e),
        "cash is set only before the engine first starts"
    );
    // Stopped since: not started, but not fresh either.
    let (mut e, _) = engine(&["seller"]);
    e.start(Timestamp::from_secs(1)).unwrap();
    e.stop(Timestamp::from_secs(2)).unwrap();
    assert_eq!(
        refused(&mut e),
        "cash is set only before the engine first starts"
    );
}
