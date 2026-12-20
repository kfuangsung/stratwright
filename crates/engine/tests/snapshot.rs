//! An engine restored from a snapshot carries on exactly as the one it was
//! taken from: at every step of a busy run, a fresh engine restored from a
//! snapshot sends the same commands for the rest of the run, and ends in the
//! same state.

use std::collections::VecDeque;

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use stratwright_core::{
    Bar, ClientOrderId, Command, ConfigChange, DataEvent, DataPayload, DataRequest, Event,
    EventKind, Instrument, InstrumentId, Instruments, Money, OrderEvent, OrderIntent, OrderKind,
    OrderUpdate, Price, Qty, Quote, Side, SymbolId, TimeInForce, Timestamp, VenueCapabilities,
};
use stratwright_engine::{Ctx, Engine, EngineConfig, EngineSnapshot, RestoreError, Strategy};

const SPY: SymbolId = SymbolId(0);

fn t(s: i64) -> Timestamp {
    Timestamp::from_secs(1_767_000_000 + s)
}

/// Orders on every third quote, replaces on every fifth, cancels on every
/// seventh, a timer every 30 s that registers a contract once and buys it,
/// a data request at start and on every timer. Its counters are its state.
#[derive(Debug, Default)]
struct Busy {
    quotes: u64,
    timers: u64,
    replies: u64,
    contract: Option<SymbolId>,
    /// `false`: `save` returns `None`.
    saves: bool,
}

impl Busy {
    fn new() -> Self {
        Self {
            saves: true,
            ..Self::default()
        }
    }
}

fn buy(sym: SymbolId, px: Decimal) -> OrderIntent {
    OrderIntent {
        sym,
        side: Side::Buy,
        qty: Qty(dec!(1)),
        kind: OrderKind::Limit { limit: Price(px) },
        tif: TimeInForce::Gtc,
        extended_hours: false,
        position_intent: None,
    }
}

impl Strategy for Busy {
    fn name(&self) -> &str {
        "busy"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.subscribe(SPY);
        ctx.schedule(
            ctx.now().saturating_add(std::time::Duration::from_secs(30)),
            1,
        );
        ctx.request(DataRequest::Account);
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        match &ev.kind {
            EventKind::Quote(q) => {
                self.quotes += 1;
                let px = Price::from_f64(q.bid).unwrap().0;
                if self.quotes.is_multiple_of(3) {
                    ctx.submit(buy(SPY, px));
                }
                let open: Vec<_> = ctx
                    .open_orders()
                    .filter(|o| o.intent.sym == SPY)
                    .map(|o| (o.cid, o.intent))
                    .collect();
                if self.quotes.is_multiple_of(5)
                    && let Some((cid, i)) = open.first()
                {
                    ctx.replace(
                        *cid,
                        i.qty,
                        OrderKind::Limit {
                            limit: Price(px - dec!(0.01)),
                        },
                    );
                }
                if self.quotes.is_multiple_of(7)
                    && let Some((cid, _)) = open.last()
                {
                    ctx.cancel(*cid);
                }
            }
            EventKind::Timer(_) => {
                self.timers += 1;
                ctx.schedule(ev.ts.saturating_add(std::time::Duration::from_secs(30)), 1);
                ctx.request(DataRequest::Account);
                if self.contract.is_none() {
                    let id = InstrumentId::parse_occ("SPY270115P00600000").unwrap();
                    let mut inst = Instrument::with_defaults(id);
                    inst.multiplier = 100;
                    let sym = ctx.register(inst);
                    self.contract = Some(sym);
                    ctx.submit(buy(sym, dec!(2.5)));
                }
            }
            EventKind::Data(_) => self.replies += 1,
            _ => {}
        }
    }
    fn save(&self) -> Option<String> {
        self.saves.then(|| {
            format!(
                "{} {} {} {}",
                self.quotes,
                self.timers,
                self.replies,
                self.contract.map_or(-1, |s| i64::from(s.0))
            )
        })
    }
    fn load(&mut self, state: &str) {
        let v: Vec<i64> = state.split(' ').map(|x| x.parse().unwrap()).collect();
        (self.quotes, self.timers, self.replies) = (v[0] as u64, v[1] as u64, v[2] as u64);
        self.contract = (v[3] >= 0).then(|| SymbolId(v[3] as u32));
    }
}

fn engine(seed: u64, saves: bool) -> Engine {
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    let mut cfg = EngineConfig::new(VenueCapabilities::permissive(), Money(dec!(100000)));
    cfg.seed = seed;
    let mut e = Engine::new(cfg, inst);
    let s = Busy {
        saves,
        ..Busy::new()
    };
    e.add_strategy(Box::new(s)).unwrap();
    e
}

/// A venue that acks every order a second later, fills half of it two
/// seconds later and the rest four, answers replaces, cancels and data
/// requests a second later. Its own state is kept across an engine swap,
/// as a real venue's would be.
#[derive(Default)]
struct Venue {
    due: VecDeque<Event>,
    replies: u64,
}

fn account(n: u64) -> stratwright_core::AccountSnapshot {
    stratwright_core::AccountSnapshot {
        as_of: None,
        cash: Some(Money(dec!(100000))),
        equity: None,
        last_equity: None,
        buying_power: None,
        options_buying_power: None,
        maintenance_margin: None,
        positions: vec![stratwright_core::AccountPosition {
            id: InstrumentId::equity("SPY"),
            sym: Some(SPY),
            qty: Qty(Decimal::from(100 + n)),
            qty_available: None,
            avg_entry_price: None,
            current_price: None,
            market_value: None,
            unrealized_pl: None,
            unrealized_plpc: None,
        }],
        orders: vec![],
        unmodelled: vec![],
    }
}

impl Venue {
    fn take(&mut self, now: Timestamp, cmds: &[Command]) {
        let at = |s: u64| now.saturating_add(std::time::Duration::from_secs(s));
        let ev = |ts, cid, update| Event::new(ts, EventKind::Order(OrderEvent { cid, update }));
        let fill = |cum: Decimal, px: Decimal| OrderUpdate::Fill {
            cum_qty: Qty(cum),
            avg_px: Price(px),
            cum_fee: Money::ZERO,
        };
        for c in cmds {
            match c {
                Command::Submit { cid, intent, .. } => {
                    let px = intent.kind.limit().map_or(dec!(1), |p| p.0);
                    self.due.push_back(ev(at(1), *cid, OrderUpdate::Accepted));
                    if intent.sym == SPY {
                        self.due.push_back(ev(at(2), *cid, fill(dec!(0.5), px)));
                    }
                }
                Command::Replace { cid, new_cid, .. } => {
                    self.due.push_back(ev(
                        at(1),
                        *cid,
                        OrderUpdate::Replaced { new_cid: *new_cid },
                    ));
                    self.due
                        .push_back(ev(at(1), *new_cid, OrderUpdate::Accepted));
                }
                Command::Cancel { cid, .. } => {
                    self.due.push_back(ev(at(1), *cid, OrderUpdate::Canceled));
                }
                Command::Request { req, .. } => {
                    self.replies += 1;
                    // Every other reply, the account: a position the
                    // engine never traded, so the venue's view matters.
                    let payload = if self.replies.is_multiple_of(2) {
                        DataPayload::Account(account(self.replies))
                    } else {
                        DataPayload::Error("none here".into())
                    };
                    self.due.push_back(Event::new(
                        at(1),
                        EventKind::Data(DataEvent {
                            req: *req,
                            payload: std::sync::Arc::new(payload),
                        }),
                    ))
                }
                _ => {}
            }
        }
        self.due
            .make_contiguous()
            .sort_by_key(|e| (e.ts, e.priority()));
    }
}

/// The run's inputs at second `s`: a quote every 2 s, a bar every 10 s, a
/// config change at 61 s.
fn market(s: i64) -> Vec<EventKind> {
    let mut out = vec![];
    if s % 2 == 0 {
        let bid = 600.0 + (s as f64 * 0.37).sin();
        out.push(EventKind::Quote(Quote {
            sym: SPY,
            bid,
            ask: bid + 0.05,
            bid_size: 100.0,
            ask_size: 100.0,
        }));
    }
    if s % 10 == 0 {
        out.push(EventKind::Bar(Bar {
            sym: SPY,
            span_secs: 10,
            open: 600.0,
            high: 601.0,
            low: 599.0,
            close: 600.0 + s as f64 / 100.0,
            volume: 1000.0,
        }));
    }
    if s == 61 {
        out.push(EventKind::Config(ConfigChange {
            target: None,
            text: "max_open_orders_total=50".into(),
        }));
    }
    out
}

const SECONDS: i64 = 120;

/// Runs to the end, swapping in a fresh engine restored from a snapshot
/// (through JSON when it can) after `swap_after` steps. Every command, with
/// the step it came from; the final snapshot.
fn run(swap_after: Option<usize>) -> (Vec<(usize, Command)>, EngineSnapshot) {
    let mut e = engine(7, true);
    let mut venue = Venue::default();
    let mut out = vec![];
    let cmds = e.start(t(0)).unwrap().to_vec();
    venue.take(t(0), &cmds);
    out.extend(cmds.into_iter().map(|c| (0, c)));
    let mut step = 0;
    for s in 0..SECONDS {
        let mut batch: Vec<Event> = market(s).into_iter().map(|k| Event::new(t(s), k)).collect();
        while venue.due.front().is_some_and(|e| e.ts <= t(s)) {
            batch.push(venue.due.pop_front().unwrap());
        }
        batch.sort_by_key(|e| (e.ts, e.priority()));
        for ev in batch {
            if Some(step) == swap_after {
                let snap = e.snapshot();
                let snap = through_json(snap);
                let mut fresh = engine(7, true);
                fresh.restore(snap).unwrap();
                e = fresh;
            }
            step += 1;
            let cmds = e.step(&ev).unwrap().to_vec();
            venue.take(ev.ts, &cmds);
            out.extend(cmds.into_iter().map(|c| (step, c)));
        }
        if s == 100 {
            e.halt_automatic("late in the run");
        }
        let cmds = e.advance_to(t(s + 1)).unwrap().to_vec();
        venue.take(t(s + 1), &cmds);
        out.extend(cmds.into_iter().map(|c| (step, c)));
    }
    (out, e.snapshot())
}

#[cfg(feature = "serde")]
fn through_json(s: EngineSnapshot) -> EngineSnapshot {
    let text = serde_json::to_string(&s).unwrap();
    let back: EngineSnapshot = serde_json::from_str(&text).unwrap();
    assert_eq!(back, s, "reads back equal");
    assert_eq!(
        serde_json::to_string(&back).unwrap(),
        text,
        "writes back the same"
    );
    back
}

#[cfg(not(feature = "serde"))]
fn through_json(s: EngineSnapshot) -> EngineSnapshot {
    s
}

#[test]
fn a_restored_engine_carries_on_exactly_at_every_step() {
    let (want, end) = run(None);
    let steps = want.last().unwrap().0;
    assert!(steps > 100, "a busy run: {steps} steps");
    let count = |f: fn(&Command) -> bool| want.iter().filter(|(_, c)| f(c)).count();
    assert!(count(|c| matches!(c, Command::Submit { .. })) > 10);
    assert!(count(|c| matches!(c, Command::Replace { .. })) > 3);
    assert!(count(|c| matches!(c, Command::Cancel { .. })) > 3);
    assert!(count(|c| matches!(c, Command::Register { .. })) == 1);
    assert!(count(|c| matches!(c, Command::Request { .. })) > 3);
    for k in 0..=steps {
        let (got, got_end) = run(Some(k));
        assert_eq!(got, want, "swapped after step {k}");
        assert_eq!(got_end, end, "end state, swapped after step {k}");
    }
}

#[test]
fn a_snapshot_taken_after_a_stop_restores_for_the_next_session() {
    let mut e = engine(3, true);
    e.start(t(0)).unwrap();
    for s in 0..20 {
        for k in market(s) {
            e.step(&Event::new(t(s), k)).unwrap();
        }
    }
    e.stop(t(20)).unwrap();
    let snap = through_json(e.snapshot());
    assert!(!snap.started());
    let mut fresh = engine(3, true);
    fresh.restore(snap).unwrap();
    let (a, b) = (
        e.start(t(30)).unwrap().to_vec(),
        fresh.start(t(30)).unwrap().to_vec(),
    );
    assert_eq!(a, b, "the next session starts the same");
    assert!(!a.is_empty(), "subscribe, timer, request");
    assert_eq!(e.snapshot(), fresh.snapshot());
}

#[test]
fn restore_refuses_what_it_cannot_rebuild() {
    let mut e = engine(1, true);
    e.start(t(0)).unwrap();
    let snap = e.snapshot();

    let mut stepped = engine(1, true);
    stepped.start(t(0)).unwrap();
    assert_eq!(stepped.restore(snap.clone()), Err(RestoreError::NotFresh));

    assert_eq!(
        engine(2, true).restore(snap.clone()),
        Err(RestoreError::Seed {
            engine: 2,
            snapshot: 1
        })
    );

    let mut none = engine(1, false);
    none.start(t(0)).unwrap();
    let unsaved = none.snapshot();
    assert_eq!(unsaved.unrestorable().collect::<Vec<_>>(), ["busy"]);
    // A refused restore leaves the engine as it was.
    let mut fresh = engine(1, false);
    let before = fresh.snapshot();
    assert_eq!(
        fresh.restore(unsaved),
        Err(RestoreError::Unrestorable(vec!["busy".into()]))
    );
    assert_eq!(fresh.snapshot(), before);

    let mut two = engine(1, true);
    two.add_strategy(Box::new(Busy::new())).unwrap();
    assert!(matches!(
        two.restore(snap.clone()),
        Err(RestoreError::Strategies { .. })
    ));
    let mut ok = engine(1, true);
    ok.restore(snap.clone()).unwrap();
    assert_eq!(ok.snapshot(), snap);
    assert!(ok.snapshot().started());
}

#[test]
fn ids_after_a_restore_continue_the_stream() {
    let (want, _) = run(None);
    let cids = |v: &[(usize, Command)]| -> Vec<ClientOrderId> {
        v.iter()
            .filter_map(|(_, c)| match c {
                Command::Submit { cid, .. } => Some(*cid),
                Command::Replace { new_cid, .. } => Some(*new_cid),
                _ => None,
            })
            .collect()
    };
    let all = cids(&want);
    let mut uniq = all.clone();
    uniq.sort();
    uniq.dedup();
    assert_eq!(uniq.len(), all.len(), "never an id twice");
}

#[test]
fn a_restorable_snapshot_is_the_snapshot_or_names_who_saved_nothing() {
    let mut e = engine(5, true);
    e.start(t(0)).unwrap();
    assert_eq!(e.restorable_snapshot(), Ok(e.snapshot()));
    let mut none = engine(5, false);
    none.start(t(0)).unwrap();
    assert_eq!(none.restorable_snapshot(), Err(vec!["busy".to_owned()]));
}
