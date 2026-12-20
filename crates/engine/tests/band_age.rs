//! The price band measures only from market data no older than
//! `band_max_age`: by when it arrived, or for a quote in a data reply, when
//! the venue took it (never later than it arrived). A quote asked for once
//! is never brought up to date, so an old one is no price to measure from.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use stratwright_core::{
    Bar, ChainQuote, ChainRequest, Command, ConfigChange, DataEvent, DataPayload, DataRequest,
    Event, EventKind, Instrument, InstrumentId, Instruments, Money, OrderEvent, OrderIntent,
    OrderKind, OrderUpdate, Price, Qty, Quote, QuoteAt, RejectReason, RequestId, Side, SymbolId,
    TimeInForce, Timestamp, Trade, VenueCapabilities,
};
use stratwright_engine::{Ctx, Engine, EngineConfig, RiskLimits, Strategy};

const SPY: SymbolId = SymbolId(0);
/// Its quotes only wake the strategy.
const QQQ: SymbolId = SymbolId(1);
const PUT: SymbolId = SymbolId(2);
const PUT_OCC: &str = "SPY260116P00500000";
/// In the chain, never registered.
const OTHER_OCC: &str = "SPY260116P00490000";

fn t(s: i64) -> Timestamp {
    Timestamp::from_secs(1_700_000_000 + s)
}

enum Act {
    Submit(OrderIntent),
    Ask(DataRequest),
}

/// Does what the test hands it, at the next event it sees.
struct Driven {
    acts: Arc<Mutex<Vec<Act>>>,
    seen: Arc<Mutex<Vec<Event>>>,
}

impl Strategy for Driven {
    fn name(&self) -> &str {
        "driven"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.subscribe(QQQ);
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        self.seen.lock().unwrap().push(ev.clone());
        for a in self.acts.lock().unwrap().drain(..) {
            match a {
                Act::Submit(o) => {
                    ctx.submit(o);
                }
                Act::Ask(r) => {
                    ctx.request(r);
                }
            }
        }
    }
    fn save(&self) -> Option<String> {
        Some(String::new())
    }
    fn load(&mut self, _: &str) {}
}

struct Rig {
    e: Engine,
    acts: Arc<Mutex<Vec<Act>>>,
    seen: Arc<Mutex<Vec<Event>>>,
}

fn instruments() -> Instruments {
    let mut r = Instruments::new();
    for (id, want) in [
        (InstrumentId::equity("SPY"), SPY),
        (InstrumentId::equity("QQQ"), QQQ),
        (InstrumentId::parse_occ(PUT_OCC).unwrap(), PUT),
    ] {
        let mut i = Instrument::with_defaults(id);
        i.tick = Price(dec!(0.01));
        assert_eq!(r.intern(i), want);
    }
    r
}

impl Rig {
    fn new(risk: impl FnOnce(&mut RiskLimits)) -> Self {
        let mut cfg = EngineConfig::new(VenueCapabilities::permissive(), Money(dec!(1000000)));
        risk(&mut cfg.risk);
        let mut e = Engine::new(cfg, instruments());
        let (acts, seen) = (Arc::default(), Arc::default());
        e.add_strategy(Box::new(Driven {
            acts: Arc::clone(&acts),
            seen: Arc::clone(&seen),
        }))
        .unwrap();
        e.start(t(0)).unwrap();
        Self { e, acts, seen }
    }

    fn at(&mut self, s: i64, k: EventKind) -> Vec<Command> {
        self.e.step(&Event::new(t(s), k)).unwrap().to_vec()
    }

    /// Hands the strategy `a`, and wakes it at `s`.
    fn act(&mut self, s: i64, a: Act) -> Vec<Command> {
        self.acts.lock().unwrap().push(a);
        self.at(s, quote(QQQ, 400.0, 400.02))
    }

    /// Submits `o` at `s`: `Err` with the risk gate's reason if refused.
    fn order(&mut self, s: i64, o: OrderIntent) -> Result<(), String> {
        let before = self.seen.lock().unwrap().len();
        let cmds = self.act(s, Act::Submit(o));
        let refused = self.seen.lock().unwrap()[before..]
            .iter()
            .find_map(|ev| match &ev.kind {
                EventKind::Order(OrderEvent {
                    update: OrderUpdate::Rejected(RejectReason::Risk(m)),
                    ..
                }) => Some(m.clone()),
                _ => None,
            });
        let sent = cmds.iter().any(|c| matches!(c, Command::Submit { .. }));
        assert_ne!(sent, refused.is_some(), "sent or refused, one of them");
        refused.map_or(Ok(()), Err)
    }

    fn ask(&mut self, s: i64, r: DataRequest) -> RequestId {
        self.act(s, Act::Ask(r))
            .iter()
            .find_map(|c| match c {
                Command::Request { req, .. } => Some(*req),
                _ => None,
            })
            .unwrap()
    }

    fn reply(&mut self, s: i64, req: RequestId, payload: DataPayload) {
        self.at(
            s,
            EventKind::Data(DataEvent {
                req,
                payload: Arc::new(payload),
            }),
        );
    }
}

fn q(sym: SymbolId, bid: f64, ask: f64) -> Quote {
    Quote {
        sym,
        bid,
        ask,
        bid_size: 10.0,
        ask_size: 10.0,
    }
}

fn quote(sym: SymbolId, bid: f64, ask: f64) -> EventKind {
    EventKind::Quote(q(sym, bid, ask))
}

fn limit(sym: SymbolId, side: Side, px: Decimal) -> OrderIntent {
    OrderIntent {
        sym,
        side,
        qty: Qty(dec!(1)),
        kind: OrderKind::Limit { limit: Price(px) },
        tif: TimeInForce::Day,
        extended_hours: false,
        position_intent: None,
    }
}

fn stop(sym: SymbolId, side: Side, px: Decimal) -> OrderIntent {
    OrderIntent {
        kind: OrderKind::Stop { stop: Price(px) },
        ..limit(sym, side, px)
    }
}

fn banded(r: Result<(), String>, from: &str) {
    let m = r.expect_err("refused by the band");
    assert!(
        m.contains("outside the band") && m.contains(&format!("from {from}")),
        "{m}"
    );
}

#[test]
fn a_quote_older_than_the_age_limit_is_no_price_to_measure_from() {
    let mut r = Rig::new(|_| {});
    assert_eq!(r.e.risk().band_max_age, Some(Duration::from_secs(60)));
    r.at(10, quote(PUT, 0.60, 0.62));
    r.at(10, quote(SPY, 99.0, 101.0));
    assert_eq!(r.e.market().quote_at(PUT), Some(t(10)));
    // 60 s old: still measured from.
    banded(r.order(70, limit(PUT, Side::Sell, dec!(0.29))), "0.6");
    banded(r.order(70, limit(SPY, Side::Buy, dec!(112))), "101");
    banded(r.order(70, stop(SPY, Side::Buy, dec!(111))), "100");
    // A second older: as if there were no quote.
    r.order(71, limit(PUT, Side::Sell, dec!(0.29))).unwrap();
    r.order(71, limit(SPY, Side::Buy, dec!(112))).unwrap();
    r.order(71, stop(SPY, Side::Buy, dec!(111))).unwrap();
    // A fresh quote counts again.
    r.at(80, quote(PUT, 0.60, 0.62));
    banded(r.order(80, limit(PUT, Side::Sell, dec!(0.29))), "0.6");

    // With no age limit, any age counts.
    let mut r = Rig::new(|l| l.band_max_age = None);
    r.at(10, quote(PUT, 0.60, 0.62));
    banded(r.order(100_000, limit(PUT, Side::Sell, dec!(0.29))), "0.6");
}

#[test]
fn a_fresh_trade_or_bar_stands_in_for_a_stale_quote_and_a_stale_one_does_not() {
    let mut r = Rig::new(|_| {});
    r.at(0, quote(PUT, 0.60, 0.62));
    r.at(
        50,
        EventKind::Trade(Trade {
            sym: PUT,
            price: 0.30,
            size: 1.0,
        }),
    );
    // The quote is 100 s old, the trade 50: the trade is the mark.
    banded(r.order(100, limit(PUT, Side::Sell, dec!(0.26))), "0.3");
    r.order(100, limit(PUT, Side::Sell, dec!(0.27))).unwrap();
    r.at(
        190,
        EventKind::Bar(Bar {
            sym: PUT,
            span_secs: 60,
            open: 0.4,
            high: 0.4,
            low: 0.4,
            close: 0.40,
            volume: 1.0,
        }),
    );
    // The trade is stale too: the bar.
    banded(r.order(200, limit(PUT, Side::Sell, dec!(0.35))), "0.4");
    r.order(200, limit(PUT, Side::Sell, dec!(0.36))).unwrap();
    // All of it stale: nothing to measure from.
    r.order(251, limit(PUT, Side::Sell, dec!(0.01))).unwrap();
    assert_eq!(r.e.market().mark(PUT), Some(0.61), "marks take any age");
}

#[test]
fn a_reply_quote_counts_from_when_the_venue_took_it_never_later_than_it_arrived() {
    let mut r = Rig::new(|_| {});
    let quotes = |ts| DataPayload::Quotes(vec![QuoteAt::new(q(PUT, 0.60, 0.62), ts)]);
    let ask = DataRequest::Quotes { syms: vec![PUT] };

    // Taken 70 s before it arrived: already stale.
    let req = r.ask(0, ask.clone());
    r.reply(100, req, quotes(Some(t(30))));
    assert_eq!(r.e.market().quote_at(PUT), Some(t(30)));
    assert_eq!(r.e.market().quote(PUT).map(|q| q.bid), Some(0.60));
    r.order(100, limit(PUT, Side::Sell, dec!(0.29))).unwrap();

    // Untimed: as of its arrival.
    let req = r.ask(200, ask.clone());
    r.reply(210, req, quotes(None));
    assert_eq!(r.e.market().quote_at(PUT), Some(t(210)));
    banded(r.order(270, limit(PUT, Side::Sell, dec!(0.29))), "0.6");
    r.order(271, limit(PUT, Side::Sell, dec!(0.29))).unwrap();

    // Taken "after" it arrived (the venue's clock ahead): as of arrival.
    let req = r.ask(300, ask);
    r.reply(310, req, quotes(Some(t(5000))));
    assert_eq!(r.e.market().quote_at(PUT), Some(t(310)));
    banded(r.order(370, limit(PUT, Side::Sell, dec!(0.29))), "0.6");
    r.order(371, limit(PUT, Side::Sell, dec!(0.29))).unwrap();
}

#[test]
fn a_chain_reply_brings_the_registered_contracts_quotes_up_to_date() {
    let mut r = Rig::new(|l| l.band_max_age = None);
    // Quoted once, long ago, when it was worth more.
    let req = r.ask(0, DataRequest::Quotes { syms: vec![PUT] });
    r.reply(
        1,
        req,
        DataPayload::Quotes(vec![QuoteAt::new(q(PUT, 0.60, 0.62), None)]),
    );
    banded(r.order(2, limit(PUT, Side::Sell, dec!(0.29))), "0.6");

    let chain = ChainRequest {
        underlying: "SPY".into(),
        expiry_from: jiff::civil::date(2026, 1, 1),
        expiry_to: jiff::civil::date(2026, 2, 1),
        right: None,
        strike_min: None,
        strike_max: None,
    };
    let req = r.ask(1000, DataRequest::OptionChain(chain.clone()));
    let mut put = ChainQuote::new(
        InstrumentId::parse_occ(PUT_OCC).unwrap(),
        0.29,
        0.31,
        5.0,
        6.0,
    );
    put.ts = Some(t(990));
    let other = ChainQuote::new(
        InstrumentId::parse_occ(OTHER_OCC).unwrap(),
        1.0,
        1.1,
        1.0,
        1.0,
    );
    r.reply(1001, req, DataPayload::OptionChain(vec![other, put]));
    let m = r.e.market();
    assert_eq!(
        m.quote(PUT),
        Some(&Quote {
            bid_size: 5.0,
            ask_size: 6.0,
            ..q(PUT, 0.29, 0.31)
        })
    );
    assert_eq!(m.quote_at(PUT), Some(t(990)));
    assert_eq!(
        r.e.instruments().len(),
        3,
        "the other contract stays unregistered"
    );
    assert_eq!(m.quote(SymbolId(3)), None);
    // Measured from the chain's quote now.
    r.order(1002, limit(PUT, Side::Sell, dec!(0.27))).unwrap();
    banded(r.order(1002, limit(PUT, Side::Sell, dec!(0.26))), "0.29");

    // An untimed chain quote is as of its arrival.
    let req = r.ask(2000, DataRequest::OptionChain(chain));
    let put = ChainQuote::new(
        InstrumentId::parse_occ(PUT_OCC).unwrap(),
        0.5,
        0.52,
        1.0,
        1.0,
    );
    r.reply(2001, req, DataPayload::OptionChain(vec![put]));
    assert_eq!(r.e.market().quote_at(PUT), Some(t(2001)));
}

#[test]
fn the_age_limit_is_a_number_of_seconds_or_none_in_a_config_change() {
    let set = |text: &str| {
        RiskLimits::default().with_changes(&ConfigChange {
            target: None,
            text: text.into(),
        })
    };
    let age = |text: &str| set(text).map(|l| l.band_max_age);
    assert_eq!(age("band_max_age=30"), Ok(Some(Duration::from_secs(30))));
    assert_eq!(
        age("band_max_age=0.25"),
        Ok(Some(Duration::from_millis(250)))
    );
    assert_eq!(
        age("band_max_age=0.000000001"),
        Ok(Some(Duration::from_nanos(1)))
    );
    assert_eq!(age("band_max_age=0"), Ok(Some(Duration::ZERO)));
    assert_eq!(age("band_max_age=none"), Ok(None));
    assert_eq!(age("band_max_age=NONE"), Ok(None));
    for bad in [
        "-1",
        "-0.5",
        "abc",
        "0.0000000001",
        "18446744073.709551616",
        "79228162514264337593543950335",
    ] {
        let e = age(&format!("band_max_age={bad}")).unwrap_err();
        assert!(e.starts_with("band_max_age: "), "{bad}: {e}");
    }
    assert_eq!(
        age("band_max_age=18446744073.709551615"),
        Ok(Some(Duration::from_nanos(u64::MAX)))
    );
}

/// `v` without any `key` in any object.
fn without(v: &mut serde_json::Value, keys: &[&str]) {
    match v {
        serde_json::Value::Object(m) => {
            for k in keys {
                m.remove(*k);
            }
            m.values_mut().for_each(|x| without(x, keys));
        }
        serde_json::Value::Array(a) => a.iter_mut().for_each(|x| without(x, keys)),
        _ => {}
    }
}

#[test]
fn state_saved_before_the_cache_kept_times_restores_as_it_was_and_counts_as_old() {
    let mut r = Rig::new(|_| {});
    r.at(10, quote(PUT, 0.60, 0.62));
    r.at(
        10,
        EventKind::Trade(Trade {
            sym: PUT,
            price: 0.61,
            size: 1.0,
        }),
    );
    let text = serde_json::to_string(&r.e.snapshot()).unwrap();
    for k in ["\"quote_at\"", "\"trade_at\"", "\"band_max_age\""] {
        assert!(text.contains(k), "{k} is saved");
    }
    // As an earlier version saved it.
    let mut old: serde_json::Value = serde_json::from_str(&text).unwrap();
    without(&mut old, &["quote_at", "trade_at", "band_max_age"]);
    let snap = serde_json::from_value(old.clone()).unwrap();
    let mut back = Rig::new(|_| {});
    back.e = Engine::new(
        EngineConfig::new(VenueCapabilities::permissive(), Money(dec!(1000000))),
        instruments(),
    );
    let (acts, seen) = (Arc::clone(&back.acts), Arc::clone(&back.seen));
    back.e
        .add_strategy(Box::new(Driven { acts, seen }))
        .unwrap();
    back.e.restore(snap).unwrap();
    // It writes back as it was: nothing added.
    assert_eq!(serde_json::to_value(back.e.snapshot()).unwrap(), old);
    assert_eq!(back.e.market().quote_at(PUT), None);
    assert_eq!(back.e.risk().band_max_age, None);
    // With no age limit (the old state's), its untimed quote counts...
    banded(back.order(1000, limit(PUT, Side::Sell, dec!(0.29))), "0.6");
    // ...and with one, it is as old as can be.
    back.at(
        1000,
        EventKind::Config(ConfigChange {
            target: None,
            text: "band_max_age=100000".into(),
        }),
    );
    back.order(1000, limit(PUT, Side::Sell, dec!(0.29)))
        .unwrap();
}
