//! A long-only moving-average cross on any bar stream: the example strategy
//! for the CLI and the throughput benchmark. Not a recommendation.

use rust_decimal::Decimal;
use stratwright_core::{
    AssetClass, Event, EventKind, InstrumentId, LogLevel, OrderIntent, OrderKind, Price, Qty, Side,
    SymbolId, TimeInForce,
};
use stratwright_engine::{Ctx, Strategy, indicators::Sma};

#[derive(Debug)]
pub struct SmaCross {
    name: String,
    instrument: InstrumentId,
    sym: Option<SymbolId>,
    fast: Sma,
    slow: Sma,
    /// Fraction of equity to hold when long.
    weight: Decimal,
    long: bool,
}

/// Crypto trades in fractions (to a millionth here, inside every venue's
/// lot); equities in whole shares, which every venue accepts with any TIF.
fn sized(class: AssetClass, qty: Decimal) -> Decimal {
    match class {
        AssetClass::Crypto => qty.trunc_with_scale(6),
        _ => qty.floor(),
    }
}

/// Crypto venues take GTC/IOC, not DAY.
fn tif(class: AssetClass) -> TimeInForce {
    match class {
        AssetClass::Crypto => TimeInForce::Gtc,
        _ => TimeInForce::Day,
    }
}

impl SmaCross {
    pub fn new(instrument: InstrumentId, fast: usize, slow: usize, weight: Decimal) -> Self {
        assert!(fast > 0 && slow > fast, "need 0 < fast < slow");
        Self {
            name: format!("sma{fast}x{slow}"),
            instrument,
            sym: None,
            fast: Sma::new(fast),
            slow: Sma::new(slow),
            weight,
            long: false,
        }
    }
}

/// What [`SmaCross`] saves: everything it decides on.
#[derive(serde::Serialize, serde::Deserialize)]
struct Saved {
    /// The format, for a later build to read this one's.
    v: u32,
    sym: Option<SymbolId>,
    fast: Sma,
    slow: Sma,
    long: bool,
}

impl Strategy for SmaCross {
    fn name(&self) -> &str {
        &self.name
    }

    /// Its averages (running sums included), whether it is long, and the
    /// symbol `on_start` looked up. `None` if that text would not read back
    /// (an average overflowed, which JSON cannot hold): no checkpoint,
    /// rather than a wrong one.
    fn save(&self) -> Option<String> {
        let text = serde_json::to_string(&Saved {
            v: 1,
            sym: self.sym,
            fast: self.fast.clone(),
            slow: self.slow.clone(),
            long: self.long,
        })
        .ok()?;
        serde_json::from_str::<Saved>(&text).ok()?;
        Some(text)
    }

    /// # Panics
    ///
    /// On text [`save`](Strategy::save) did not write: carrying on without
    /// its state (say, flat while long) would trade wrongly, so the restore
    /// fails instead.
    fn load(&mut self, state: &str) {
        let s: Saved = serde_json::from_str(state)
            .unwrap_or_else(|e| panic!("{}: saved state does not read: {e}", self.name));
        assert_eq!(
            s.v, 1,
            "{}: saved state format {} is unknown",
            self.name, s.v
        );
        self.sym = s.sym;
        self.fast = s.fast;
        self.slow = s.slow;
        self.long = s.long;
    }

    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        self.sym = ctx.lookup(&self.instrument);
        if let Some(sym) = self.sym {
            ctx.subscribe(sym);
        } else {
            ctx.log(
                LogLevel::Error,
                format!("{:?} is not registered", self.instrument),
            );
        }
    }

    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        let Some(sym) = self.sym else { return };
        let EventKind::Bar(b) = &ev.kind else { return };
        if b.sym != sym {
            return;
        }
        let (Some(f), Some(s)) = (self.fast.update(b.close), self.slow.update(b.close)) else {
            return;
        };
        if ctx.open_orders().any(|o| o.intent.sym == sym) {
            return;
        }
        let held = ctx.portfolio().qty(sym);
        if f > s && !self.long {
            let (Ok(eq), Some(px)) = (ctx.equity(), Price::from_f64(b.close)) else {
                return;
            };
            let class = self.instrument.asset_class();
            let qty = sized(class, eq.0 * self.weight / px.0);
            if qty > Decimal::ZERO {
                ctx.submit(OrderIntent {
                    sym,
                    side: Side::Buy,
                    qty: Qty(qty),
                    kind: OrderKind::Market,
                    tif: tif(class),
                    extended_hours: false,
                    position_intent: None,
                });
                self.long = true;
                ctx.decide(
                    format!("cross/{}", self.instrument),
                    "long",
                    [("fast", f), ("slow", s), ("close", b.close)],
                );
            }
        } else if f < s && self.long {
            if held.0 > Decimal::ZERO {
                ctx.submit(OrderIntent {
                    sym,
                    side: Side::Sell,
                    qty: held,
                    kind: OrderKind::Market,
                    tif: tif(self.instrument.asset_class()),
                    extended_hours: false,
                    position_intent: None,
                });
            }
            self.long = false;
            ctx.decide(
                format!("cross/{}", self.instrument),
                "flat",
                [("fast", f), ("slow", s), ("close", b.close)],
            );
        }
    }
}
