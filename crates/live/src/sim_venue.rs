//! SimBroker as a live venue: the conformance kit's reference venue, and
//! the order side of a dry run ([`DryRun`]), where a live session's orders
//! fill in-process against the live market and never reach a real venue.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use stratwright_core::{
    ClientOrderId, Command, DataPayload, DataRequest, Event, EventKind, Instruments, OrderUpdate,
    Qty, Timestamp, VenueCapabilities,
};
use stratwright_sim::{
    SimBroker,
    models::{FixedLatency, Participation, QuoteTouch},
};
use tokio::sync::mpsc;

use crate::{Clock, OrderState, Snapshot, Venue, VenueError};

struct SimInner {
    broker: SimBroker,
    history: BTreeMap<ClientOrderId, Vec<OrderUpdate>>,
    qty: BTreeMap<ClientOrderId, Qty>,
    connected: bool,
}

/// SimBroker as a live venue: zero latency, fills at the quote touch up to
/// its displayed size. The venue keeps every order's report history, which
/// is what `order_state` and a reconnect replay.
pub struct SimVenue {
    inner: Mutex<SimInner>,
    reports: mpsc::UnboundedSender<EventKind>,
    clock: Clock,
}

impl std::fmt::Debug for SimVenue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SimVenue").finish_non_exhaustive()
    }
}

fn terminal(u: &OrderUpdate) -> bool {
    matches!(
        u,
        OrderUpdate::Canceled
            | OrderUpdate::Rejected(_)
            | OrderUpdate::Expired
            | OrderUpdate::Replaced { .. }
    )
}

impl SimVenue {
    pub fn new(
        caps: VenueCapabilities,
        instruments: Instruments,
        reports: mpsc::UnboundedSender<EventKind>,
        clock: Clock,
    ) -> Self {
        let broker = SimBroker::new(
            caps,
            instruments,
            Box::new(Participation {
                inner: QuoteTouch,
                max_frac: 1.0,
            }),
        )
        .with_latency(Box::new(FixedLatency(Duration::ZERO)));
        Self {
            inner: Mutex::new(SimInner {
                broker,
                history: BTreeMap::new(),
                qty: BTreeMap::new(),
                connected: true,
            }),
            reports,
            clock,
        }
    }

    fn drain(&self, g: &mut SimInner) {
        while let Some(ev) = g.broker.pop_report() {
            if let EventKind::Order(o) = &ev.kind {
                let h = g.history.entry(o.cid).or_default();
                // Fills are cumulative: keep the latest only, so the
                // history reads like a venue's order state.
                if matches!(o.update, OrderUpdate::Fill { .. }) {
                    h.retain(|u| !matches!(u, OrderUpdate::Fill { .. }));
                }
                h.push(o.update.clone());
            }
            if g.connected {
                let _ = self.reports.send(ev.kind);
            }
        }
    }

    /// Shows the broker a market event, stamped now.
    pub fn market(&self, kind: EventKind) {
        self.market_at(self.clock.now(), kind);
    }

    /// Shows the broker a market event stamped `ts`; orders due by then
    /// arrive first.
    pub fn market_at(&self, ts: Timestamp, kind: EventKind) {
        let mut g = self.inner.lock().expect("sim lock");
        g.broker.arrive_until(ts);
        g.broker.on_market(&Event::new(ts, kind));
        self.drain(&mut g);
    }

    /// Charges fees with `fees` (none by default).
    /// The account's starting cash (zero by default): what an account
    /// request is answered from, before fills.
    pub fn with_cash(self, cash: stratwright_core::Money) -> Self {
        self.inner.lock().expect("sim lock").broker.set_cash(cash);
        self
    }

    /// Starts the books from an engine's (see [`SimBroker::seed`]).
    pub fn seed(
        &self,
        ledger: &stratwright_core::Ledger,
        instruments: &Instruments,
    ) -> Result<(), String> {
        self.inner
            .lock()
            .expect("sim lock")
            .broker
            .seed(ledger, instruments)
    }

    pub fn with_fees(self, fees: Box<dyn stratwright_sim::models::FeeModel>) -> Self {
        let mut g = self.inner.into_inner().expect("sim lock");
        g.broker = g.broker.with_fees(fees);
        Self {
            inner: Mutex::new(g),
            reports: self.reports,
            clock: self.clock,
        }
    }

    pub fn set_connected(&self, up: bool) {
        let mut g = self.inner.lock().expect("sim lock");
        g.connected = up;
        if up {
            // Replay the state of every order the outage may have touched.
            let open: Vec<(ClientOrderId, Vec<OrderUpdate>)> =
                g.history.iter().map(|(c, h)| (*c, h.clone())).collect();
            for (cid, h) in open {
                for update in h {
                    let _ = self
                        .reports
                        .send(EventKind::Order(stratwright_core::OrderEvent {
                            cid,
                            update,
                        }));
                }
            }
        }
    }
}

impl Venue for SimVenue {
    fn observe(&self, ts: Timestamp, ev: &EventKind) {
        if matches!(
            ev,
            EventKind::Quote(_) | EventKind::Trade(_) | EventKind::Bar(_) | EventKind::Session(_)
        ) {
            self.market_at(ts, ev.clone());
        }
    }

    async fn execute(&self, cmd: &Command) -> Result<(), VenueError> {
        let mut g = self.inner.lock().expect("sim lock");
        let now = self.clock.now();
        match cmd {
            Command::Submit { cid, intent, .. } => {
                g.qty.entry(*cid).or_insert(intent.qty);
            }
            Command::Replace { new_cid, qty, .. } => {
                g.qty.entry(*new_cid).or_insert(*qty);
            }
            Command::SubmitCombo { legs, .. } => {
                for (c, i) in legs {
                    g.qty.entry(*c).or_insert(i.qty);
                }
            }
            _ => {}
        }
        g.broker.send(now, cmd);
        g.broker.arrive_until(now);
        self.drain(&mut g);
        Ok(())
    }

    async fn answer(&self, req: &DataRequest) -> DataPayload {
        let g = self.inner.lock().expect("sim lock");
        match req {
            DataRequest::Quotes { syms } => DataPayload::Quotes(
                syms.iter()
                    .filter_map(|s| g.broker.latest_quote_at(*s))
                    .collect(),
            ),
            DataRequest::Bars { .. } => DataPayload::Error("no bars".into()),
            DataRequest::OptionChain(_) => DataPayload::Error("no option chains".into()),
            DataRequest::Account => {
                DataPayload::Account(g.broker.account_snapshot(self.clock.now()))
            }
        }
    }

    async fn snapshot(&self) -> Result<Snapshot, VenueError> {
        let g = self.inner.lock().expect("sim lock");
        let positions = g
            .broker
            .instruments()
            .iter()
            .map(|(s, i)| (i.id.clone(), g.broker.position(s)))
            .filter(|(_, q)| !q.is_zero())
            .collect();
        Ok(Snapshot {
            positions,
            ..Snapshot::default()
        })
    }

    async fn order_state(&self, cid: ClientOrderId) -> Result<Option<OrderState>, VenueError> {
        let g = self.inner.lock().expect("sim lock");
        let want = g.qty.get(&cid).copied();
        Ok(g.history.get(&cid).map(|h| OrderState {
            updates: h.clone(),
            open: !h.iter().any(terminal)
                && !h.iter().any(
                    |u| matches!(u, OrderUpdate::Fill { cum_qty, .. } if Some(*cum_qty) == want),
                ),
        }))
    }
}

/// A dry run: market data and data requests from a real venue `D`; orders
/// to an in-process [`SimVenue`] that fills them against that market. No
/// order command ever reaches `D`.
pub struct DryRun<D: Venue> {
    data: Arc<D>,
    sim: SimVenue,
}

impl<D: Venue> std::fmt::Debug for DryRun<D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DryRun").finish_non_exhaustive()
    }
}

impl<D: Venue> DryRun<D> {
    pub fn new(data: Arc<D>, sim: SimVenue) -> Self {
        Self { data, sim }
    }

    pub fn sim(&self) -> &SimVenue {
        &self.sim
    }
}

impl<D: Venue> Venue for DryRun<D> {
    fn observe(&self, ts: Timestamp, ev: &EventKind) {
        self.sim.observe(ts, ev);
    }

    async fn execute(&self, cmd: &Command) -> Result<(), VenueError> {
        match cmd {
            // The real venue registers contracts so it can stream them.
            Command::Register { .. } | Command::Subscribe { .. } => {
                self.data.execute(cmd).await?;
                self.sim.execute(cmd).await
            }
            _ => self.sim.execute(cmd).await,
        }
    }

    /// Market data from the real venue; the account from the in-process
    /// one, which holds this run's orders and fills (and what it took
    /// over, see [`Venue::seed`]).
    async fn answer(&self, req: &DataRequest) -> DataPayload {
        match req {
            DataRequest::Account => self.sim.answer(req).await,
            _ => self.data.answer(req).await,
        }
    }

    async fn snapshot(&self) -> Result<Snapshot, VenueError> {
        self.sim.snapshot().await
    }

    async fn order_state(&self, cid: ClientOrderId) -> Result<Option<OrderState>, VenueError> {
        self.sim.order_state(cid).await
    }

    /// The real account, read-only: what a dry run adopts is what the
    /// account holds.
    async fn adoption_account(&self) -> DataPayload {
        self.data.answer(&DataRequest::Account).await
    }

    /// The in-process venue starts from the engine's books: a restarted
    /// dry run's simulated positions, or what it adopted.
    fn seed(
        &self,
        ledger: &stratwright_core::Ledger,
        instruments: &Instruments,
    ) -> Result<(), String> {
        self.sim.seed(ledger, instruments)
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;
    use stratwright_core::{
        Instrument, InstrumentId, OrderIntent, OrderKind, Price, Quote, Side, StrategyId,
        TimeInForce,
    };

    use super::*;

    /// A data venue that records every command it is given.
    #[derive(Default)]
    struct Recorder(Mutex<Vec<Command>>);

    impl Venue for Recorder {
        async fn execute(&self, cmd: &Command) -> Result<(), VenueError> {
            self.0.lock().unwrap().push(cmd.clone());
            Ok(())
        }
        async fn answer(&self, _req: &DataRequest) -> DataPayload {
            DataPayload::Error("recorder".into())
        }
        async fn snapshot(&self) -> Result<Snapshot, VenueError> {
            Ok(Snapshot::default())
        }
        async fn order_state(&self, _: ClientOrderId) -> Result<Option<OrderState>, VenueError> {
            Ok(None)
        }
    }

    #[tokio::test]
    async fn dry_run_orders_fill_in_process_and_never_reach_the_data_venue() {
        let mut inst = Instruments::new();
        let id = InstrumentId::equity("SPY");
        let sym = inst.intern(Instrument {
            tick: Price(dec!(0.01)),
            ..Instrument::with_defaults(id.clone())
        });
        let t0 = Timestamp::from_nanos(1_800_000_000_000_000_000);
        let clock = Clock::starting_at(t0);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let sim = SimVenue::new(VenueCapabilities::permissive(), inst, tx, clock)
            .with_cash(stratwright_core::Money(dec!(1000)));
        let data = Arc::new(Recorder::default());
        let v = DryRun::new(data.clone(), sim);

        v.execute(&Command::Subscribe { sym }).await.unwrap();
        let cid = ClientOrderId::from_random_bits(7);
        let buy = Command::Submit {
            strategy: StrategyId(0),
            cid,
            intent: OrderIntent {
                sym,
                side: Side::Buy,
                qty: Qty(dec!(1)),
                kind: OrderKind::Limit {
                    limit: Price(dec!(500)),
                },
                tif: TimeInForce::Day,
                extended_hours: false,
                position_intent: None,
            },
        };
        v.execute(&buy).await.unwrap();
        let quote = |bid, ask| {
            EventKind::Quote(Quote {
                sym,
                bid,
                ask,
                bid_size: 100.0,
                ask_size: 100.0,
            })
        };
        // Not marketable yet, then the ask comes down through the limit.
        v.observe(
            t0.saturating_add(Duration::from_secs(1)),
            &quote(500.5, 501.0),
        );
        v.observe(
            t0.saturating_add(Duration::from_secs(2)),
            &quote(499.5, 499.9),
        );

        let mut filled = false;
        while let Ok(ev) = rx.try_recv() {
            if let EventKind::Order(r) = ev
                && r.cid == cid
                && matches!(r.update, OrderUpdate::Fill { .. })
            {
                filled = true;
            }
        }
        assert!(filled, "the in-process venue fills against observed quotes");
        let st = v.order_state(cid).await.unwrap().expect("known to the sim");
        assert!(!st.open);
        let seen = data.0.lock().unwrap().clone();
        assert_eq!(
            seen,
            vec![Command::Subscribe { sym }],
            "only Subscribe reached the data venue"
        );

        // The account is the in-process one, holding the dry run's fill;
        // market data still comes from the data venue.
        let DataPayload::Account(a) = v.answer(&DataRequest::Account).await else {
            panic!("no account");
        };
        assert_eq!(a.positions.len(), 1);
        assert_eq!(
            (a.positions[0].sym, a.positions[0].qty),
            (Some(sym), Qty(dec!(1)))
        );
        let cost = a.positions[0].avg_entry_price.unwrap().0;
        assert!(a.orders.is_empty(), "the order filled");
        assert_eq!(
            a.cash.unwrap().0 + cost,
            dec!(1000),
            "the starting cash, less the fill"
        );
        assert!(matches!(
            v.answer(&DataRequest::Quotes { syms: vec![sym] }).await,
            DataPayload::Error(e) if e == "recorder"
        ));
    }
}
