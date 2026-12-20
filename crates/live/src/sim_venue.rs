//! SimBroker as a live venue: the conformance kit's reference venue, and
//! the order side of a dry run ([`DryRun`]), where a live session's orders
//! fill in-process against the live market and never reach a real venue.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

use stratwright_core::{
    ClientOrderId, Command, DataPayload, DataRequest, Event, EventKind, Instruments, OrderUpdate,
    Qty, SymbolId, Timestamp, VenueCapabilities,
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

    /// The symbols the venue needs quotes for (see
    /// [`SimBroker::interest`]).
    pub fn interest(&self) -> BTreeSet<SymbolId> {
        self.inner.lock().expect("sim lock").broker.interest()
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
    /// What the session subscribed to: the runtime shows the in-process
    /// venue those quotes as it steps them.
    streamed: Mutex<BTreeSet<SymbolId>>,
    /// Quotes the in-process venue was shown by [`DryRun::poll_venue_quotes`].
    venue_quotes: AtomicU64,
    /// Adopted from in place of the real account: see
    /// [`DryRun::with_seed_account`].
    seed_account: Option<stratwright_core::AccountSnapshot>,
}

impl<D: Venue> std::fmt::Debug for DryRun<D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DryRun").finish_non_exhaustive()
    }
}

impl<D: Venue> DryRun<D> {
    pub fn new(data: Arc<D>, sim: SimVenue) -> Self {
        Self {
            data,
            sim,
            streamed: Mutex::new(BTreeSet::new()),
            venue_quotes: AtomicU64::new(0),
            seed_account: None,
        }
    }

    /// Adopts from `account` (a recorded one: another program's book, say)
    /// instead of the real account, by the same rules and refusals. With
    /// [`LiveConfig::adopt_cash`](crate::LiveConfig::adopt_cash) its cash
    /// is the engine's too. Read only at a journal's first start, which
    /// journals what it took: a replay or restart never needs it again.
    pub fn with_seed_account(mut self, account: stratwright_core::AccountSnapshot) -> Self {
        self.seed_account = Some(account);
        self
    }

    pub fn sim(&self) -> &SimVenue {
        &self.sim
    }

    /// Polls [`poll_venue_quotes`](Self::poll_venue_quotes) every `every`.
    pub fn spawn_venue_quotes(self: &Arc<Self>, every: Duration) -> tokio::task::JoinHandle<()> {
        let me = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                me.poll_venue_quotes().await;
            }
        })
    }

    /// Asks the real venue for quotes for the symbols the in-process venue
    /// has an interest in that the session does not subscribe to: those it
    /// works an order on (combo legs included) or holds. They are shown to
    /// that venue alone, for its fills, marks and account replies. A real
    /// venue knows quotes nobody streams; the strategies and the journal
    /// never see them. Quotes for other symbols, and any not two-sided
    /// (which the in-process venue neither fills nor marks against, and
    /// the adapter's polled market data drops too), are dropped. Returns
    /// how many were shown.
    pub async fn poll_venue_quotes(&self) -> usize {
        let want = self.unstreamed();
        if want.is_empty() {
            return 0;
        }
        let req = DataRequest::Quotes {
            syms: want.iter().copied().collect(),
        };
        let DataPayload::Quotes(qs) = self.data.answer(&req).await else {
            return 0;
        };
        // Subscribed while the request was out: streamed from now on.
        let want = self.unstreamed();
        let mut n = 0;
        for q in qs.into_iter().map(|q| q.quote) {
            if want.contains(&q.sym) && q.is_two_sided() {
                self.sim.market(EventKind::Quote(q));
                n += 1;
            }
        }
        self.venue_quotes.fetch_add(n as u64, Relaxed);
        n
    }

    /// How many quotes the in-process venue was shown by polling.
    pub fn venue_quotes(&self) -> u64 {
        self.venue_quotes.load(Relaxed)
    }

    fn unstreamed(&self) -> BTreeSet<SymbolId> {
        let mut want = self.sim.interest();
        let streamed = self.streamed.lock().expect("streamed lock");
        want.retain(|s| !streamed.contains(s));
        want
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
                if let Command::Subscribe { sym } = cmd {
                    self.streamed.lock().expect("streamed lock").insert(*sym);
                }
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
    /// account holds. Or the seed account, if it was given one.
    async fn adoption_account(&self) -> DataPayload {
        match &self.seed_account {
            Some(a) => DataPayload::Account(a.clone()),
            None => self.data.answer(&DataRequest::Account).await,
        }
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
    use rust_decimal::Decimal;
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

    /// The in-process venue as the runtime asks it: an order's history
    /// with its latest fill only; open until it ends or fills in full (a
    /// replacement and a combo leg by their own quantity); reports held
    /// back while disconnected, then every order's history again; the
    /// positions held, not the flat ones. A dry run's are the same.
    #[tokio::test]
    async fn sim_venue_states_outages_and_positions() {
        let mut inst = Instruments::new();
        let tick = |id| Instrument {
            tick: Price(dec!(0.01)),
            ..Instrument::with_defaults(id)
        };
        let spy = inst.intern(tick(InstrumentId::equity("SPY")));
        let qqq = inst.intern(tick(InstrumentId::equity("QQQ")));
        let dia = inst.intern(tick(InstrumentId::equity("DIA")));
        let t0 = Timestamp::from_nanos(1_800_000_000_000_000_000);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let sim = SimVenue::new(
            VenueCapabilities::permissive(),
            inst,
            tx,
            Clock::starting_at(t0),
        )
        .with_cash(stratwright_core::Money(dec!(100000)));
        assert_eq!(format!("{sim:?}"), "SimVenue { .. }");
        let quote = |sym, ask: f64, size| {
            EventKind::Quote(Quote {
                sym,
                bid: ask - 0.1,
                ask,
                bid_size: 100.0,
                ask_size: size,
            })
        };
        let intent = |sym, side, qty, limit| OrderIntent {
            sym,
            side,
            qty: Qty(qty),
            kind: OrderKind::Limit {
                limit: Price(limit),
            },
            tif: TimeInForce::Day,
            extended_hours: false,
            position_intent: None,
        };
        let submit = |cid, sym, qty, limit| Command::Submit {
            strategy: StrategyId(0),
            cid,
            intent: intent(sym, Side::Buy, qty, limit),
        };
        let cid = ClientOrderId::from_random_bits;
        let state = |cid| {
            let sim = &sim;
            async move { sim.order_state(cid).await.unwrap() }
        };
        let fills = |st: &OrderState| -> Vec<Decimal> {
            st.updates
                .iter()
                .map(|u| match u {
                    OrderUpdate::Fill { cum_qty, .. } => cum_qty.0,
                    _ => Decimal::ZERO,
                })
                .collect()
        };
        let drain = |rx: &mut mpsc::UnboundedReceiver<EventKind>| {
            let mut n = 0;
            while rx.try_recv().is_ok() {
                n += 1;
            }
            n
        };

        // 3 bought one at a time: open until the third.
        assert_eq!(state(cid(1)).await, None, "never sent");
        sim.execute(&submit(cid(1), spy, dec!(3), dec!(500)))
            .await
            .unwrap();
        let st = state(cid(1)).await.unwrap();
        assert_eq!(
            (st.updates.clone(), st.open),
            (vec![OrderUpdate::Accepted], true)
        );
        for (n, open) in [(1, true), (2, true), (3, false)] {
            sim.market(quote(spy, 500.0, 1.0));
            let st = state(cid(1)).await.unwrap();
            assert_eq!(
                fills(&st),
                [Decimal::ZERO, Decimal::from(n)],
                "the latest fill"
            );
            assert_eq!(st.open, open, "{n} of 3");
        }

        // Canceled, and replaced: both over; the replacement open until
        // it fills its own quantity.
        sim.execute(&submit(cid(2), spy, dec!(1), dec!(450)))
            .await
            .unwrap();
        sim.execute(&Command::Cancel {
            strategy: StrategyId(0),
            cid: cid(2),
        })
        .await
        .unwrap();
        assert!(!state(cid(2)).await.unwrap().open);
        sim.execute(&submit(cid(3), spy, dec!(5), dec!(450)))
            .await
            .unwrap();
        sim.execute(&Command::Replace {
            strategy: StrategyId(0),
            cid: cid(3),
            new_cid: cid(4),
            qty: Qty(dec!(1)),
            kind: OrderKind::Limit {
                limit: Price(dec!(460)),
            },
        })
        .await
        .unwrap();
        let old = state(cid(3)).await.unwrap();
        assert!(!old.open);
        assert!(
            old.updates
                .contains(&OrderUpdate::Replaced { new_cid: cid(4) })
        );
        assert!(state(cid(4)).await.unwrap().open);

        // Offline: nothing reported. The replacement fills; back online,
        // every order's history comes again.
        assert!(drain(&mut rx) > 0);
        sim.set_connected(false);
        sim.market(quote(spy, 459.0, 100.0));
        assert_eq!(drain(&mut rx), 0, "nothing while disconnected");
        assert!(!state(cid(4)).await.unwrap().open, "filled its 1");
        sim.set_connected(true);
        let replayed: usize = [1, 2, 3, 4]
            .into_iter()
            .map(|c| sim.inner.lock().unwrap().history[&cid(c)].len())
            .sum();
        assert_eq!(drain(&mut rx), replayed);

        // A combo: each leg open until it fills its own quantity.
        sim.market(quote(qqq, 400.0, 100.0));
        sim.execute(&Command::SubmitCombo {
            strategy: StrategyId(0),
            combo: cid(5),
            legs: vec![
                (cid(5), intent(qqq, Side::Buy, dec!(2), dec!(401))),
                (cid(6), intent(spy, Side::Sell, dec!(2), dec!(1))),
            ],
            units: Qty(dec!(1)),
            net_limit: None,
            tif: TimeInForce::Day,
        })
        .await
        .unwrap();
        for leg in [5, 6] {
            let st = state(cid(leg)).await.unwrap();
            assert_eq!(fills(&st).last(), Some(&dec!(2)), "leg {leg}");
            assert!(!st.open, "leg {leg}");
        }

        // Held: SPY 3 + 1 - 2 and QQQ 2; DIA never traded.
        let snap = sim.snapshot().await.unwrap();
        assert_eq!(
            snap.positions,
            vec![
                (InstrumentId::equity("SPY"), dec!(2)),
                (InstrumentId::equity("QQQ"), dec!(2)),
            ]
        );
        let _ = dia;
        let dry = DryRun::new(Arc::new(Recorder::default()), sim);
        assert_eq!(format!("{dry:?}"), "DryRun { .. }");
        assert_eq!(dry.snapshot().await.unwrap(), snap);
        assert_eq!(
            dry.order_state(cid(1)).await.unwrap().map(|s| s.open),
            Some(false)
        );
    }

    /// A real venue quoting from a table whatever it is asked for, plus,
    /// always, a call nobody asked about. It records every request and,
    /// with `hold`, answers each only once notified.
    #[derive(Default)]
    struct Quoter {
        table: Mutex<BTreeMap<SymbolId, (f64, f64)>>,
        asked: Mutex<Vec<Vec<SymbolId>>>,
        hold: Option<tokio::sync::Notify>,
        down: std::sync::atomic::AtomicBool,
    }

    const PUT: SymbolId = SymbolId(1);
    const CALL: SymbolId = SymbolId(2);

    impl Venue for Quoter {
        async fn execute(&self, _cmd: &Command) -> Result<(), VenueError> {
            Ok(())
        }
        async fn answer(&self, req: &DataRequest) -> DataPayload {
            let DataRequest::Quotes { syms } = req else {
                return DataPayload::Error("quotes only".into());
            };
            self.asked.lock().unwrap().push(syms.clone());
            if let Some(n) = &self.hold {
                n.notified().await;
            }
            if self.down.load(Relaxed) {
                return DataPayload::Error("503".into());
            }
            let t = self.table.lock().unwrap();
            let q = |sym: SymbolId, (bid, ask): (f64, f64)| {
                stratwright_core::QuoteAt::new(
                    Quote {
                        sym,
                        bid,
                        ask,
                        bid_size: 10.0,
                        ask_size: 10.0,
                    },
                    None,
                )
            };
            let mut out: Vec<_> = syms
                .iter()
                .filter_map(|s| t.get(s).map(|px| q(*s, *px)))
                .collect();
            out.push(q(CALL, (1.0, 1.2)));
            DataPayload::Quotes(out)
        }
        async fn snapshot(&self) -> Result<Snapshot, VenueError> {
            Ok(Snapshot::default())
        }
        async fn order_state(&self, _: ClientOrderId) -> Result<Option<OrderState>, VenueError> {
            Ok(None)
        }
    }

    /// SPY, a put and a call, on an in-process venue with 10,000.
    fn quoted(data: Quoter) -> (Arc<DryRun<Quoter>>, mpsc::UnboundedReceiver<EventKind>) {
        let mut inst = Instruments::new();
        inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
        for occ in ["SPY270115P00500000", "SPY270115C00600000"] {
            inst.intern(Instrument::with_defaults(
                InstrumentId::parse_occ(occ).unwrap(),
            ));
        }
        let clock = Clock::starting_at(Timestamp::from_nanos(1_800_000_000_000_000_000));
        let (tx, rx) = mpsc::unbounded_channel();
        let sim = SimVenue::new(VenueCapabilities::permissive(), inst, tx, clock)
            .with_cash(stratwright_core::Money(dec!(10000)));
        (Arc::new(DryRun::new(Arc::new(data), sim)), rx)
    }

    fn limit(cid: u128, sym: SymbolId, side: Side, px: Decimal) -> Command {
        Command::Submit {
            strategy: StrategyId(0),
            cid: ClientOrderId::from_random_bits(cid),
            intent: OrderIntent {
                sym,
                side,
                qty: Qty(dec!(1)),
                kind: OrderKind::Limit { limit: Price(px) },
                tif: TimeInForce::Gtc,
                extended_hours: false,
                position_intent: None,
            },
        }
    }

    fn fills(rx: &mut mpsc::UnboundedReceiver<EventKind>) -> Vec<(ClientOrderId, OrderUpdate)> {
        let mut out = vec![];
        while let Ok(ev) = rx.try_recv() {
            if let EventKind::Order(o) = ev
                && matches!(o.update, OrderUpdate::Fill { .. })
            {
                out.push((o.cid, o.update));
            }
        }
        out
    }

    async fn put_mark(v: &DryRun<Quoter>) -> Option<Price> {
        let DataPayload::Account(a) = v.answer(&DataRequest::Account).await else {
            panic!("no account");
        };
        a.positions
            .iter()
            .find(|p| p.sym == Some(PUT))
            .and_then(|p| p.current_price)
    }

    #[tokio::test]
    async fn a_dry_run_polls_quotes_for_what_its_venue_works_or_holds_and_nobody_streams() {
        let (v, mut rx) = quoted(Quoter::default());
        let data = v.data.clone();
        let set = |sym, bid, ask| data.table.lock().unwrap().insert(sym, (bid, ask));
        let asked = || data.asked.lock().unwrap().clone();

        // Nothing worked or held: the real venue is not asked.
        assert_eq!(v.poll_venue_quotes().await, 0);
        // A SPY buy rests, but SPY is streamed.
        v.execute(&Command::Subscribe { sym: SymbolId(0) })
            .await
            .unwrap();
        v.execute(&limit(1, SymbolId(0), Side::Buy, dec!(400)))
            .await
            .unwrap();
        assert_eq!(v.poll_venue_quotes().await, 0);
        assert!(asked().is_empty());

        // A put sell at 2.00: polled, and the unasked call dropped.
        let sell = limit(2, PUT, Side::Sell, dec!(2));
        v.execute(&sell).await.unwrap();
        set(PUT, 1.9, 2.1);
        assert_eq!(v.poll_venue_quotes().await, 1);
        assert_eq!(asked(), vec![vec![PUT]]);
        assert!(fills(&mut rx).is_empty(), "a 1.90 bid is under the limit");
        set(PUT, 2.05, 2.2);
        assert_eq!(v.poll_venue_quotes().await, 1);
        let f = fills(&mut rx);
        assert_eq!(f.len(), 1);
        assert!(matches!(
            &f[0],
            (c, OrderUpdate::Fill { cum_qty, avg_px, .. })
                if *c == ClientOrderId::from_random_bits(2)
                    && *cum_qty == Qty(dec!(1))
                    && *avg_px == Price(dec!(2))
        ));
        assert_eq!(put_mark(&v).await, Some(Price(dec!(2.125))));

        // Held, it is still polled: its mark follows.
        set(PUT, 2.5, 2.7);
        assert_eq!(v.poll_venue_quotes().await, 1);
        assert_eq!(asked().len(), 3);
        assert_eq!(put_mark(&v).await, Some(Price(dec!(2.6))));
        // A quote not two-sided is dropped: the mark stays.
        for (bid, ask) in [(3.0, 2.9), (0.0, 0.05), (0.0, 0.0), (f64::NAN, 3.0)] {
            set(PUT, bid, ask);
            assert_eq!(v.poll_venue_quotes().await, 0);
        }
        assert_eq!(put_mark(&v).await, Some(Price(dec!(2.6))));
        // The real venue failing shows nothing.
        data.down.store(true, Relaxed);
        assert_eq!(v.poll_venue_quotes().await, 0);
        data.down.store(false, Relaxed);
        // A buy-back at 2.80 fills on arrival against the 2.70 ask (at the
        // limit, as the touch model fills).
        v.execute(&limit(3, PUT, Side::Buy, dec!(2.8)))
            .await
            .unwrap();
        let f = fills(&mut rx);
        assert_eq!(f.len(), 1);
        assert_eq!(f[0].0, ClientOrderId::from_random_bits(3));
        // Flat with nothing working on it: no longer polled.
        let n = asked().len();
        assert_eq!(v.poll_venue_quotes().await, 0);
        assert_eq!(asked().len(), n);
        assert_eq!(v.venue_quotes(), 3);

        // Worked again but subscribed: streamed, so not polled.
        set(PUT, 2.5, 2.7);
        v.execute(&limit(4, PUT, Side::Sell, dec!(9)))
            .await
            .unwrap();
        assert_eq!(v.poll_venue_quotes().await, 1);
        v.execute(&Command::Subscribe { sym: PUT }).await.unwrap();
        assert_eq!(v.poll_venue_quotes().await, 0);
        assert_eq!(asked().len(), n + 1);
        assert_eq!(v.venue_quotes(), 4);
        // Strategies never saw a put quote: only order reports went out.
        while let Ok(ev) = rx.try_recv() {
            assert!(matches!(ev, EventKind::Order(_)), "{ev:?}");
        }
    }

    #[tokio::test]
    async fn a_symbol_subscribed_while_its_quotes_are_asked_for_is_not_shown_them() {
        let (v, mut rx) = quoted(Quoter {
            hold: Some(tokio::sync::Notify::new()),
            ..Quoter::default()
        });
        v.data.table.lock().unwrap().insert(PUT, (2.05, 2.2));
        v.execute(&limit(1, PUT, Side::Sell, dec!(2)))
            .await
            .unwrap();
        let poll = tokio::spawn({
            let v = v.clone();
            async move { v.poll_venue_quotes().await }
        });
        for _ in 0..1000 {
            if !v.data.asked.lock().unwrap().is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(v.data.asked.lock().unwrap().len(), 1, "asked");
        v.execute(&Command::Subscribe { sym: PUT }).await.unwrap();
        v.data.hold.as_ref().unwrap().notify_one();
        assert_eq!(poll.await.unwrap(), 0);
        assert!(fills(&mut rx).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn venue_quotes_are_polled_on_schedule() {
        let (v, mut rx) = quoted(Quoter::default());
        v.data.table.lock().unwrap().insert(PUT, (1.9, 2.1));
        v.execute(&limit(1, PUT, Side::Sell, dec!(2)))
            .await
            .unwrap();
        let task = v.spawn_venue_quotes(Duration::from_secs(5));
        tokio::time::sleep(Duration::from_secs(4)).await;
        assert!(v.data.asked.lock().unwrap().is_empty(), "not before 5 s");
        tokio::time::sleep(Duration::from_secs(7)).await;
        assert_eq!(v.data.asked.lock().unwrap().len(), 2);
        v.data.table.lock().unwrap().insert(PUT, (2.05, 2.2));
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(fills(&mut rx).len(), 1);
        task.abort();
    }
}
