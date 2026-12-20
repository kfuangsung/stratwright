//! The backtest driver: one thread, one engine, one SimBroker, a merged feed.

use std::{
    collections::{BTreeSet, VecDeque},
    sync::Arc,
    time::Duration,
};

use stratwright_core::{
    Command, DataPayload, DataRequest, Event, EventKind, Feed, Instruments, LogLevel, Quote,
    SessionPhase, StrategyId, SymbolId, Timestamp,
};
use stratwright_engine::{Engine, EngineError};

use crate::{
    broker::SimBroker,
    merge::Merge,
    metrics::{Recorder, Report},
};

/// Data beyond the feeds: answers to `Ctx::request`, and quotes made up on
/// the fly (a modelled option chain). Implementations must never use data
/// stamped after the time they are asked at: that would be lookahead.
pub trait DataProvider: std::fmt::Debug {
    /// `None` leaves the request to the driver, which answers `Quotes` from
    /// the venue's latest quotes and anything else with an error.
    fn answer(
        &mut self,
        now: Timestamp,
        req: &DataRequest,
        instruments: &Instruments,
    ) -> Option<DataPayload>;

    /// Quotes to deliver at `ev`'s time, just before it, for the symbols
    /// strategies subscribe to. Called once per feed event, when it is next.
    fn quotes_before(
        &mut self,
        _ev: &Event,
        _subscribed: &BTreeSet<SymbolId>,
        _instruments: &Instruments,
    ) -> Vec<Quote> {
        Vec::new()
    }

    /// Quotes the venue sees at `ev`'s time, just before it, for
    /// `interest`: the symbols no strategy subscribes to that the venue has
    /// a working order in, an order on its way, or a position
    /// ([`SimBroker::interest`]). They reach the venue only (its fills, its
    /// marks, its account replies), never strategies: live, the venue knows
    /// the quotes of contracts no one streams. A strategy that never
    /// subscribes and reads quotes through requests trades as it would
    /// live. Called once per feed event, after
    /// [`quotes_before`](Self::quotes_before); quotes for other symbols are
    /// ignored.
    fn venue_quotes(
        &mut self,
        _ev: &Event,
        _interest: &BTreeSet<SymbolId>,
        _instruments: &Instruments,
    ) -> Vec<Quote> {
        Vec::new()
    }
}

/// The default: only what the feeds and the venue have.
#[derive(Debug, Default)]
pub struct NoData;

impl DataProvider for NoData {
    fn answer(&mut self, _: Timestamp, _: &DataRequest, _: &Instruments) -> Option<DataPayload> {
        None
    }
}

/// A log line a strategy (or the engine) emitted.
#[derive(Debug, Clone, PartialEq)]
pub struct LogLine {
    pub ts: Timestamp,
    pub strategy: Option<StrategyId>,
    pub level: LogLevel,
    pub msg: String,
}

#[derive(Debug)]
pub struct Backtest {
    engine: Engine,
    broker: SimBroker,
    feeds: Merge,
    data: Box<dyn DataProvider>,
    /// Replies to data requests, delivered like order reports.
    replies: VecDeque<Event>,
    /// The next market event, taken from the feeds (or `synth`) and already
    /// shown to the broker; stepped once its reports are delivered.
    staged: Option<Event>,
    /// Quotes the data provider made for the feed event at the head.
    synth: VecDeque<Event>,
    /// The provider has been asked about the event at the head of `feeds`.
    modeled: bool,
    /// A provider was given ([`Backtest::with_data`]): the default never
    /// has venue quotes, so it is not asked.
    venue_data: bool,
    subscribed: BTreeSet<SymbolId>,
    recorder: Recorder,
    journal: Vec<(Timestamp, Command)>,
    logs: Vec<LogLine>,
    events: u64,
    /// Quotes shown to the venue alone ([`DataProvider::venue_quotes`]).
    venue_quotes: u64,
    initial_cash: f64,
    /// Nothing after this is processed (see [`Backtest::until`]).
    until: Option<Timestamp>,
}

impl Backtest {
    /// The venue's books start with the engine's cash, as a live engine
    /// starts from the venue's.
    pub fn new(engine: Engine, mut broker: SimBroker, feeds: Merge) -> Self {
        let initial_cash = engine.ledger().cash().to_f64();
        if broker.fills().is_empty() {
            broker.set_cash(engine.ledger().cash());
        }
        Self {
            engine,
            broker,
            feeds,
            data: Box::new(NoData),
            replies: VecDeque::new(),
            staged: None,
            synth: VecDeque::new(),
            modeled: false,
            venue_data: false,
            subscribed: BTreeSet::new(),
            recorder: Recorder::default(),
            journal: Vec::new(),
            logs: Vec::new(),
            events: 0,
            venue_quotes: 0,
            initial_cash,
            until: None,
        }
    }

    /// Ends the run once the next item (market data, an order report or
    /// data reply, a timer, a command reaching the venue) is after `ts`.
    /// Items at `ts` are processed. The strategies are still stopped, at
    /// the last instant processed. Without it the run ends only when
    /// nothing is left, which a strategy with a repeating timer never
    /// allows.
    pub fn until(mut self, ts: Timestamp) -> Self {
        self.until = Some(ts);
        self
    }

    pub fn with_data(mut self, data: Box<dyn DataProvider>) -> Self {
        self.data = data;
        self.venue_data = true;
        self
    }

    pub fn engine(&self) -> &Engine {
        &self.engine
    }

    pub fn broker(&self) -> &SimBroker {
        &self.broker
    }

    /// Every command the engine emitted, with the time it was sent.
    pub fn journal(&self) -> &[(Timestamp, Command)] {
        &self.journal
    }

    pub fn logs(&self) -> &[LogLine] {
        &self.logs
    }

    /// The decisions strategies recorded, in order.
    pub fn decisions(
        &self,
    ) -> impl Iterator<Item = (Timestamp, StrategyId, &stratwright_core::Decision)> {
        self.journal.iter().filter_map(|(ts, c)| match c {
            Command::Decision { strategy, decision } => Some((*ts, *strategy, decision)),
            _ => None,
        })
    }

    /// Market, order and reply events stepped through the engine.
    pub fn events(&self) -> u64 {
        self.events
    }

    /// Quotes shown to the venue alone ([`DataProvider::venue_quotes`]).
    pub fn venue_quotes(&self) -> u64 {
        self.venue_quotes
    }

    fn dispatch(&mut self, now: Timestamp, cmds: Vec<Command>) {
        for c in cmds {
            match &c {
                Command::Submit { .. }
                | Command::SubmitCombo { .. }
                | Command::Register { .. }
                | Command::Cancel { .. }
                | Command::Replace { .. } => self.broker.send(now, &c),
                Command::Request { req, request, .. } => {
                    let payload = self
                        .data
                        .answer(now, request, self.broker.instruments())
                        .unwrap_or_else(|| match request {
                            DataRequest::Quotes { syms } => DataPayload::Quotes(
                                syms.iter()
                                    .filter_map(|s| self.broker.latest_quote_at(*s))
                                    .collect(),
                            ),
                            DataRequest::Account => {
                                DataPayload::Account(self.broker.account_snapshot(now))
                            }
                            _ => DataPayload::Error(
                                "no historical data provider in this backtest".into(),
                            ),
                        });
                    self.replies.push_back(Event::new(
                        now,
                        EventKind::Data(stratwright_core::DataEvent {
                            req: *req,
                            payload: Arc::new(payload),
                        }),
                    ));
                }
                Command::Log {
                    strategy,
                    level,
                    msg,
                } => self.logs.push(LogLine {
                    ts: now,
                    strategy: *strategy,
                    level: *level,
                    msg: msg.clone(),
                }),
                Command::Subscribe { sym } => {
                    self.subscribed.insert(*sym);
                }
                Command::Decision { .. } => {}
            }
            self.journal.push((now, c));
        }
    }

    fn step(&mut self, ev: &Event) -> Result<(), EngineError> {
        if let EventKind::Session(s) = &ev.kind
            && s.phase == SessionPhase::Close
        {
            self.recorder.saw_close();
        }
        let cmds = self.engine.step(ev)?.to_vec();
        self.events += 1;
        self.dispatch(ev.ts, cmds);
        Ok(())
    }

    /// Runs to the end of the feeds (or to [`Backtest::until`]), then
    /// stops the strategies.
    pub fn run(mut self) -> Result<Finished, EngineError> {
        let t0 = self
            .feeds
            .peek_key()
            .map(|(t, _)| t)
            .unwrap_or(Timestamp::from_nanos(0));
        let cmds = self.engine.start(t0)?.to_vec();
        self.dispatch(t0, cmds);
        let mut instant = t0;

        loop {
            let market = match &self.staged {
                Some(e) => Some((e.ts, e.priority())),
                None => {
                    let s = self.synth.front().map(|e| (e.ts, e.priority()));
                    [s, self.feeds.peek_key()].into_iter().flatten().min()
                }
            };
            let report = self
                .replies
                .front()
                .or(self.broker.peek_report())
                .map(|e| (e.ts, 2u8));
            let timer = self.engine.next_timer_at().map(|t| (t, 6u8));
            let next = [market, report, timer].into_iter().flatten().min();
            let arrival = self.broker.next_arrival();
            if let Some(until) = self.until
                && [next.map(|(t, _)| t), arrival]
                    .into_iter()
                    .flatten()
                    .min()
                    .is_some_and(|t| t > until)
            {
                break;
            }

            // Commands reach the venue before anything else at their instant.
            if let Some(a) = arrival
                && next.is_none_or(|(t, _)| a <= t)
            {
                self.end_instant(&mut instant, a);
                self.broker.arrive_until(a);
                continue;
            }
            let Some((ts, _)) = next else { break };
            self.end_instant(&mut instant, ts);

            if next == report {
                let ev = match self.replies.pop_front() {
                    Some(e) => e,
                    None => self.broker.pop_report().expect("peeked"),
                };
                self.step(&ev)?;
            } else if next == timer && next != market {
                // Fire the timers at `ts`; their commands leave 1 ns later.
                let cmds = self
                    .engine
                    .advance_to(ts.saturating_add(Duration::from_nanos(1)))?
                    .to_vec();
                let now = self.engine.now();
                self.dispatch(now, cmds);
            } else if let Some(ev) = self.staged.take() {
                self.step(&ev)?;
            } else {
                // The provider sees the feed event when it is next, with the
                // subscriptions as they stand now.
                if !self.modeled && self.synth.is_empty() {
                    self.modeled = true;
                    if let Some(head) = self.feeds.peek() {
                        let qs = self.data.quotes_before(
                            head,
                            &self.subscribed,
                            self.broker.instruments(),
                        );
                        let ts = head.ts;
                        self.synth
                            .extend(qs.into_iter().map(|q| Event::new(ts, EventKind::Quote(q))));
                        if self.venue_data && self.broker.has_interest_outside(&self.subscribed) {
                            let mut interest = self.broker.interest();
                            interest.retain(|s| !self.subscribed.contains(s));
                            let head = self.feeds.peek().expect("peeked");
                            let qs =
                                self.data
                                    .venue_quotes(head, &interest, self.broker.instruments());
                            // The venue's alone: fills they cause are
                            // reported before the feed event, as for any
                            // market event the venue sees first.
                            for q in qs.into_iter().filter(|q| interest.contains(&q.sym)) {
                                self.venue_quotes += 1;
                                self.broker.on_market(&Event::new(ts, EventKind::Quote(q)));
                            }
                        }
                        if !self.synth.is_empty() {
                            continue;
                        }
                    }
                }
                let from_synth = match (self.synth.front(), self.feeds.peek_key()) {
                    (Some(s), Some(f)) => (s.ts, s.priority()) <= f,
                    (Some(_), None) => true,
                    _ => false,
                };
                let ev = if from_synth {
                    self.synth.pop_front().expect("checked")
                } else {
                    self.modeled = false;
                    self.feeds.next().expect("peeked")
                };
                // Let the broker see the market event first: fills it causes
                // are reported (priority 2) before the event is stepped.
                self.broker.on_market(&ev);
                self.staged = Some(ev);
            }
        }
        self.end_instant(&mut instant, Timestamp::from_nanos(i64::MAX));
        let end = self.engine.now();
        let cmds = self.engine.stop(end)?.to_vec();
        self.dispatch(end, cmds);
        let report = Report::build(
            self.initial_cash,
            &self.recorder,
            self.engine.ledger(),
            self.broker.fills(),
            self.engine.halted().map(str::to_owned),
        );
        Ok(Finished { bt: self, report })
    }

    /// Called whenever processing moves past `instant`. Equity is valued
    /// at the venue's mark, from all it has seen (streams and venue
    /// quotes), as a live account values it; else at the engine's, from
    /// data replies. For what strategies stream the two are one: both see
    /// the stream. A position marked by neither (its book one-sided, as a
    /// far-from-the-money option's often is) is valued at what it could be
    /// closed at, by the venue's quote, else the engine's: a long at the
    /// bid (zero with no bid), a short at the ask.
    fn end_instant(&mut self, instant: &mut Timestamp, next: Timestamp) {
        if next > *instant {
            let (broker, market) = (&self.broker, self.engine.market());
            let ledger = self.engine.ledger();
            let mark = |s: SymbolId| {
                broker
                    .mark(s)
                    .or_else(|| market.mark(s).and_then(stratwright_core::Price::from_f64))
                    .or_else(|| {
                        let qty = ledger.qty(s);
                        broker.close_mark(s, qty).or_else(|| {
                            let q = market.quote(s)?;
                            crate::broker::close_px(q.close_price(!qty.0.is_sign_negative())?)
                        })
                    })
            };
            self.recorder
                .end_instant(*instant, next, self.engine.ledger(), mark);
            *instant = next;
        }
    }
}

/// A completed run: the final state and the report.
#[derive(Debug)]
pub struct Finished {
    pub bt: Backtest,
    pub report: Report,
}
