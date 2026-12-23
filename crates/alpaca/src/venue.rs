//! The live Alpaca adapter, on the **paper** account only.
//!
//! - [`AlpacaVenue::connect_paper`] refuses live keys and any account whose
//!   number does not start with `PA`.
//! - Orders: REST, with our `sw-` client ids. Cancels and replaces only
//!   ever name our own orders; there is no cancel-all or close-all here.
//! - Order reports: the trading stream, rebuilt after every disconnect and
//!   followed by a REST gap-fill of every order still open.
//! - Market data: the stock, crypto and option streams with alpacars'
//!   reconnect policy. Quotes go to the conflation slots; bars (stamped at
//!   their close), trades and session events to the market queue.
//! - [`PaperGuard`]: a last check on every new order (notional cap and the
//!   symbols this account leaves to other bots), behind the engine's own
//!   risk gate.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use alpacars::{
    data::{
        enums::{DataFeed, OptionsFeed},
        historical::{
            CryptoHistoricalDataClient, OptionHistoricalDataClient, StockHistoricalDataClient,
            crypto::{CryptoBarsRequest, CryptoLatestRequest},
            option::{OptionChainRequest, OptionLatestRequest},
            stock::{StockBarsRequest, StockLatestRequest},
        },
        live::{
            crypto::CryptoDataStream, option::OptionDataStream, stock::StockDataStream,
            websocket::ReconnectPolicy,
        },
    },
    error::AlpacaError,
    trading::{
        TradingClient,
        enums::{ContractType, QueryOrderStatus},
        models::Order,
        requests::{
            GetOptionContractsRequest, GetOrderByIdRequest, GetOrdersRequest, ReplaceOrderRequest,
        },
        stream::TradingStream,
    },
};
use rust_decimal::Decimal;
use stratwright_core::{
    AssetClass, ClientOrderId, Command, DataPayload, DataRequest, EventKind, Instrument,
    InstrumentId, Instruments, LogLevel, Money, OrderEvent, OrderIntent, Quote, QuoteAt,
    RejectReason, SessionEvent, SessionPhase, SymbolId, Timestamp,
};
use stratwright_live::{
    MarketTx, OrderState, Snapshot, Venue, VenueError, VenueOrder, parse_cid, render_cid,
};
use tokio::{sync::watch, task::JoinHandle};

use crate::{
    Credentials,
    map::{self, Class},
};

/// Alpaca's largest page of orders.
const OPEN_ORDERS_PAGE: u32 = 500;

/// The last check before an order leaves for the paper account.
#[derive(Debug, Clone)]
pub struct PaperGuard {
    pub max_order_notional: Money,
    /// Tickers (and option underlyings) this process must not trade:
    /// another bot's, on a shared paper account.
    pub blocked: BTreeSet<String>,
}

impl PaperGuard {
    /// Every check: the blocked roots, the position intent's side, and the
    /// notional cap. `px`: the limit price, else the latest quote's far
    /// touch.
    pub fn check(
        &self,
        inst: &Instrument,
        intent: &OrderIntent,
        px: Option<Decimal>,
    ) -> Result<(), RejectReason> {
        self.check_covered_close(inst, intent)?;
        let Some(px) = intent.kind.limit().map(|p| p.0).or(px) else {
            return Err(RejectReason::Risk(
                "paper guard: no price to size the order against".into(),
            ));
        };
        let notional = intent.qty.0 * px * Decimal::from(inst.multiplier);
        if notional > self.max_order_notional.0 {
            return Err(RejectReason::Risk(format!(
                "paper guard: notional {} over {}",
                notional.round_dp(2),
                self.max_order_notional.0
            )));
        }
        Ok(())
    }

    /// The checks a close the account's live position covers still takes
    /// (the adapter decides that): the blocked roots and the position
    /// intent's side. No notional cap, so a position can always be closed,
    /// however far the price has moved.
    pub fn check_covered_close(
        &self,
        inst: &Instrument,
        intent: &OrderIntent,
    ) -> Result<(), RejectReason> {
        let root = match &inst.id {
            InstrumentId::Equity { ticker } => ticker.as_str(),
            InstrumentId::EquityOption { underlying, .. } => underlying.as_str(),
            InstrumentId::Crypto { base, .. } => base.as_str(),
        };
        if self.blocked.contains(root) {
            return Err(RejectReason::Risk(format!(
                "paper guard: {root} is left to another bot"
            )));
        }
        if let Some(pi) = intent.position_intent
            && pi.side() != intent.side
        {
            return Err(RejectReason::Risk(format!(
                "paper guard: position intent {pi:?} disagrees with side {:?}",
                intent.side
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct AdapterConfig {
    pub guard: PaperGuard,
    pub stock_feed: DataFeed,
    /// Overrides for tests: REST base URL and trading stream URL.
    pub trading_url: Option<String>,
    pub trading_stream_url: Option<String>,
    /// Market data streams and session events. Off in tests.
    pub market_data: bool,
    /// Override for tests: the market-data REST base URL. When set, data
    /// requests (quotes, bars, chains) go there, even with `market_data`
    /// off; it starts no stream.
    pub data_url: Option<String>,
    /// Override for tests: the market-data streams' base URL
    /// (`ws://127.0.0.1:8080`), each stream at its own path under it:
    /// `/stocks`, `/crypto` and `/options`.
    pub data_stream_url: Option<String>,
    /// Price adjustment for equity bar requests (`Ctx::request(Bars)`)
    /// that name none themselves. Never defaulted (ADR-0005): with `None`,
    /// a request that names none is refused. Crypto bars have no
    /// adjustment.
    pub bar_adjustment: Option<stratwright_data::Adjustment>,
}

#[derive(Debug, Default)]
struct State {
    instruments: Instruments,
    by_symbol: BTreeMap<String, SymbolId>,
    /// cid ↔ Alpaca order id, for every order this process placed or saw.
    uuid: BTreeMap<ClientOrderId, uuid::Uuid>,
    cid: BTreeMap<uuid::Uuid, ClientOrderId>,
    /// Ours, not known to be closed: what a gap-fill asks about.
    open: BTreeSet<ClientOrderId>,
    /// Latest (bid, ask) per symbol, for the guard.
    touch: BTreeMap<SymbolId, (f64, f64)>,
    /// What each of our orders asked for, for replaces.
    intents: BTreeMap<ClientOrderId, OrderIntent>,
    /// Cumulative filled quantity last seen per order.
    cum: BTreeMap<ClientOrderId, Decimal>,
    /// Crypto positions as the venue last showed them (net of fees kept in
    /// the asset), per symbol.
    base: BTreeMap<SymbolId, Decimal>,
    /// Fill quantity since `base` (signed: buys add), and the buys alone.
    since: BTreeMap<SymbolId, (Decimal, Decimal)>,
    /// Combo leg → its multi-leg order at Alpaca.
    combo_parent: BTreeMap<ClientOrderId, uuid::Uuid>,
    /// Combo legs with a cancel in flight: a refusal answers only these.
    canceling: BTreeSet<ClientOrderId>,
    /// Replacements sent, with nothing reported on them yet: see
    /// [`AlpacaVenue::send`].
    unreported: BTreeSet<ClientOrderId>,
}

/// Called when the adapter cannot go on (refused credentials).
pub type OnFatal = Box<dyn Fn(String) + Send + Sync>;

/// Called with the adapter's notes for the operator: Alpaca's clock
/// unreadable for long, and readable again.
pub type OnNote = Box<dyn Fn(LogLevel, &str) + Send + Sync>;

/// How long Alpaca's clock may stay unreadable before a warning: until it
/// reads, no session is announced, so nothing that waits for an open
/// trades.
pub const CLOCK_WARN_AFTER: Duration = Duration::from_secs(600);

/// What Alpaca's clock last said of the US equity session, and whether it
/// can be read: see [`AlpacaVenue::session_clock`]. A monitor tells a shut
/// market (`open` false, `clock_at` recent) from a clock nobody can read
/// (`clock_at` old, `failing_since` set).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionClock {
    /// The market was open at the last read.
    pub open: bool,
    /// The session's scheduled close, while open.
    pub closes_at: Option<Timestamp>,
    /// The next open the clock gave.
    pub next_open: Option<Timestamp>,
    /// When the clock was last read (this machine's time); `None` before
    /// the first read.
    pub clock_at: Option<Timestamp>,
    /// Since when every read has failed; `None` while reads succeed.
    pub failing_since: Option<Timestamp>,
    /// The failure was warned of.
    warned: bool,
    /// How long reads may fail before a warning.
    warn_after: Duration,
}

impl Default for SessionClock {
    fn default() -> Self {
        Self {
            open: false,
            closes_at: None,
            next_open: None,
            clock_at: None,
            failing_since: None,
            warned: false,
            warn_after: CLOCK_WARN_AFTER,
        }
    }
}

impl SessionClock {
    /// Warns of a clock that fails for `d`, not [`CLOCK_WARN_AFTER`].
    pub fn warn_after(mut self, d: Duration) -> Self {
        self.warn_after = d;
        self
    }

    /// A read at `now`. A note if reads had failed long enough to warn.
    pub fn read(
        &mut self,
        now: Timestamp,
        open: bool,
        next_open: Timestamp,
        next_close: Timestamp,
    ) -> Option<(LogLevel, String)> {
        let note = self.failing_since.filter(|_| self.warned).map(|since| {
            (
                LogLevel::Info,
                format!(
                    "Alpaca's clock reads again, after {} minutes",
                    now.since(since).unwrap_or_default().as_secs() / 60
                ),
            )
        });
        *self = Self {
            open,
            closes_at: open.then_some(next_close),
            next_open: Some(next_open),
            clock_at: Some(now),
            failing_since: None,
            warned: false,
            warn_after: self.warn_after,
        };
        note
    }

    /// A failed read at `now`: a warning, once, when reads have failed for
    /// [`CLOCK_WARN_AFTER`] (or as set). What the clock said before stays.
    pub fn failed(&mut self, now: Timestamp, why: &str) -> Option<(LogLevel, String)> {
        let since = *self.failing_since.get_or_insert(now);
        let long = now.since(since).unwrap_or_default();
        if self.warned || long < self.warn_after {
            return None;
        }
        self.warned = true;
        Some((
            LogLevel::Warn,
            format!(
                "Alpaca's clock has not been read for {} minutes ({why}): no session events \
                 until it is",
                long.as_secs() / 60
            ),
        ))
    }
}

pub struct AlpacaVenue {
    /// This adapter, for tasks spawned from `&self` methods.
    me: std::sync::Weak<AlpacaVenue>,
    /// Paper or live: which Alpaca hosts the defaults point at.
    paper: bool,
    trading: TradingClient,
    stocks: Option<StockHistoricalDataClient>,
    crypto: Option<CryptoHistoricalDataClient>,
    options: Option<OptionHistoricalDataClient>,
    creds: Credentials,
    cfg: AdapterConfig,
    reports: tokio::sync::mpsc::UnboundedSender<EventKind>,
    market: MarketTx,
    st: Mutex<State>,
    subs: watch::Sender<BTreeSet<SymbolId>>,
    fatal: Mutex<Option<OnFatal>>,
    note: Mutex<Option<OnNote>>,
    /// What Alpaca's clock last said ([`AlpacaVenue::session_clock`]).
    session: Mutex<SessionClock>,
    /// Serializes fee checks (the stream consumer and gap-fills both run them).
    fee_lock: tokio::sync::Mutex<()>,
    /// Times the trade-update stream was (re)connected.
    pub stream_starts: std::sync::atomic::AtomicU64,
    /// Wakes the option-activity poll early ([`Venue::poll_activity`]).
    activity_poke: tokio::sync::Notify,
}

impl std::fmt::Debug for AlpacaVenue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AlpacaVenue").finish_non_exhaustive()
    }
}

/// The most symbols Alpaca takes in one latest-option-quotes request.
const OPTION_QUOTES_PER_REQUEST: usize = 100;

fn now_ts() -> Timestamp {
    #[allow(clippy::disallowed_methods)] // the adapter is the live edge
    let t = jiff::Timestamp::now();
    Timestamp::from_jiff(t).unwrap_or(Timestamp::EPOCH)
}

impl AlpacaVenue {
    /// Connects to the paper account, or refuses. Live keys (`AK…`) and any
    /// account number not starting with `PA` are errors.
    pub async fn connect_paper(
        creds: Credentials,
        cfg: AdapterConfig,
        instruments: Instruments,
        reports: tokio::sync::mpsc::UnboundedSender<EventKind>,
        market: MarketTx,
    ) -> Result<Arc<Self>, String> {
        if !creds.is_paper_key() {
            return Err("refusing: not a paper key (paper keys start with PK)".into());
        }
        let trading = Self::client(&creds, &cfg, true)?;
        let acct = trading
            .get_account()
            .await
            .map_err(|e| format!("account: {e}"))?;
        let number = acct.account_number.unwrap_or_default();
        if !number.starts_with("PA") {
            return Err("refusing: the account is not a paper account".into());
        }
        Self::finish(trading, creds, cfg, instruments, reports, market, true).await
    }

    /// Connects to a **live, real-money** account, or refuses:
    /// - paper keys (`PK…`), and anything else that is not a live key (`AK…`);
    /// - a paper host as the trading URL, and any paper (`PA…`) account;
    /// - unless `confirm`, shown the account number and equity, says yes.
    ///   The CLI's `confirm` is a typed confirmation at a terminal.
    ///
    /// stratwright's own runs never call this (ADR-0008): it is built and
    /// tested against a mock only.
    pub async fn connect_live(
        creds: Credentials,
        cfg: AdapterConfig,
        instruments: Instruments,
        reports: tokio::sync::mpsc::UnboundedSender<EventKind>,
        market: MarketTx,
        confirm: impl FnOnce(&str, &str) -> bool,
    ) -> Result<Arc<Self>, String> {
        if creds.is_paper_key() || !creds.key_id.starts_with("AK") {
            return Err("refusing: not a live key (live keys start with AK)".into());
        }
        if cfg
            .trading_url
            .as_deref()
            .is_some_and(|u| u.contains(crate::PAPER_TRADING_HOST))
        {
            return Err("refusing: live mode with the paper trading URL".into());
        }
        let trading = Self::client(&creds, &cfg, false)?;
        let acct = trading
            .get_account()
            .await
            .map_err(|e| format!("account: {e}"))?;
        let number = acct.account_number.unwrap_or_default();
        if number.is_empty() || number.starts_with("PA") {
            return Err("refusing: live mode on a paper account".into());
        }
        let equity = acct.equity.unwrap_or_default();
        if !confirm(&number, &equity) {
            return Err("refusing: live trading was not confirmed".into());
        }
        Self::finish(trading, creds, cfg, instruments, reports, market, false).await
    }

    fn client(
        creds: &Credentials,
        cfg: &AdapterConfig,
        paper: bool,
    ) -> Result<TradingClient, String> {
        match &cfg.trading_url {
            Some(url) => TradingClient::new_with_url(&creds.key_id, &creds.secret, url),
            None => TradingClient::new(&creds.key_id, &creds.secret, paper),
        }
        .map_err(|e| e.to_string())
    }

    /// The account, its positions and its open orders, fetched together;
    /// a failure of any refuses the answer. Alpaca puts no time on them, so
    /// the snapshot is stamped when the last of the three arrived.
    async fn account(&self) -> DataPayload {
        let req = GetOrdersRequest {
            status: Some(QueryOrderStatus::Open),
            limit: Some(OPEN_ORDERS_PAGE),
            nested: Some(true),
            ..GetOrdersRequest::default()
        };
        let (acct, positions, orders) = tokio::join!(
            self.trading.get_account(),
            self.trading.get_all_positions(),
            self.trading.get_orders(Some(&req)),
        );
        #[allow(clippy::disallowed_methods)] // the live edge stamps the venue's answer
        let as_of = Timestamp::from_jiff(jiff::Timestamp::now());
        let (acct, positions, orders) = match (acct, positions, orders) {
            (Ok(a), Ok(p), Ok(o)) => (a, p, o),
            (Err(e), ..) | (_, Err(e), _) | (.., Err(e)) => {
                return DataPayload::Error(format!("account: {e}"));
            }
        };
        // A full page may not be all of them: refuse rather than under-count.
        if orders.len() >= OPEN_ORDERS_PAGE as usize {
            return DataPayload::Error(format!(
                "account: {OPEN_ORDERS_PAGE} or more open orders, more than one page"
            ));
        }
        let st = self.lock();
        DataPayload::Account(map::account_snapshot(
            &acct,
            &positions,
            &orders,
            &st.instruments,
            as_of,
        ))
    }

    /// Open interest and tradability per OCC symbol for the contracts `r`
    /// asks for, from the trading API's contract list, every page of it.
    async fn contract_info(
        &self,
        r: &stratwright_core::ChainRequest,
    ) -> Result<BTreeMap<String, map::ContractInfo>, String> {
        let bound = |k: Option<stratwright_core::Price>| k.map(|k| k.0.normalize().to_string());
        let mut req = GetOptionContractsRequest {
            underlying_symbols: Some(r.underlying.clone()),
            expiration_date_gte: Some(r.expiry_from),
            expiration_date_lte: Some(r.expiry_to),
            contract_type: r.right.map(|x| match x {
                stratwright_core::Right::Call => ContractType::Call,
                stratwright_core::Right::Put => ContractType::Put,
            }),
            strike_price_gte: bound(r.strike_min),
            strike_price_lte: bound(r.strike_max),
            // Alpaca's largest page.
            limit: Some(10_000),
            ..Default::default()
        };
        let mut out = BTreeMap::new();
        loop {
            let page = self
                .trading
                .get_option_contracts(&req)
                .await
                .map_err(|e| e.to_string())?;
            map::contract_info(&mut out, &page.option_contracts);
            match page.next_page_token {
                Some(t) if !t.is_empty() => {
                    if req.page_token.as_ref() == Some(&t) {
                        return Err("contract list repeated its page token".into());
                    }
                    req.page_token = Some(t);
                }
                _ => return Ok(out),
            }
        }
    }

    async fn finish(
        trading: TradingClient,
        creds: Credentials,
        cfg: AdapterConfig,
        instruments: Instruments,
        reports: tokio::sync::mpsc::UnboundedSender<EventKind>,
        market: MarketTx,
        paper: bool,
    ) -> Result<Arc<Self>, String> {
        let k = (Some(creds.key_id.as_str()), Some(creds.secret.as_str()));
        let e = |e: AlpacaError| e.to_string();
        let (stocks, crypto, options) = match (&cfg.data_url, cfg.market_data) {
            (Some(u), _) => {
                let (id, secret) = (creds.key_id.as_str(), creds.secret.as_str());
                (
                    Some(StockHistoricalDataClient::new_with_url(id, secret, u).map_err(e)?),
                    Some(CryptoHistoricalDataClient::new_with_url(id, secret, u).map_err(e)?),
                    Some(OptionHistoricalDataClient::new_with_url(id, secret, u).map_err(e)?),
                )
            }
            (None, true) => (
                Some(StockHistoricalDataClient::new(k.0, k.1, false).map_err(e)?),
                Some(CryptoHistoricalDataClient::new(k.0, k.1).map_err(e)?),
                Some(OptionHistoricalDataClient::new(k.0, k.1).map_err(e)?),
            ),
            (None, false) => (None, None, None),
        };
        let mut st = State::default();
        for (sym, inst) in instruments.iter() {
            if let Some(s) = map::symbol(&inst.id) {
                st.by_symbol.insert(s, sym);
            }
        }
        if let Ok(ps) = trading.get_all_positions().await {
            for p in ps {
                let Some(id) =
                    Class::of(&p.asset_class).and_then(|c| map::instrument(&p.symbol, c))
                else {
                    continue;
                };
                if let (Some(sym), Ok(q)) = (instruments.lookup(&id), p.qty.parse::<Decimal>()) {
                    st.base.insert(sym, q);
                }
            }
        }
        st.instruments = instruments;
        let (subs, _) = watch::channel(BTreeSet::new());
        Ok(Arc::new_cyclic(|me| Self {
            me: me.clone(),
            paper,
            trading,
            stocks,
            crypto,
            options,
            creds,
            cfg,
            reports,
            market,
            st: Mutex::new(st),
            subs,
            fatal: Mutex::new(None),
            note: Mutex::new(None),
            session: Mutex::new(SessionClock::default()),
            fee_lock: tokio::sync::Mutex::new(()),
            stream_starts: std::sync::atomic::AtomicU64::new(0),
            activity_poke: tokio::sync::Notify::new(),
        }))
    }

    /// Where to report a failure the adapter cannot recover from; the CLI
    /// wires this to the kill switch.
    pub fn on_fatal(&self, f: OnFatal) {
        *self.fatal.lock().expect("fatal lock") = Some(f);
    }

    /// Where to send the adapter's notes for the operator (see [`OnNote`]);
    /// the CLI wires this to its log, which notifies on a warning.
    pub fn on_note(&self, f: OnNote) {
        *self.note.lock().expect("note lock") = Some(f);
    }

    /// Warns of a clock that fails for `d`, not [`CLOCK_WARN_AFTER`].
    pub fn warn_clock_after(&self, d: Duration) {
        let mut s = self.session.lock().expect("session lock");
        *s = std::mem::take(&mut *s).warn_after(d);
    }

    /// What Alpaca's clock last said of the session, for a status page.
    pub fn session_clock(&self) -> SessionClock {
        self.session.lock().expect("session lock").clone()
    }

    fn noted(&self, note: Option<(LogLevel, String)>) {
        if let Some((level, msg)) = note
            && let Some(f) = self.note.lock().expect("note lock").as_ref()
        {
            f(level, &msg);
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.st.lock().expect("adapter state lock")
    }

    /// Reports `updates` on `cid`.
    ///
    /// Alpaca reports a crypto replacement as `new`, but an option one not
    /// at all (seen on paper): the old order's `replaced` is then the only
    /// word that the new one works. So a `Replaced` also accepts the
    /// replacement, unless something was already reported on it. The lock
    /// is held throughout, so that no other report on the replacement goes
    /// out between that check and the acceptance.
    fn send(&self, cid: ClientOrderId, updates: Vec<stratwright_core::OrderUpdate>) {
        use stratwright_core::OrderUpdate as U;
        let mut st = self.lock();
        if !updates.is_empty() {
            st.unreported.remove(&cid);
        }
        let report = |cid, update| {
            let _ = self
                .reports
                .send(EventKind::Order(OrderEvent { cid, update }));
        };
        for update in updates {
            if matches!(
                update,
                U::Canceled | U::Expired | U::Rejected(_) | U::Replaced { .. }
            ) {
                st.open.remove(&cid);
            }
            let replacement = match update {
                U::Replaced { new_cid } => Some(new_cid),
                _ => None,
            };
            report(cid, update);
            if let Some(n) = replacement
                && st.unreported.remove(&n)
            {
                report(n, U::Accepted);
            }
        }
    }

    /// Our client id for an Alpaca order id, asking Alpaca if we never saw it.
    async fn cid_of(&self, id: uuid::Uuid) -> Option<ClientOrderId> {
        if let Some(c) = self.lock().cid.get(&id) {
            return Some(*c);
        }
        let o = self.trading.get_order_by_id(&id, None).await.ok()?;
        let c = parse_cid(&o.client_order_id)?;
        self.remember(c, id);
        Some(c)
    }

    fn remember(&self, cid: ClientOrderId, id: uuid::Uuid) {
        let mut st = self.lock();
        st.uuid.insert(cid, id);
        st.cid.insert(id, cid);
    }

    async fn uuid_of(&self, cid: ClientOrderId) -> Result<uuid::Uuid, VenueError> {
        {
            let st = self.lock();
            if let Some(u) = st.combo_parent.get(&cid).or_else(|| st.uuid.get(&cid)) {
                return Ok(*u);
            }
        }
        match self.trading.get_order_by_client_id(&render_cid(cid)).await {
            Ok(o) => {
                self.remember(cid, o.id);
                Ok(o.id)
            }
            Err(e) if map::is_not_found(&e) => match self.combo_order(cid).await? {
                Some(o) => Ok(o.id),
                None => Err(VenueError::Rejected(RejectReason::Other(
                    "unknown order".into(),
                ))),
            },
            Err(e) => Err(map::venue_error(&e)),
        }
    }

    /// The multi-leg order a combo leg belongs to, legs nested: by the id
    /// we know, or (after a restart) by its leg ids among recent orders.
    async fn combo_order(&self, cid: ClientOrderId) -> Result<Option<Order>, VenueError> {
        let known = self.lock().combo_parent.get(&cid).copied();
        if let Some(id) = known {
            let nested = GetOrderByIdRequest { nested: Some(true) };
            return match self.trading.get_order_by_id(&id, Some(&nested)).await {
                Ok(o) => Ok(Some(o)),
                Err(e) if map::is_not_found(&e) => Ok(None),
                Err(e) => Err(map::venue_error(&e)),
            };
        }
        let req = GetOrdersRequest {
            status: Some(QueryOrderStatus::All),
            limit: Some(500),
            nested: Some(true),
            ..GetOrdersRequest::default()
        };
        let found = self
            .trading
            .get_orders(Some(&req))
            .await
            .map_err(|e| map::venue_error(&e))?
            .into_iter()
            .find(|o| map::parse_combo(&o.client_order_id).is_some_and(|c| c.contains(&cid)));
        if let Some(o) = &found {
            self.remember_combo(o);
        }
        Ok(found)
    }

    fn remember_combo(&self, o: &Order) {
        if let Some(cids) = map::parse_combo(&o.client_order_id) {
            let mut st = self.lock();
            for c in cids {
                st.combo_parent.insert(c, o.id);
            }
        }
    }

    /// Reports what a multi-leg order says about each leg (`only_open`:
    /// only legs not already closed by a newer report).
    fn send_combo(&self, o: &Order, cancel_refused: bool, only_open: bool) {
        let Some(states) = map::combo_states(o) else {
            eprintln!("multi-leg order {} came without its legs", o.id);
            return;
        };
        for (cid, s) in states {
            let mut updates = s.updates;
            {
                let mut st = self.lock();
                if only_open && !st.open.contains(&cid) {
                    continue;
                }
                if cancel_refused && s.open && st.canceling.remove(&cid) {
                    updates.push(stratwright_core::OrderUpdate::CancelRejected);
                }
                if !s.open {
                    st.open.remove(&cid);
                    st.canceling.remove(&cid);
                }
            }
            self.send(cid, updates);
        }
    }

    /// A trade update on one of our combos: legs nested, or asked for.
    async fn on_combo(&self, tu: &alpacars::trading::models::TradeUpdate) {
        self.remember_combo(&tu.order);
        let refused = matches!(
            tu.event,
            alpacars::trading::enums::TradeEvent::OrderCancelRejected
        );
        if tu.order.legs.is_some() {
            return self.send_combo(&tu.order, refused, false);
        }
        let nested = GetOrderByIdRequest { nested: Some(true) };
        match self
            .trading
            .get_order_by_id(&tu.order.id, Some(&nested))
            .await
        {
            Ok(o) => self.send_combo(&o, refused, false),
            Err(e) => eprintln!("multi-leg order {}: {e}", tu.order.id),
        }
    }

    async fn submit_combo(
        &self,
        legs: &[(ClientOrderId, OrderIntent)],
        units: stratwright_core::Qty,
        net_limit: Option<stratwright_core::Price>,
        tif: stratwright_core::TimeInForce,
    ) -> Result<(), VenueError> {
        let mut full = Vec::with_capacity(legs.len());
        for (cid, intent) in legs {
            let inst =
                self.lock()
                    .instruments
                    .get(intent.sym)
                    .cloned()
                    .ok_or(VenueError::Rejected(RejectReason::Other(
                        "unknown instrument".into(),
                    )))?;
            // Every leg on its own, at its far touch: the gross, not the net.
            self.guard(&inst, intent, Decimal::ZERO).await?;
            full.push((*cid, *intent, inst.id));
        }
        let (req, _) =
            map::combo_request(&full, units, net_limit, tif).map_err(VenueError::Rejected)?;
        self.lock().open.extend(legs.iter().map(|(c, _)| *c));
        match self.trading.submit_order(&req).await {
            Ok(o) => {
                let mut st = self.lock();
                for (c, _) in legs {
                    st.combo_parent.insert(*c, o.id);
                }
                Ok(())
            }
            Err(e) => {
                let v = map::venue_error(&e);
                if matches!(v, VenueError::Rejected(_) | VenueError::RateLimited) {
                    let mut st = self.lock();
                    for (c, _) in legs {
                        st.open.remove(c);
                    }
                }
                Err(v)
            }
        }
    }

    fn far_touch(&self, sym: SymbolId, buy: bool) -> Option<Decimal> {
        let (b, a) = *self.lock().touch.get(&sym)?;
        let px = if buy { a } else { b };
        stratwright_core::Price::from_f64(px).map(|p| p.0)
    }

    /// Starts the order-report stream (and, if configured, market data,
    /// session events and option expiry polling). Runs until aborted.
    pub fn spawn(self: &Arc<Self>) -> Vec<JoinHandle<()>> {
        let mut tasks = vec![tokio::spawn(self.clone().trade_updates())];
        if self.cfg.market_data {
            tasks.push(tokio::spawn(self.clone().market_streams()));
            tasks.push(self.spawn_sessions());
            tasks.push(self.spawn_option_activities());
        }
        tasks
    }

    /// The option-activity poll alone (see [`Venue::poll_activity`]): every
    /// 10 minutes and when asked, the option expiries, assignments and
    /// exercises on our contracts, as account events. [`spawn`](Self::spawn)
    /// starts it with market data.
    pub fn spawn_option_activities(self: &Arc<Self>) -> JoinHandle<()> {
        tokio::spawn(self.clone().option_activities())
    }

    /// The session events alone, from Alpaca's clock and calendar (PreOpen,
    /// Open with its scheduled open and close, Close), as market events.
    /// [`spawn`](Self::spawn) starts them with market data.
    pub fn spawn_sessions(self: &Arc<Self>) -> JoinHandle<()> {
        tokio::spawn(self.clone().sessions())
    }

    /// Order reports only: no market data streams (which another session
    /// on the same keys may hold), no sessions, no account activities.
    pub fn spawn_order_reports(self: &Arc<Self>) -> Vec<JoinHandle<()>> {
        vec![tokio::spawn(self.clone().trade_updates())]
    }

    /// Market data and session events only: no order reports, no account
    /// activities. For a dry run, whose orders never reach Alpaca.
    pub fn spawn_market_data(self: &Arc<Self>) -> Vec<JoinHandle<()>> {
        vec![
            tokio::spawn(self.clone().market_streams()),
            tokio::spawn(self.clone().sessions()),
        ]
    }

    /// Market data by REST polling instead of streams, every `every`:
    /// latest quotes for the subscribed symbols, and each new minute bar
    /// (equities and crypto) once; plus session events. For a dry run
    /// beside another session on the same keys: Alpaca allows one
    /// market-data stream per key (a second gets `406 connection limit
    /// exceeded`).
    pub fn spawn_polled_market_data(self: &Arc<Self>, every: Duration) -> Vec<JoinHandle<()>> {
        vec![
            tokio::spawn(self.clone().poll_market(every)),
            tokio::spawn(self.clone().sessions()),
        ]
    }

    async fn poll_market(self: Arc<Self>, every: Duration) {
        // The first bar seen per symbol only sets the mark: it may be old.
        let mut last_bar: BTreeMap<String, jiff::Timestamp> = BTreeMap::new();
        loop {
            tokio::time::sleep(every).await;
            let set: Vec<SymbolId> = self.subs.borrow().iter().copied().collect();
            if set.is_empty() {
                continue;
            }
            if let DataPayload::Quotes(qs) = self
                .answer(&DataRequest::Quotes { syms: set.clone() })
                .await
            {
                for q in qs.into_iter().map(|q| q.quote) {
                    if q.bid > 0.0 && q.ask >= q.bid {
                        self.note_touch(q.sym, q.bid, q.ask);
                        self.market.quote(q);
                    }
                }
            }
            let (mut eq, mut cr) = (vec![], vec![]);
            {
                let st = self.lock();
                for sym in &set {
                    let Some(inst) = st.instruments.get(*sym) else {
                        continue;
                    };
                    let Some(name) = map::symbol(&inst.id) else {
                        continue;
                    };
                    match inst.id.asset_class() {
                        AssetClass::Equity => eq.push(name),
                        AssetClass::Crypto => cr.push(name),
                        AssetClass::EquityOption => {}
                    }
                }
            }
            let mut bars = vec![];
            if let (Some(c), false) = (&self.stocks, eq.is_empty()) {
                let r = StockLatestRequest {
                    symbols: eq,
                    feed: Some(self.cfg.stock_feed.clone()),
                    currency: None,
                };
                if let Ok(m) = c.get_stock_latest_bar(&r).await {
                    bars.extend(m);
                }
            }
            if let (Some(c), false) = (&self.crypto, cr.is_empty()) {
                let r = CryptoLatestRequest {
                    symbols: cr,
                    loc: None,
                };
                if let Ok(m) = c.get_crypto_latest_bar(&r).await {
                    bars.extend(m);
                }
            }
            bars.sort_by(|a, b| a.0.cmp(&b.0));
            for (name, b) in bars {
                let seen = last_bar.insert(name.clone(), b.timestamp);
                if seen.is_some_and(|t| t != b.timestamp) {
                    self.on_bar(&name, b.open, b.high, b.low, b.close, b.volume);
                }
            }
        }
    }

    /// Every 10 minutes, and when asked ([`Venue::poll_activity`]: the
    /// reconciler holds a mismatch), reports the option expiries,
    /// assignments and exercises of the last 7 days on our contracts (see
    /// [`map::option_events`]). Alpaca books them overnight as account
    /// activities; nothing streams them. Each is sent once per process;
    /// after a restart the engine skips the ones it already applied, by
    /// their activity id.
    async fn option_activities(self: Arc<Self>) {
        use alpacars::trading::{enums::ActivityType, requests::GetAccountActivitiesRequest};
        let mut sent: BTreeSet<String> = BTreeSet::new();
        loop {
            let after = now_ts()
                .saturating_sub(Duration::from_secs(7 * 86_400))
                .to_jiff()
                .ok();
            let req = GetAccountActivitiesRequest {
                activity_types: Some(vec![
                    ActivityType::Opexp,
                    ActivityType::Opasn,
                    ActivityType::Opexc,
                ]),
                after,
                page_size: Some(100),
                ..Default::default()
            };
            if let Ok(acts) = self.trading.get_account_activities(Some(&req)).await {
                let (events, skipped) = {
                    let st = self.lock();
                    map::option_events(&acts, &st.instruments, &self.cfg.guard.blocked)
                };
                for e in events {
                    if let stratwright_core::AccountEvent::OptionExpiry {
                        venue_ref: Some(r), ..
                    } = &e
                        && sent.insert(r.clone())
                    {
                        let _ = self.reports.send(EventKind::Account(e));
                    }
                }
                for s in skipped {
                    if sent.insert(s.clone()) {
                        eprintln!("option activity not booked: {s}");
                    }
                }
            }
            tokio::select! {
                () = tokio::time::sleep(Duration::from_secs(600)) => {}
                () = self.activity_poke.notified() => {}
            }
        }
    }

    async fn trade_updates(self: Arc<Self>) {
        // One consumer, in arrival order: a fill must never overtake its
        // order's acknowledgement.
        let (tx, mut rx) =
            tokio::sync::mpsc::unbounded_channel::<alpacars::trading::models::TradeUpdate>();
        let me = self.clone();
        tokio::spawn(async move {
            while let Some(tu) = rx.recv().await {
                if map::parse_combo(&tu.order.client_order_id).is_some() {
                    me.on_combo(&tu).await;
                    continue;
                }
                // Replaced needs the new order's client id, which may need
                // a REST lookup.
                let by = match tu.order.replaced_by {
                    Some(id) => me.cid_of(id).await,
                    None => None,
                };
                if let Some((cid, u)) = map::trade_update(&tu, by) {
                    me.remember(cid, tu.order.id);
                    let filled = me.record_fill(cid, &tu.order);
                    me.send(cid, u);
                    me.after_fill(cid, filled).await;
                }
            }
        });
        let mut backoff = Duration::from_secs(1);
        loop {
            let mut s = match &self.cfg.trading_stream_url {
                Some(u) => TradingStream::new_with_url(&self.creds.key_id, &self.creds.secret, u),
                None => TradingStream::new(&self.creds.key_id, &self.creds.secret, self.paper),
            };
            let tx = tx.clone();
            s.subscribe_trade_updates(move |tu| {
                let _ = tx.send(tu);
            });
            self.stream_starts
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let stream = Arc::new(s);
            let run = tokio::spawn({
                let s = stream.clone();
                async move { s.run().await }
            });
            // Whatever happened while we were not listening: ask about every
            // order still open.
            tokio::time::sleep(Duration::from_secs(2)).await;
            self.gap_fill().await;
            match run.await {
                Ok(Err(AlpacaError::InvalidCredentials(_))) => {
                    // Nothing will work: stop new orders and say why.
                    if let Some(f) = &*self.fatal.lock().expect("fatal lock") {
                        f("trading stream refused the credentials".into());
                    }
                    return;
                }
                Ok(Ok(())) => backoff = Duration::from_secs(1),
                _ => {}
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(60));
        }
    }

    /// Reports the state of every order we believe open.
    pub async fn gap_fill(&self) {
        let (open, combos): (Vec<ClientOrderId>, BTreeSet<uuid::Uuid>) = {
            let st = self.lock();
            let combos = st
                .open
                .iter()
                .filter_map(|c| st.combo_parent.get(c).copied())
                .collect();
            let single = st
                .open
                .iter()
                .filter(|c| !st.combo_parent.contains_key(c))
                .copied()
                .collect();
            (single, combos)
        };
        let nested = GetOrderByIdRequest { nested: Some(true) };
        for id in combos {
            if let Ok(o) = self.trading.get_order_by_id(&id, Some(&nested)).await {
                self.send_combo(&o, false, true);
            }
        }
        for cid in open {
            let Ok(o) = self.trading.get_order_by_client_id(&render_cid(cid)).await else {
                continue;
            };
            let by = match o.replaced_by {
                Some(id) => self.cid_of(id).await,
                None => None,
            };
            let s = map::order_state(&o, by);
            self.learn(cid, &o, s.open);
            // The stream may have closed it meanwhile; its reports came
            // first and are newer than this snapshot.
            if !self.lock().open.contains(&cid) {
                continue;
            }
            let filled = self.record_fill(cid, &o);
            self.send(cid, s.updates);
            if !s.open {
                self.lock().open.remove(&cid);
            }
            self.after_fill(cid, filled).await;
        }
    }

    /// Learns an order of ours from the venue's copy: after a restart this
    /// process knows nothing of orders the last one placed.
    fn learn(&self, cid: ClientOrderId, o: &alpacars::trading::models::Order, open: bool) {
        let mut st = self.lock();
        st.uuid.insert(cid, o.id);
        st.cid.insert(o.id, cid);
        if open {
            st.open.insert(cid);
        }
        if st.intents.contains_key(&cid) {
            return;
        }
        let sym = o.symbol.as_deref().and_then(|s| {
            let c = o.asset_class.as_ref().and_then(Class::of)?;
            st.instruments.lookup(&map::instrument(s, c)?)
        });
        if let Some(i) = sym.and_then(|sym| map::intent_of(o, sym)) {
            st.intents.insert(cid, i);
            // Fills before now were the last process's to account for.
            let cum: Decimal = o
                .filled_qty
                .as_deref()
                .and_then(|s| s.parse().ok())
                .unwrap_or_default();
            st.cum.insert(cid, cum);
        }
    }

    /// Records what one of our orders has filled, by the venue's copy `o`,
    /// and returns how much that is since the last record. Called before
    /// the order's report goes out: a strategy that replaces the order on
    /// seeing a fill must have the replacement's cover sized against that
    /// fill, not the one before.
    fn record_fill(&self, cid: ClientOrderId, o: &alpacars::trading::models::Order) -> Decimal {
        let cum: Decimal = o
            .filled_qty
            .as_deref()
            .and_then(|s| s.parse().ok())
            .unwrap_or_default();
        let mut st = self.lock();
        if !st.intents.contains_key(&cid) {
            return Decimal::ZERO;
        }
        let prev = st.cum.get(&cid).copied().unwrap_or_default();
        if cum <= prev {
            return Decimal::ZERO;
        }
        st.cum.insert(cid, cum);
        cum - prev
    }

    /// After a report on one of our orders that filled `delta` more
    /// ([`Self::record_fill`]): adds it to its symbol's running total; for
    /// crypto buys, compares the venue's position with the total and books
    /// the shortfall as the fee Alpaca kept in the asset.
    ///
    /// - A lookup that fails is retried, then left for the next fill: the
    ///   running total carries over, so nothing is lost.
    /// - A position above the total holds fills not reported yet: wait.
    /// - A shortfall over 1% of the buys is not a fee: re-base, book nothing,
    ///   and leave it to the reconciler.
    async fn after_fill(&self, cid: ClientOrderId, delta: Decimal) {
        if delta <= Decimal::ZERO {
            return;
        }
        let _serial = self.fee_lock.lock().await;
        let (sym, venue_sym) = {
            let mut st = self.lock();
            let Some(intent) = st.intents.get(&cid).copied() else {
                return;
            };
            let Some(inst) = st.instruments.get(intent.sym) else {
                return;
            };
            let InstrumentId::Crypto { base, quote } = &inst.id else {
                return;
            };
            let venue_sym = format!("{base}{quote}");
            let e = st.since.entry(intent.sym).or_default();
            if intent.side == stratwright_core::Side::Buy {
                e.0 += delta;
                e.1 += delta;
            } else {
                e.0 -= delta;
                return;
            }
            (intent.sym, venue_sym)
        };
        let mut actual = None;
        for i in 0..3 {
            match self.trading.get_open_position(&venue_sym).await {
                Ok(p) => {
                    actual = p.qty.parse::<Decimal>().ok();
                    break;
                }
                Err(e) if map::is_not_found(&e) => {
                    actual = Some(Decimal::ZERO);
                    break;
                }
                Err(_) => tokio::time::sleep(Duration::from_secs(1 << i)).await,
            }
        }
        let Some(actual) = actual else { return };
        let fee = {
            let mut st = self.lock();
            let base = st.base.get(&sym).copied().unwrap_or_default();
            let (net, buys) = st.since.get(&sym).copied().unwrap_or_default();
            let fee = base + net - actual;
            if fee < Decimal::ZERO {
                // The venue shows fills we have not heard of yet.
                return;
            }
            st.base.insert(sym, actual);
            st.since.remove(&sym);
            (fee > Decimal::ZERO && fee <= buys / Decimal::from(100)).then_some(fee)
        };
        if let Some(fee) = fee {
            let _ = self.reports.send(EventKind::Account(
                stratwright_core::AccountEvent::AssetFee {
                    sym,
                    qty: stratwright_core::Qty(fee),
                },
            ));
        }
    }

    async fn market_streams(self: Arc<Self>) {
        let mut rx = self.subs.subscribe();
        let mut running: Vec<JoinHandle<()>> = vec![];
        loop {
            // Debounce: on_start subscribes everything at once.
            tokio::time::sleep(Duration::from_millis(500)).await;
            let set = rx.borrow_and_update().clone();
            for t in running.drain(..) {
                t.abort();
            }
            let (mut eq, mut cr, mut op) = (vec![], vec![], vec![]);
            {
                let st = self.lock();
                for sym in &set {
                    let Some(inst) = st.instruments.get(*sym) else {
                        continue;
                    };
                    let Some(s) = map::symbol(&inst.id) else {
                        continue;
                    };
                    match inst.id.asset_class() {
                        AssetClass::Equity => eq.push(s),
                        AssetClass::Crypto => cr.push(s),
                        AssetClass::EquityOption => op.push(s),
                    }
                }
            }
            let policy = ReconnectPolicy::default();
            let (k, sct) = (self.creds.key_id.clone(), self.creds.secret.clone());
            let url = |path: &str| {
                self.cfg
                    .data_stream_url
                    .as_ref()
                    .map(|base| format!("{base}/{path}"))
            };
            if !eq.is_empty() {
                let s = match url("stocks") {
                    Some(u) => StockDataStream::new_with_url(&k, &sct, &u),
                    None => StockDataStream::new(&k, &sct, self.cfg.stock_feed.clone()),
                };
                let mut s = s.with_reconnect(policy.clone());
                let (q, t, b) = (self.clone(), self.clone(), self.clone());
                s.subscribe_quotes(eq.clone(), move |x| {
                    q.on_quote(&x.symbol, x.bid_price, x.ask_price, x.bid_size, x.ask_size)
                });
                s.subscribe_trades(eq.clone(), move |x| t.on_trade(&x.symbol, x.price, x.size));
                s.subscribe_bars(eq, move |x| {
                    b.on_bar(&x.symbol, x.open, x.high, x.low, x.close, x.volume)
                });
                running.push(tokio::spawn(async move {
                    // Seen by whoever reads the process's log: a stream that
                    // ends this way leaves its symbols without data until
                    // the stale-feed halt.
                    if let Err(e) = s.run().await {
                        eprintln!("stock data stream ended: {e}");
                    }
                }));
            }
            if !cr.is_empty() {
                let s = match url("crypto") {
                    Some(u) => CryptoDataStream::new_with_url(&k, &sct, &u),
                    None => CryptoDataStream::new(&k, &sct),
                };
                let mut s = s.with_reconnect(policy.clone());
                let (q, t, b) = (self.clone(), self.clone(), self.clone());
                s.subscribe_quotes(cr.clone(), move |x| {
                    q.on_quote(&x.symbol, x.bid_price, x.ask_price, x.bid_size, x.ask_size)
                });
                s.subscribe_trades(cr.clone(), move |x| t.on_trade(&x.symbol, x.price, x.size));
                s.subscribe_bars(cr, move |x| {
                    b.on_bar(&x.symbol, x.open, x.high, x.low, x.close, x.volume)
                });
                running.push(tokio::spawn(async move {
                    // Seen by whoever reads the process's log: a stream that
                    // ends this way leaves its symbols without data until
                    // the stale-feed halt.
                    if let Err(e) = s.run().await {
                        eprintln!("crypto data stream ended: {e}");
                    }
                }));
            }
            if !op.is_empty() {
                let s = match url("options") {
                    Some(u) => OptionDataStream::new_with_url(&k, &sct, &u),
                    None => OptionDataStream::new(&k, &sct),
                };
                let mut s = s
                    .with_feed(OptionsFeed::Indicative)
                    .with_reconnect(policy.clone());
                let (q, t) = (self.clone(), self.clone());
                s.subscribe_quotes(op.clone(), move |x| {
                    q.on_quote(&x.symbol, x.bid_price, x.ask_price, x.bid_size, x.ask_size)
                });
                s.subscribe_trades(op, move |x| t.on_trade(&x.symbol, x.price, x.size));
                running.push(tokio::spawn(async move {
                    // Seen by whoever reads the process's log: a stream that
                    // ends this way leaves its symbols without data until
                    // the stale-feed halt.
                    if let Err(e) = s.run().await {
                        eprintln!("option data stream ended: {e}");
                    }
                }));
            }
            if rx.changed().await.is_err() {
                return;
            }
        }
    }

    /// Completed bars over REST, by the rule backtests use
    /// ([`stratwright_data::completed_bars`]): completion in `[start, end)`
    /// and not after now, so a bar still forming is never returned.
    async fn bars(
        &self,
        sym: SymbolId,
        span_secs: u32,
        start: Timestamp,
        end: Timestamp,
        adjustment: Option<stratwright_data::Adjustment>,
    ) -> DataPayload {
        let Some(inst) = self.lock().instruments.get(sym).cloned() else {
            return DataPayload::Error("unknown instrument".into());
        };
        let Some(now) = Timestamp::from_jiff(jiff::Timestamp::now()) else {
            return DataPayload::Error("clock out of range".into());
        };
        let last = end.min(now);
        if last <= start {
            return DataPayload::Bars(vec![]);
        }
        let tf = match crate::historical::timeframe(span_secs) {
            Ok(t) => t,
            Err(e) => return DataPayload::Error(e.to_string()),
        };
        // Alpaca selects bars by label (completion − span).
        let span = Duration::from_secs(u64::from(span_secs));
        let (Ok(from), Ok(to)) = (start.saturating_sub(span).to_jiff(), last.to_jiff()) else {
            return DataPayload::Error("time out of range".into());
        };
        let Some(name) = map::symbol(&inst.id) else {
            return DataPayload::Error(format!("no Alpaca symbol for {}", inst.id));
        };
        let got = match inst.id.asset_class() {
            AssetClass::Crypto => {
                let Some(c) = &self.crypto else {
                    return DataPayload::Error("market data is off".into());
                };
                c.get_crypto_bars(&CryptoBarsRequest {
                    symbols: vec![name.clone()],
                    timeframe: Some(tf),
                    start: Some(from),
                    end: Some(to),
                    loc: Some(alpacars::data::CryptoFeed::Us),
                    ..Default::default()
                })
                .await
            }
            AssetClass::Equity => {
                let Some(c) = &self.stocks else {
                    return DataPayload::Error("market data is off".into());
                };
                let Some(adj) = adjustment.or(self.cfg.bar_adjustment) else {
                    return DataPayload::Error(
                        "equity bar requests need an adjustment: in the request, or bar_adjustment \
                         in the config (raw, split or all)"
                            .into(),
                    );
                };
                let adj = match adj {
                    stratwright_data::Adjustment::Raw => alpacars::data::Adjustment::Raw,
                    stratwright_data::Adjustment::Split => alpacars::data::Adjustment::Split,
                    stratwright_data::Adjustment::All => alpacars::data::Adjustment::All,
                };
                c.get_stock_bars(&StockBarsRequest {
                    symbols: vec![name.clone()],
                    timeframe: Some(tf),
                    start: Some(from),
                    end: Some(to),
                    adjustment: Some(vec![adj]),
                    feed: Some(self.cfg.stock_feed.clone()),
                    ..Default::default()
                })
                .await
            }
            AssetClass::EquityOption => {
                return DataPayload::Error("option bars are not served".into());
            }
        };
        let set = match got {
            Ok(s) => s,
            Err(e) => return DataPayload::Error(e.to_string()),
        };
        let rows = set.get(&name).into_iter().flatten().filter_map(|b| {
            Some(stratwright_data::BarRow {
                ts: Timestamp::from_jiff(b.timestamp)?.saturating_add(span),
                span_secs,
                open: b.open,
                high: b.high,
                low: b.low,
                close: b.close,
                volume: b.volume,
            })
        });
        DataPayload::Bars(stratwright_data::completed_bars(rows, sym, start, end, now))
    }

    fn sym(&self, s: &str) -> Option<SymbolId> {
        self.lock().by_symbol.get(s).copied()
    }

    /// Records the touch the paper guard prices market orders against.
    /// The quote stream calls this; so can a harness without market data.
    pub fn note_touch(&self, sym: SymbolId, bid: f64, ask: f64) {
        self.lock().touch.insert(sym, (bid, ask));
    }

    fn on_quote(&self, s: &str, bid: f64, ask: f64, bid_size: f64, ask_size: f64) {
        let Some(sym) = self.sym(s) else { return };
        self.note_touch(sym, bid, ask);
        self.market.quote(Quote {
            sym,
            bid,
            ask,
            bid_size,
            ask_size,
        });
    }

    fn on_trade(&self, s: &str, price: f64, size: f64) {
        let Some(sym) = self.sym(s) else { return };
        self.market.event(EventKind::Trade(stratwright_core::Trade {
            sym,
            price,
            size,
        }));
    }

    /// Minute bars; delivered after they close, so stamping on receipt
    /// never shows a bar early.
    fn on_bar(&self, s: &str, open: f64, high: f64, low: f64, close: f64, volume: f64) {
        let Some(sym) = self.sym(s) else { return };
        self.market.event(EventKind::Bar(stratwright_core::Bar {
            sym,
            span_secs: 60,
            open,
            high,
            low,
            close,
            volume,
        }));
    }

    /// US equity session events from Alpaca's clock (see [`nap`] and
    /// [`session_open`]): PreOpen 30 minutes
    /// before the open, Open (with the scheduled open and close), Close.
    async fn sessions(self: Arc<Self>) {
        let mut announced_open = false;
        let mut announced_pre: Option<Timestamp> = None;
        // The open the clock last said was next, while the market was shut.
        let mut next_open: Option<Timestamp> = None;
        loop {
            // An Open is announced once per session, also when the process
            // starts mid-session.
            let c = match self.trading.get_clock().await {
                Ok(c) => c,
                Err(e) => {
                    let note = self
                        .session
                        .lock()
                        .expect("session lock")
                        .failed(now_ts(), &e.to_string());
                    self.noted(note);
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    continue;
                }
            };
            let ts = |t: jiff::Timestamp| Timestamp::from_jiff(t).unwrap_or(Timestamp::EPOCH);
            let note = self.session.lock().expect("session lock").read(
                now_ts(),
                c.is_open,
                ts(c.next_open),
                ts(c.next_close),
            );
            self.noted(note);
            let until = |t: Timestamp| t.since(now_ts()).unwrap_or_default();
            if c.is_open {
                if !announced_open {
                    let closes_at = ts(c.next_close);
                    // This session's open: the one the clock gave while
                    // shut, if within a day before this close; else
                    // (started mid-session, or asleep through a session)
                    // today's calendar.
                    let opens_at = match session_open(next_open, closes_at) {
                        Some(o) => Some(o),
                        None => self.todays_open(ts(c.timestamp)).await,
                    };
                    self.market.event(EventKind::Session(SessionEvent {
                        phase: SessionPhase::Open,
                        closes_at: Some(closes_at),
                        opens_at,
                    }));
                    announced_open = true;
                }
                let (sleep, due) = nap(until(ts(c.next_close)));
                tokio::time::sleep(sleep).await;
                if !due {
                    continue;
                }
                self.market
                    .event(EventKind::Session(SessionEvent::new(SessionPhase::Close)));
                announced_open = false;
                tokio::time::sleep(Duration::from_secs(60)).await;
            } else {
                let open = ts(c.next_open);
                next_open = Some(open);
                let pre = open.saturating_sub(Duration::from_secs(1800));
                let (sleep, due) = nap(until(pre));
                tokio::time::sleep(sleep).await;
                if !due {
                    continue;
                }
                // Once per open, however often the clock is read around it.
                if announced_pre != Some(open) {
                    self.market
                        .event(EventKind::Session(SessionEvent::new(SessionPhase::PreOpen)));
                    announced_pre = Some(open);
                }
                // Never a zero sleep: our clock may run ahead of Alpaca's.
                tokio::time::sleep(until(open).max(Duration::from_secs(1))).await;
            }
        }
    }

    /// The scheduled open of the US equity session on `now`'s Eastern date,
    /// from the calendar; `None` if it cannot be read.
    async fn todays_open(&self, now: Timestamp) -> Option<Timestamp> {
        let eastern = jiff::tz::TimeZone::get("America/New_York").ok()?;
        let today = eastern.to_datetime(now.to_jiff().ok()?).date();
        let days = self
            .trading
            .get_calendar(Some(&alpacars::trading::requests::GetCalendarRequest {
                start: Some(today),
                end: Some(today),
                ..Default::default()
            }))
            .await
            .ok()?;
        let day = days.into_iter().find(|d| d.date == today)?;
        let open: jiff::civil::Time = day.open.parse().ok()?;
        Timestamp::from_jiff(eastern.to_timestamp(today.to_datetime(open)).ok()?)
    }

    /// The paper guard on `intent`. A close the account's live position
    /// covers skips the notional cap ([`PaperGuard::check_covered_close`]);
    /// `held` is what an order it replaces already holds of the position.
    async fn guard(
        &self,
        inst: &Instrument,
        intent: &OrderIntent,
        held: Decimal,
    ) -> Result<(), VenueError> {
        if intent.is_close() {
            self.cfg
                .guard
                .check_covered_close(inst, intent)
                .map_err(VenueError::Rejected)?;
            if self.covers(inst, intent, held).await {
                return Ok(());
            }
        }
        let buy = intent.side == stratwright_core::Side::Buy;
        self.cfg
            .guard
            .check(inst, intent, self.far_touch(intent.sym, buy))
            .map_err(VenueError::Rejected)
    }

    /// Whether the account's position in `inst`, as Alpaca shows it now,
    /// covers `intent`, a close: on the side it closes, with
    /// `qty_available` (the position less what working orders hold) plus
    /// `held` at least the order's quantity. Any doubt (no position, a
    /// failed request, an unreadable figure) is no.
    async fn covers(&self, inst: &Instrument, intent: &OrderIntent, held: Decimal) -> bool {
        // Alpaca names crypto positions without the slash.
        let Some(sym) = map::symbol(&inst.id).map(|s| s.replace('/', "")) else {
            return false;
        };
        match self.trading.get_open_position(&sym).await {
            Ok(p) => map::close_cover(&p, intent.side).is_some_and(|a| intent.qty.0 <= a + held),
            Err(_) => false,
        }
    }

    async fn submit(&self, cid: ClientOrderId, intent: &OrderIntent) -> Result<(), VenueError> {
        let inst = self
            .lock()
            .instruments
            .get(intent.sym)
            .cloned()
            .ok_or(VenueError::Rejected(RejectReason::Other(
                "unknown instrument".into(),
            )))?;
        self.guard(&inst, intent, Decimal::ZERO).await?;
        let req = map::order_request(cid, intent, &inst.id).map_err(VenueError::Rejected)?;
        {
            let mut st = self.lock();
            st.open.insert(cid);
            st.intents.insert(cid, *intent);
        }
        match self.trading.submit_order(&req).await {
            Ok(o) => {
                self.remember(cid, o.id);
                Ok(())
            }
            Err(e) => {
                let v = map::venue_error(&e);
                if matches!(v, VenueError::Rejected(_) | VenueError::RateLimited) {
                    self.lock().open.remove(&cid);
                }
                Err(v)
            }
        }
    }
}

impl Venue for AlpacaVenue {
    fn poll_activity(&self) {
        self.activity_poke.notify_one();
    }

    async fn execute(&self, cmd: &Command) -> Result<(), VenueError> {
        match cmd {
            Command::Register { sym, instrument } => {
                let mut st = self.lock();
                let got = st.instruments.intern(instrument.clone());
                if got != *sym {
                    return Err(VenueError::Rejected(RejectReason::Other(
                        "instrument ids diverged".into(),
                    )));
                }
                if let Some(s) = map::symbol(&instrument.id) {
                    st.by_symbol.insert(s, got);
                }
                Ok(())
            }
            Command::Subscribe { sym } => {
                self.subs.send_modify(|s| {
                    s.insert(*sym);
                });
                Ok(())
            }
            Command::Submit { cid, intent, .. } => self.submit(*cid, intent).await,
            Command::Cancel { cid, .. } => {
                let id = self.uuid_of(*cid).await?;
                {
                    let mut st = self.lock();
                    if st.combo_parent.contains_key(cid) {
                        st.canceling.insert(*cid);
                    }
                }
                self.trading
                    .cancel_order_by_id(&id)
                    .await
                    .map_err(|e| map::venue_error(&e))
            }
            Command::Replace {
                cid,
                new_cid,
                qty,
                kind,
                ..
            } => {
                if self.lock().combo_parent.contains_key(cid) {
                    return Err(VenueError::Rejected(RejectReason::Unsupported(
                        "a multi-leg order is not replaced at Alpaca: cancel and resubmit".into(),
                    )));
                }
                let id = self.uuid_of(*cid).await?;
                // `held`: what the old order still holds of the position,
                // which the replacement takes over.
                let (inst, intent, held) = {
                    let st = self.lock();
                    let Some(old) = st.intents.get(cid) else {
                        return Err(VenueError::Rejected(RejectReason::Other(
                            "replace of an order this process did not place".into(),
                        )));
                    };
                    let intent = OrderIntent {
                        qty: *qty,
                        kind: *kind,
                        ..*old
                    };
                    let filled = st.cum.get(cid).copied().unwrap_or_default();
                    let held = (old.qty.0 - filled).max(Decimal::ZERO);
                    (st.instruments.get(intent.sym).cloned(), intent, held)
                };
                let inst = inst.ok_or(VenueError::Rejected(RejectReason::Other(
                    "unknown instrument".into(),
                )))?;
                self.guard(&inst, &intent, held).await?;
                let req = ReplaceOrderRequest {
                    qty: Some(qty.0.normalize().to_string()),
                    limit_price: kind.limit().map(|p| p.0.normalize().to_string()),
                    stop_price: kind.stop().map(|p| p.0.normalize().to_string()),
                    client_order_id: Some(render_cid(*new_cid)),
                    ..ReplaceOrderRequest::default()
                };
                {
                    let mut st = self.lock();
                    st.open.insert(*new_cid);
                    st.unreported.insert(*new_cid);
                    st.intents.insert(*new_cid, intent);
                }
                match self.trading.replace_order_by_id(&id, &req).await {
                    Ok(o) => {
                        self.remember(*new_cid, o.id);
                        Ok(())
                    }
                    Err(e) => {
                        let v = map::venue_error(&e);
                        // An unknown outcome keeps tracking the new id: the
                        // replace may have gone through.
                        if matches!(v, VenueError::Rejected(_) | VenueError::RateLimited) {
                            let mut st = self.lock();
                            st.open.remove(new_cid);
                            st.unreported.remove(new_cid);
                        }
                        Err(v)
                    }
                }
            }
            Command::SubmitCombo {
                legs,
                units,
                net_limit,
                tif,
                ..
            } => self.submit_combo(legs, *units, *net_limit, *tif).await,
            _ => Ok(()),
        }
    }

    async fn answer(&self, req: &DataRequest) -> DataPayload {
        if let DataRequest::OptionChain(r) = req {
            let Some(c) = &self.options else {
                return DataPayload::Error("market data is off".into());
            };
            let bound = |k: Option<stratwright_core::Price>| {
                k.and_then(|k| rust_decimal::prelude::ToPrimitive::to_f64(&k.0))
            };
            let q = OptionChainRequest {
                underlying_symbol: r.underlying.clone(),
                feed: Some(OptionsFeed::Indicative),
                r#type: r.right.map(|x| match x {
                    stratwright_core::Right::Call => ContractType::Call,
                    stratwright_core::Right::Put => ContractType::Put,
                }),
                strike_price_gte: bound(r.strike_min),
                strike_price_lte: bound(r.strike_max),
                expiration_date_gte: Some(r.expiry_from),
                expiration_date_lte: Some(r.expiry_to),
                // Alpaca's largest page; its default of 100 makes a
                // 1,700-contract chain take 18 round trips.
                limit: Some(1000),
                ..Default::default()
            };
            // Snapshots carry quotes, IV and Greeks; open interest and
            // tradability are only on the trading API's contract list. A
            // chain without what it promises is refused whole, never
            // answered with it missing.
            let (snaps, info) = tokio::join!(c.get_option_chain(&q), self.contract_info(r));
            return match (snaps, info) {
                (Ok(m), Ok(info)) => {
                    DataPayload::OptionChain(map::chain_quotes(r, m.values(), &info))
                }
                (Err(e), _) => DataPayload::Error(e.to_string()),
                (_, Err(e)) => DataPayload::Error(format!("contract list: {e}")),
            };
        }
        if matches!(req, DataRequest::Account) {
            return self.account().await;
        }
        if let DataRequest::Bars {
            sym,
            timeframe_secs,
            start,
            end,
            adjustment,
        } = req
        {
            return self
                .bars(*sym, *timeframe_secs, *start, *end, *adjustment)
                .await;
        }
        let DataRequest::Quotes { syms } = req else {
            return DataPayload::Error("unsupported request".into());
        };
        let wanted: Vec<(SymbolId, InstrumentId)> = {
            let st = self.lock();
            syms.iter()
                .filter_map(|s| st.instruments.get(*s).map(|i| (*s, i.id.clone())))
                .collect()
        };
        let names = |c: AssetClass| -> Vec<String> {
            wanted
                .iter()
                .filter(|(_, id)| id.asset_class() == c)
                .filter_map(|(_, id)| map::symbol(id))
                .collect()
        };
        let mut got = BTreeMap::new();
        let (eq, cr, op) = (
            names(AssetClass::Equity),
            names(AssetClass::Crypto),
            names(AssetClass::EquityOption),
        );
        if let (Some(c), false) = (&self.stocks, eq.is_empty()) {
            let r = StockLatestRequest {
                symbols: eq,
                feed: Some(self.cfg.stock_feed.clone()),
                currency: None,
            };
            match c.get_stock_latest_quote(&r).await {
                Ok(m) => got.extend(m),
                Err(e) => return DataPayload::Error(e.to_string()),
            }
        }
        if let (Some(c), false) = (&self.crypto, cr.is_empty()) {
            let r = CryptoLatestRequest {
                symbols: cr,
                loc: None,
            };
            match c.get_crypto_latest_quote(&r).await {
                Ok(m) => got.extend(m),
                Err(e) => return DataPayload::Error(e.to_string()),
            }
        }
        if let (Some(c), false) = (&self.options, op.is_empty()) {
            // Alpaca refuses more symbols than that in one request (a 400
            // for the whole reply): ask in chunks, all at once.
            let mut asks = tokio::task::JoinSet::new();
            for chunk in op.chunks(OPTION_QUOTES_PER_REQUEST) {
                let (c, r) = (
                    c.clone(),
                    OptionLatestRequest {
                        symbols: chunk.to_vec(),
                        feed: Some(OptionsFeed::Indicative),
                        currency: None,
                    },
                );
                asks.spawn(async move { c.get_option_latest_quote(&r).await });
            }
            while let Some(done) = asks.join_next().await {
                match done {
                    Ok(Ok(m)) => got.extend(m),
                    Ok(Err(e)) => return DataPayload::Error(e.to_string()),
                    Err(e) => return DataPayload::Error(e.to_string()),
                }
            }
        }
        DataPayload::Quotes(
            wanted
                .iter()
                .filter_map(|(sym, id)| {
                    let q = got.get(&map::symbol(id)?)?;
                    let quote = Quote {
                        sym: *sym,
                        bid: q.bid_price,
                        ask: q.ask_price,
                        bid_size: q.bid_size,
                        ask_size: q.ask_size,
                    };
                    Some(QuoteAt::new(quote, Timestamp::from_jiff(q.timestamp)))
                })
                .collect(),
        )
    }

    async fn snapshot(&self) -> Result<Snapshot, VenueError> {
        let e = |e: AlpacaError| map::venue_error(&e);
        let acct = self.trading.get_account().await.map_err(e)?;
        let money = |s: Option<String>| Money(s.and_then(|s| s.parse().ok()).unwrap_or_default());
        let positions = self
            .trading
            .get_all_positions()
            .await
            .map_err(e)?
            .into_iter()
            .filter_map(|p| {
                let id = map::instrument(&p.symbol, Class::of(&p.asset_class)?)?;
                Some((id, p.qty.parse::<Decimal>().ok()?))
            })
            .collect();
        let req = GetOrdersRequest {
            status: Some(QueryOrderStatus::Open),
            limit: Some(OPEN_ORDERS_PAGE),
            nested: Some(true),
            ..GetOrdersRequest::default()
        };
        let orders = self.trading.get_orders(Some(&req)).await.map_err(e)?;
        // A combo of ours is listed as its legs, each under its own id.
        let legs: Vec<(String, Order)> = orders
            .iter()
            .filter_map(map::combo_legs)
            .flatten()
            .map(|(c, o)| (render_cid(c), o.clone()))
            .collect();
        let open_orders = orders
            .into_iter()
            .filter(|o| map::parse_combo(&o.client_order_id).is_none())
            .chain(legs.into_iter().map(|(c, mut o)| {
                o.client_order_id = c;
                o
            }))
            .filter_map(|o| {
                let class = Class::of(o.asset_class.as_ref()?)?;
                Some(VenueOrder {
                    instrument: map::instrument(o.symbol.as_deref()?, class)?,
                    filled: o
                        .filled_qty
                        .as_deref()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or_default(),
                    client_id: o.client_order_id,
                })
            })
            .collect();
        Ok(Snapshot {
            cash: money(acct.cash),
            equity: money(acct.equity),
            positions,
            open_orders,
        })
    }

    async fn order_state(&self, cid: ClientOrderId) -> Result<Option<OrderState>, VenueError> {
        let known_leg = self.lock().combo_parent.contains_key(&cid);
        let o = if known_leg {
            None
        } else {
            match self.trading.get_order_by_client_id(&render_cid(cid)).await {
                Ok(o) => Some(o),
                Err(e) if map::is_not_found(&e) => None,
                Err(e) => return Err(map::venue_error(&e)),
            }
        };
        let Some(o) = o else {
            // A combo leg (or nothing at all).
            let Some(parent) = self.combo_order(cid).await? else {
                return Ok(None);
            };
            let s = map::combo_states(&parent)
                .and_then(|v| v.into_iter().find(|(c, _)| *c == cid))
                .map(|(_, s)| s)
                .ok_or_else(|| VenueError::Transient("multi-leg order without its legs".into()))?;
            let mut st = self.lock();
            if s.open {
                st.open.insert(cid);
            } else {
                st.open.remove(&cid);
                st.canceling.remove(&cid);
            }
            return Ok(Some(s));
        };
        let by = match o.replaced_by {
            Some(id) => self.cid_of(id).await,
            None => None,
        };
        let s = map::order_state(&o, by);
        self.learn(cid, &o, s.open);
        if !s.open {
            // While it is open the caller may drop this answer, so only the
            // end of a replacement counts as a report on it.
            let mut st = self.lock();
            st.open.remove(&cid);
            st.unreported.remove(&cid);
        }
        // Fills learned here skip the stream: recorded now, before the
        // caller delivers them, and checked for an asset fee after (the fee
        // must follow its fill).
        let filled = self.record_fill(cid, &o);
        if let Some(me) = self.me.upgrade() {
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                me.after_fill(cid, filled).await;
            });
        }
        Ok(Some(s))
    }
}

/// The longest the session loop sleeps before it reads Alpaca's clock
/// again, rather than trust one long sleep.
const CLOCK_REREAD: Duration = Duration::from_secs(3600);

/// The session loop's next sleep toward an event `until` away: all of it,
/// and the event is then due (`true`); or, when that is longer than
/// [`CLOCK_REREAD`], that long, then the clock again (`false`).
fn nap(until: Duration) -> (Duration, bool) {
    if until > CLOCK_REREAD {
        (CLOCK_REREAD, false)
    } else {
        (until, true)
    }
}

/// This session's open, when it is announced with the session's close: the
/// open the clock gave while the market was shut, if it is less than a day
/// before `closes_at`. Else `None`: the process started mid-session, or
/// slept through a session, and the calendar is asked.
fn session_open(next_open: Option<Timestamp>, closes_at: Timestamp) -> Option<Timestamp> {
    next_open.filter(|o| {
        closes_at
            .since(*o)
            .is_some_and(|d| d < Duration::from_secs(86_400))
    })
}

#[cfg(test)]
mod session_loop_tests {
    use super::*;

    #[test]
    fn the_session_loop_sleeps_to_an_event_at_most_an_hour_at_a_time() {
        let s = Duration::from_secs;
        assert_eq!(nap(s(0)), (s(0), true));
        assert_eq!(nap(s(10)), (s(10), true));
        assert_eq!(nap(s(3600)), (s(3600), true), "an hour exactly: due");
        assert_eq!(nap(s(3600) + Duration::from_nanos(1)), (s(3600), false));
        assert_eq!(nap(s(86_400)), (s(3600), false));
    }

    #[test]
    fn a_sessions_open_is_the_one_given_less_than_a_day_before_its_close() {
        let close = Timestamp::from_secs(1_800_000_000);
        let before = |secs: u64| Some(close.saturating_sub(Duration::from_secs(secs)));
        let open = before(6 * 3600 + 1800);
        assert_eq!(session_open(open, close), open);
        assert_eq!(session_open(before(86_400), close), None, "a day: stale");
        let just = close
            .saturating_sub(Duration::from_secs(86_400))
            .saturating_add(Duration::from_nanos(1));
        assert_eq!(session_open(Some(just), close), Some(just));
        assert_eq!(session_open(None, close), None);
        let after = close.saturating_add(Duration::from_secs(60));
        assert_eq!(session_open(Some(after), close), None, "after the close");
    }
}

#[cfg(test)]
mod guard_tests {
    use rust_decimal_macros::dec;
    use stratwright_core::{OrderKind, PositionIntent, Price, Qty, Side, SymbolId, TimeInForce};

    use super::*;

    fn guard() -> PaperGuard {
        PaperGuard {
            max_order_notional: Money(dec!(50)),
            blocked: ["IWM".to_owned()].into(),
        }
    }

    fn option(underlying: &str) -> Instrument {
        let mut i = Instrument::with_defaults(
            map::instrument(&format!("{underlying}270115P00600000"), Class::Option).unwrap(),
        );
        i.multiplier = 100;
        i
    }

    fn buy(qty: Decimal, limit: Decimal) -> OrderIntent {
        OrderIntent {
            sym: SymbolId(0),
            side: Side::Buy,
            qty: Qty(qty),
            kind: OrderKind::Limit {
                limit: Price(limit),
            },
            tif: TimeInForce::Day,
            extended_hours: false,
            position_intent: None,
        }
    }

    #[test]
    fn the_notional_cap_binds_unless_the_close_is_covered() {
        let g = guard();
        let spy = option("SPY");
        // $15 to buy back one contract: $1500, far over the $50 cap.
        let close = buy(dec!(1), dec!(15)).with_position_intent(PositionIntent::BuyToClose);
        let e = g.check(&spy, &close, None).unwrap_err();
        assert!(e.to_string().contains("notional 1500"), "{e}");
        assert_eq!(g.check_covered_close(&spy, &close), Ok(()));
        // Within the cap, either way.
        assert_eq!(g.check(&spy, &buy(dec!(1), dec!(0.5)), None), Ok(()));
        // No price at all: refused.
        let mkt = OrderIntent {
            kind: OrderKind::Market,
            ..buy(dec!(1), dec!(1))
        };
        assert!(g.check(&spy, &mkt, None).is_err());
        assert_eq!(g.check(&spy, &mkt, Some(dec!(0.25))), Ok(()));
    }

    #[test]
    fn a_covered_close_still_takes_the_blocked_roots_and_the_intent_side() {
        let g = guard();
        let close = buy(dec!(1), dec!(15)).with_position_intent(PositionIntent::BuyToClose);
        let e = g.check_covered_close(&option("IWM"), &close).unwrap_err();
        assert!(e.to_string().contains("left to another bot"), "{e}");
        // A sell-to-close sent as a buy.
        let wrong = OrderIntent {
            position_intent: Some(PositionIntent::SellToClose),
            ..buy(dec!(1), dec!(0.1))
        };
        for r in [
            g.check_covered_close(&option("SPY"), &wrong),
            g.check(&option("SPY"), &wrong, None),
        ] {
            let e = r.unwrap_err();
            assert!(e.to_string().contains("disagrees with side Buy"), "{e}");
        }
    }
}
