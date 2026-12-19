//! The live Kraken adapter.
//!
//! - **Orders** go over signed REST (`AddOrder`, `CancelOrder`), with our
//!   client id as Kraken's `cl_ord_id` (the hyphenated UUID form).
//! - **Reports** come from the WebSocket v2 `executions` channel. Every
//!   (re)connect asks for a snapshot of open orders; orders we believed open
//!   that are missing from it closed while we were away, and REST says how.
//! - **Replace** is cancel-then-submit: the new id is sent once the old
//!   order's cancel is seen. Kraken's `AmendOrder` keeps the order's id, and
//!   the engine gives a replacement a fresh one. If the old order fills
//!   first, the cancel fails and the replace is refused.
//! - **Market data** comes from the public WebSocket v2 feed: `ticker` on
//!   best bid/offer changes, `trade`, and `ohlc` one-minute bars, each sent
//!   once its minute has closed.
//!
//! Kraken has no paper account: every accepted order is real. The guard
//! caps each order's notional, and `validate_only` sends `validate=true`,
//! which Kraken checks and does not place.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use stratwright_core::{
    Bar, ClientOrderId, Command, DataPayload, DataRequest, EventKind, Instrument, InstrumentId,
    Instruments, Money, OrderEvent, OrderIntent, OrderKind, OrderUpdate, Price, Qty, Quote,
    QuoteAt, RejectReason, Side, SymbolId, TimeInForce, Trade,
};
use stratwright_live::{MarketTx, OrderState, Snapshot, Venue, VenueError, VenueOrder, render_cid};
use tokio::{sync::watch, task::JoinHandle};
use tokio_tungstenite::tungstenite::Message;

use crate::{
    pairs,
    rest::{Rest, is_fatal, venue_error},
    sign::KrakenKey,
};

pub const WS_PUBLIC: &str = "wss://ws.kraken.com/v2";
/// The `userref` on every order stratwright places ("SW" and a version).
/// Kraken's client id must be a bare UUID, so it cannot carry the `sw-`
/// prefix that marks our orders elsewhere; this tag does. Orders without
/// it are another program's, and are left alone.
pub const SW_USERREF: i64 = 0x5357_0001;
pub const WS_AUTH: &str = "wss://ws-auth.kraken.com/v2";

#[derive(Debug, Clone)]
pub struct KrakenConfig {
    /// Refuses any order above this notional (limit price, else the far
    /// touch). Kraken trades real money: there is no default.
    pub max_order_notional: Money,
    /// `validate=true` on every order: Kraken checks it and places nothing.
    pub validate_only: bool,
    /// `oflags=post` on every limit order: it rests or is cancelled, never
    /// takes. Per-order post-only waits for a venue extension in core.
    pub post_only: bool,
    /// Overrides, for tests: REST base, private and public WebSocket URLs.
    pub rest_url: Option<String>,
    pub ws_auth_url: Option<String>,
    pub ws_public_url: Option<String>,
    /// Public market data. Off in tests.
    pub market_data: bool,
}

impl KrakenConfig {
    pub fn new(max_order_notional: Money) -> Self {
        Self {
            max_order_notional,
            validate_only: false,
            post_only: false,
            rest_url: None,
            ws_auth_url: None,
            ws_public_url: None,
            market_data: true,
        }
    }
}

/// How an order ended.
#[derive(Debug, Clone, PartialEq)]
enum End {
    Filled,
    Canceled,
    Expired,
    Rejected(RejectReason),
}

/// One order as the venue last showed it.
#[derive(Debug, Clone, PartialEq, Default)]
struct View {
    /// Working at the venue (not merely pending).
    accepted: bool,
    cum: Decimal,
    avg: Decimal,
    /// Cumulative fee, when the source gives it whole (REST).
    fee: Option<Decimal>,
    /// A fee for this report only, with its execution id (WebSocket).
    fee_delta: Option<(String, Decimal)>,
    end: Option<End>,
}

/// What we know of one of our orders.
#[derive(Debug, Clone, Default)]
struct Track {
    intent: Option<OrderIntent>,
    txid: Option<String>,
    accepted: bool,
    cum: Decimal,
    fee: Decimal,
    fee_execs: BTreeSet<String>,
    closed: bool,
}

#[derive(Debug, Default)]
struct State {
    instruments: Instruments,
    by_ws: BTreeMap<String, SymbolId>,
    orders: BTreeMap<ClientOrderId, Track>,
    by_txid: BTreeMap<String, ClientOrderId>,
    /// Replaces waiting for the old order's cancel: old → (new, intent).
    replacing: BTreeMap<ClientOrderId, (ClientOrderId, OrderIntent)>,
    touch: BTreeMap<SymbolId, (f64, f64)>,
}

/// Called when the adapter cannot go on (refused key).
pub type OnFatal = Box<dyn Fn(String) + Send + Sync>;

pub struct KrakenVenue {
    me: std::sync::Weak<KrakenVenue>,
    rest: Rest,
    cfg: KrakenConfig,
    reports: tokio::sync::mpsc::UnboundedSender<EventKind>,
    market: MarketTx,
    st: Mutex<State>,
    subs: watch::Sender<BTreeSet<SymbolId>>,
    fatal: Mutex<Option<OnFatal>>,
    /// Times the executions stream was (re)connected.
    pub stream_starts: std::sync::atomic::AtomicU64,
}

impl std::fmt::Debug for KrakenVenue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KrakenVenue")
            .field("validate_only", &self.cfg.validate_only)
            .finish_non_exhaustive()
    }
}

fn dec_of(v: &Value) -> Option<Decimal> {
    match v {
        Value::String(s) => s.parse().ok(),
        Value::Number(n) => {
            let s = n.to_string();
            s.parse().ok().or_else(|| Decimal::from_scientific(&s).ok())
        }
        _ => None,
    }
}

fn f64_of(v: &Value) -> Option<f64> {
    match v {
        Value::String(s) => s.parse().ok(),
        Value::Number(n) => n.as_f64(),
        _ => None,
    }
}

fn reject(why: impl Into<String>) -> VenueError {
    VenueError::Rejected(RejectReason::Other(why.into()))
}

/// Kraken's asset code in our spelling: the legacy four-letter codes
/// (`XXBT`, `ZUSD`, …) lose their prefix and `XBT`/`XDG` become `BTC`/`DOGE`;
/// modern codes pass unchanged. Staked and other variants (`.S`, `.F`, …)
/// are `None`.
pub fn asset_code(code: &str) -> Option<String> {
    if code.contains('.') {
        return None;
    }
    const LEGACY: [&str; 18] = [
        "XXBT", "XETH", "XXDG", "XLTC", "XXRP", "XXLM", "XXMR", "XZEC", "XETC", "XMLN", "XREP",
        "ZUSD", "ZEUR", "ZGBP", "ZCAD", "ZJPY", "ZAUD", "ZCHF",
    ];
    let bare = if LEGACY.contains(&code) {
        &code[1..]
    } else {
        code
    };
    Some(
        match bare {
            "XBT" => "BTC",
            "XDG" => "DOGE",
            b => b,
        }
        .to_string(),
    )
}

/// The value of an execution's fees in the pair's quote currency: a fee
/// in the quote counts as is, one in the base at the fill's price. Other
/// assets (e.g. KFEE credits) are not money in the ledger and are skipped.
fn fee_value(e: &Value) -> Decimal {
    let Some(id) = e["symbol"].as_str().and_then(pairs::instrument) else {
        return Decimal::ZERO;
    };
    let InstrumentId::Crypto { base, quote } = &id else {
        return Decimal::ZERO;
    };
    let px = dec_of(&e["last_price"]).unwrap_or_default();
    let mut total = Decimal::ZERO;
    for f in e["fees"].as_array().map_or(&[][..], Vec::as_slice) {
        let (Some(a), Some(q)) = (f["asset"].as_str().and_then(asset_code), dec_of(&f["qty"]))
        else {
            continue;
        };
        if a == *quote {
            total += q;
        } else if a == *base {
            total += q * px;
        }
    }
    total
}

/// A REST order (`OpenOrders`, `ClosedOrders`, `QueryOrders`) as a view.
fn rest_view(o: &Value) -> View {
    let cum = dec_of(&o["vol_exec"]).unwrap_or_default();
    let end = match o["status"].as_str() {
        Some("closed") => Some(End::Filled),
        Some("canceled") => Some(End::Canceled),
        Some("expired") => Some(End::Expired),
        _ => None,
    };
    View {
        accepted: o["status"].as_str() != Some("pending"),
        cum,
        avg: dec_of(&o["price"]).unwrap_or_default(),
        fee: dec_of(&o["fee"]),
        fee_delta: None,
        end,
    }
}

/// A WebSocket v2 execution report as a view; `None` for kinds that change
/// nothing we track (`pending_new`, `amended`, `restated`, `status`).
fn ws_view(e: &Value) -> Option<View> {
    let exec = e["exec_type"].as_str()?;
    let status = e["order_status"].as_str().unwrap_or("");
    let end = match (exec, status) {
        (_, "filled") | ("filled", _) => Some(End::Filled),
        ("canceled", _) | (_, "canceled") => Some(End::Canceled),
        ("expired", _) | (_, "expired") => Some(End::Expired),
        _ => None,
    };
    if matches!(exec, "pending_new" | "amended" | "restated" | "status") && end.is_none() {
        return None;
    }
    let cum = dec_of(&e["cum_qty"]).unwrap_or_default();
    let avg = dec_of(&e["avg_price"])
        .or_else(|| {
            let cost = dec_of(&e["cum_cost"])?;
            (cum > Decimal::ZERO).then(|| cost / cum)
        })
        .unwrap_or_default();
    let fee_delta = if exec == "trade" {
        e["exec_id"]
            .as_str()
            .map(|id| (id.to_string(), fee_value(e)))
    } else {
        None
    };
    Some(View {
        accepted: !matches!(status, "pending_new"),
        cum,
        avg,
        fee: None,
        fee_delta,
        end,
    })
}

impl KrakenVenue {
    pub fn new(
        key: KrakenKey,
        cfg: KrakenConfig,
        instruments: Instruments,
        reports: tokio::sync::mpsc::UnboundedSender<EventKind>,
        market: MarketTx,
    ) -> Result<Arc<Self>, String> {
        let rest = Rest::new(cfg.rest_url.clone(), Some(key))?;
        let mut st = State::default();
        for (sym, i) in instruments.iter() {
            if let Some(s) = pairs::ws_symbol(&i.id) {
                st.by_ws.insert(s, sym);
            }
        }
        st.instruments = instruments;
        Ok(Arc::new_cyclic(|me| Self {
            me: me.clone(),
            rest,
            cfg,
            reports,
            market,
            st: Mutex::new(st),
            subs: watch::Sender::new(BTreeSet::new()),
            fatal: Mutex::new(None),
            stream_starts: std::sync::atomic::AtomicU64::new(0),
        }))
    }

    pub fn on_fatal(&self, f: OnFatal) {
        *self.fatal.lock().expect("fatal lock") = Some(f);
    }

    fn die(&self, why: String) {
        if let Some(f) = &*self.fatal.lock().expect("fatal lock") {
            f(why);
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.st.lock().expect("adapter state lock")
    }

    /// Public market data only: no key needed, no account touched.
    pub fn spawn_market_data(self: &Arc<Self>) -> Vec<JoinHandle<()>> {
        vec![tokio::spawn(self.clone().market_stream())]
    }

    /// The executions stream, plus market data if configured.
    pub fn spawn(self: &Arc<Self>) -> Vec<JoinHandle<()>> {
        let mut t = vec![tokio::spawn(self.clone().executions())];
        if self.cfg.market_data {
            t.push(tokio::spawn(self.clone().market_stream()));
        }
        t
    }

    fn emit(&self, cid: ClientOrderId, updates: Vec<OrderUpdate>) {
        for update in updates {
            let _ = self
                .reports
                .send(EventKind::Order(OrderEvent { cid, update }));
        }
    }

    /// Reports what `v` adds to what we have told the engine about `cid`.
    fn advance(&self, cid: ClientOrderId, v: View) {
        let mut out = vec![];
        let mut follow = None;
        {
            let mut st = self.lock();
            let t = st.orders.entry(cid).or_default();
            if t.closed {
                return;
            }
            let rejected = matches!(v.end, Some(End::Rejected(_)));
            if !t.accepted && !rejected && (v.accepted || v.cum > Decimal::ZERO || v.end.is_some())
            {
                t.accepted = true;
                out.push(OrderUpdate::Accepted);
            }
            if let Some(f) = v.fee {
                t.fee = t.fee.max(f);
            }
            if let Some((id, f)) = &v.fee_delta
                && t.fee_execs.insert(id.clone())
            {
                t.fee += *f;
            }
            if v.cum > t.cum {
                t.cum = v.cum;
                out.push(OrderUpdate::Fill {
                    cum_qty: Qty(v.cum),
                    avg_px: Price(v.avg.normalize()),
                    cum_fee: Money(t.fee),
                });
            }
            if let Some(end) = v.end {
                t.closed = true;
                let replacing = st.replacing.remove(&cid);
                match end {
                    End::Filled => {
                        // A replace whose old order filled first: refused.
                        if replacing.is_some() {
                            out.push(OrderUpdate::ReplaceRejected);
                        }
                    }
                    // The replacement is placed before the old order is
                    // reported replaced, so whoever hears `Replaced` can
                    // find the new id at Kraken.
                    End::Canceled => match replacing {
                        Some((new_cid, intent)) => follow = Some((new_cid, intent)),
                        None => out.push(OrderUpdate::Canceled),
                    },
                    End::Expired => out.push(OrderUpdate::Expired),
                    End::Rejected(r) => out.push(OrderUpdate::Rejected(r)),
                }
            }
        }
        self.emit(cid, out);
        if let Some((new_cid, intent)) = follow
            && let Some(me) = self.me.upgrade()
        {
            tokio::spawn(async move { me.place_replacement(cid, new_cid, intent).await });
        }
    }

    /// The second half of a replace, once the old order's cancel is seen.
    /// Placed: the old order is `Replaced`. Refused: it is `Canceled`,
    /// which tells the engine its replacement will never come. Unknown
    /// (a timeout): asked about until Kraken says either way.
    async fn place_replacement(
        &self,
        old: ClientOrderId,
        new_cid: ClientOrderId,
        intent: OrderIntent,
    ) {
        let placed = match self.submit(new_cid, &intent).await {
            Ok(()) => true,
            Err(VenueError::Rejected(_) | VenueError::RateLimited) => false,
            Err(e) => {
                eprintln!("kraken: replacement {new_cid} outcome unknown ({e}); asking");
                let mut found = None;
                for _ in 0..10 {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    if let Ok(f) = self.find(new_cid).await {
                        found = Some(f);
                        break;
                    }
                }
                match found {
                    Some(Some(o)) => {
                        self.emit(old, vec![OrderUpdate::Replaced { new_cid }]);
                        self.advance(new_cid, rest_view(&o));
                        return;
                    }
                    // Not there, or Kraken never answered: the replacement
                    // is treated as never placed. A late one is foreign to
                    // the engine, and the reconciler reports it.
                    _ => false,
                }
            }
        };
        if placed {
            self.emit(old, vec![OrderUpdate::Replaced { new_cid }]);
        } else {
            self.lock().orders.remove(&new_cid);
            self.emit(old, vec![OrderUpdate::Canceled]);
        }
    }

    /// Records the touch the guard prices market orders against. The
    /// ticker stream calls this; so can a harness without market data.
    pub fn note_touch(&self, sym: SymbolId, bid: f64, ask: f64) {
        self.lock().touch.insert(sym, (bid, ask));
    }

    fn far_touch(&self, sym: SymbolId, buy: bool) -> Option<Decimal> {
        let (b, a) = *self.lock().touch.get(&sym)?;
        Price::from_f64(if buy { a } else { b }).map(|p| p.0)
    }

    fn guard(&self, inst: &Instrument, intent: &OrderIntent) -> Result<(), VenueError> {
        let px = intent
            .kind
            .limit()
            .map(|p| p.0)
            .or_else(|| self.far_touch(intent.sym, intent.side == Side::Buy))
            .ok_or_else(|| {
                VenueError::Rejected(RejectReason::Risk(
                    "kraken guard: no price to size the order against".into(),
                ))
            })?;
        let notional = intent.qty.0 * px * Decimal::from(inst.multiplier);
        if notional > self.cfg.max_order_notional.0 {
            return Err(VenueError::Rejected(RejectReason::Risk(format!(
                "kraken guard: notional {} over {}",
                notional.round_dp(2),
                self.cfg.max_order_notional.0
            ))));
        }
        Ok(())
    }

    fn order_fields(
        &self,
        cid: ClientOrderId,
        inst: &Instrument,
        intent: &OrderIntent,
    ) -> Result<Vec<(&'static str, String)>, VenueError> {
        let pair = pairs::rest_pair(&inst.id).ok_or_else(|| reject("Kraken trades crypto only"))?;
        let n = |d: Decimal| d.normalize().to_string();
        let (ordertype, price, price2) = match intent.kind {
            OrderKind::Market => ("market", None, None),
            OrderKind::Limit { limit } => ("limit", Some(limit), None),
            OrderKind::Stop { stop } => ("stop-loss", Some(stop), None),
            OrderKind::StopLimit { stop, limit } => ("stop-loss-limit", Some(stop), Some(limit)),
        };
        let tif = match intent.tif {
            TimeInForce::Gtc => "GTC",
            TimeInForce::Ioc => "IOC",
            t => {
                return Err(VenueError::Rejected(RejectReason::Unsupported(format!(
                    "{t:?} on Kraken"
                ))));
            }
        };
        let mut f = vec![
            ("cl_ord_id", cid.to_string()),
            ("userref", SW_USERREF.to_string()),
            ("ordertype", ordertype.to_string()),
            ("pair", pair),
            (
                "type",
                if intent.side == Side::Buy {
                    "buy"
                } else {
                    "sell"
                }
                .to_string(),
            ),
            ("volume", n(intent.qty.0)),
            ("timeinforce", tif.to_string()),
        ];
        if let Some(p) = price {
            f.push(("price", n(p.0)));
        }
        if let Some(p) = price2 {
            f.push(("price2", n(p.0)));
        }
        if self.cfg.post_only && ordertype == "limit" {
            f.push(("oflags", "post".into()));
        }
        if self.cfg.validate_only {
            f.push(("validate", "true".into()));
        }
        Ok(f)
    }

    async fn submit(&self, cid: ClientOrderId, intent: &OrderIntent) -> Result<(), VenueError> {
        let inst = {
            let st = self.lock();
            if st.orders.contains_key(&cid) {
                return Err(VenueError::Rejected(RejectReason::DuplicateClientId));
            }
            st.instruments
                .get(intent.sym)
                .cloned()
                .ok_or_else(|| reject("unknown instrument"))?
        };
        self.guard(&inst, intent)?;
        let fields = self.order_fields(cid, &inst, intent)?;
        self.lock().orders.insert(
            cid,
            Track {
                intent: Some(*intent),
                ..Track::default()
            },
        );
        let res = match self.rest.private("AddOrder", &fields).await {
            Ok(r) => r,
            Err(e) => return Err(e), // unknown outcome: the runtime resyncs
        };
        match res {
            Ok(r) => {
                if self.cfg.validate_only {
                    // Nothing was placed: say so, and end the order here.
                    self.advance(
                        cid,
                        View {
                            end: Some(End::Rejected(RejectReason::Other(
                                "validate only: checked by Kraken, not placed".into(),
                            ))),
                            ..View::default()
                        },
                    );
                    return Ok(());
                }
                if let Some(txid) = r["txid"].get(0).and_then(Value::as_str) {
                    let mut st = self.lock();
                    st.by_txid.insert(txid.to_string(), cid);
                    if let Some(t) = st.orders.get_mut(&cid) {
                        t.txid = Some(txid.to_string());
                    }
                }
                // Kraken took it; the stream may say so later, or already
                // has (a marketable order's trade can beat this response).
                self.advance(
                    cid,
                    View {
                        accepted: true,
                        ..View::default()
                    },
                );
                Ok(())
            }
            Err(msg) => {
                self.lock().orders.remove(&cid);
                if is_fatal(&msg) {
                    self.die(format!("Kraken refused the key: {msg}"));
                }
                Err(venue_error(&msg))
            }
        }
    }

    async fn cancel(&self, cid: ClientOrderId) -> Result<(), VenueError> {
        let txid = self.lock().orders.get(&cid).and_then(|t| t.txid.clone());
        let field = match txid {
            Some(t) => ("txid", t),
            None => ("cl_ord_id", cid.to_string()),
        };
        match self.rest.private("CancelOrder", &[field]).await? {
            Ok(r) if r["count"].as_u64() == Some(0) => Err(reject("unknown order")),
            Ok(_) => Ok(()),
            Err(msg) => Err(venue_error(&msg)),
        }
    }

    /// Our order by client id, from REST: open first, then closed.
    async fn find(&self, cid: ClientOrderId) -> Result<Option<Value>, VenueError> {
        let txid = self.lock().orders.get(&cid).and_then(|t| t.txid.clone());
        if let Some(t) = txid {
            match self
                .rest
                .private("QueryOrders", &[("txid", t.clone())])
                .await?
            {
                Ok(r) => return Ok(r.get(&t).cloned()),
                Err(m) if m.contains("Unknown order") || m.contains("Invalid order") => {}
                Err(m) => return Err(venue_error(&m)),
            }
        }
        for (method, key) in [("OpenOrders", "open"), ("ClosedOrders", "closed")] {
            match self
                .rest
                .private(method, &[("cl_ord_id", cid.to_string())])
                .await?
            {
                Ok(r) => {
                    let mine = r[key].as_object().and_then(|m| {
                        m.iter()
                            .find(|(_, o)| o["userref"].as_i64() == Some(SW_USERREF))
                    });
                    if let Some((txid, o)) = mine {
                        let mut st = self.lock();
                        st.by_txid.insert(txid.clone(), cid);
                        st.orders.entry(cid).or_default().txid = Some(txid.clone());
                        return Ok(Some(o.clone()));
                    }
                }
                Err(m) => return Err(venue_error(&m)),
            }
        }
        Ok(None)
    }

    /// Asks REST about every order we believe open that `seen` (the
    /// snapshot's open orders) does not hold, and reports how it ended.
    async fn gap_fill(&self, seen: &BTreeSet<ClientOrderId>) {
        let open: Vec<ClientOrderId> = self
            .lock()
            .orders
            .iter()
            .filter(|(c, t)| !t.closed && !seen.contains(c))
            .map(|(c, _)| *c)
            .collect();
        for cid in open {
            if let Ok(Some(o)) = self.find(cid).await {
                self.advance(cid, rest_view(&o));
            }
        }
    }

    /// Ours: an order this process knows, or one carrying our `userref`
    /// (placed by an earlier run). Anything else on the account is foreign.
    fn cid_of(&self, e: &Value) -> Option<ClientOrderId> {
        let st = self.lock();
        if let Some(c) = e["order_id"].as_str().and_then(|t| st.by_txid.get(t)) {
            return Some(*c);
        }
        let c: ClientOrderId = e["cl_ord_id"].as_str()?.parse().ok()?;
        (st.orders.contains_key(&c) || e["order_userref"].as_i64() == Some(SW_USERREF)).then_some(c)
    }

    fn on_executions(&self, msg: &Value) -> Option<BTreeSet<ClientOrderId>> {
        let snapshot = msg["type"].as_str() == Some("snapshot");
        let mut seen = BTreeSet::new();
        for e in msg["data"].as_array().map_or(&[][..], Vec::as_slice) {
            let Some(cid) = self.cid_of(e) else { continue };
            if let Some(txid) = e["order_id"].as_str() {
                let mut st = self.lock();
                st.by_txid.insert(txid.to_string(), cid);
                st.orders.entry(cid).or_default().txid = Some(txid.to_string());
            }
            seen.insert(cid);
            if snapshot {
                // Open orders, as they stand now.
                self.advance(
                    cid,
                    View {
                        accepted: true,
                        cum: dec_of(&e["cum_qty"]).unwrap_or_default(),
                        avg: dec_of(&e["avg_price"]).unwrap_or_default(),
                        ..View::default()
                    },
                );
            } else if let Some(v) = ws_view(e) {
                self.advance(cid, v);
            }
        }
        snapshot.then_some(seen)
    }

    async fn ws_token(&self) -> Result<String, String> {
        match self.rest.private("GetWebSocketsToken", &[]).await {
            Ok(Ok(r)) => r["token"]
                .as_str()
                .map(str::to_string)
                .ok_or_else(|| "no token in the response".into()),
            Ok(Err(m)) => {
                if is_fatal(&m) {
                    self.die(format!("Kraken refused the key: {m}"));
                }
                Err(m)
            }
            Err(e) => Err(e.to_string()),
        }
    }

    async fn executions(self: Arc<Self>) {
        let url = self
            .cfg
            .ws_auth_url
            .clone()
            .unwrap_or_else(|| WS_AUTH.into());
        let mut backoff = Duration::from_secs(1);
        loop {
            let ok = self.executions_once(&url).await;
            if let Err(e) = &ok {
                eprintln!("kraken executions stream: {e}");
            } else {
                backoff = Duration::from_secs(1);
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(60));
        }
    }

    async fn executions_once(&self, url: &str) -> Result<(), String> {
        // A token is good for one connection's subscribe: fetch one each time.
        let token = self.ws_token().await?;
        let (mut ws, _) = tokio_tungstenite::connect_async(url)
            .await
            .map_err(|e| e.to_string())?;
        self.stream_starts
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let sub = json!({
            "method": "subscribe",
            "params": {"channel": "executions", "token": token, "snap_orders": true, "snap_trades": false}
        });
        ws.send(Message::Text(sub.to_string().into()))
            .await
            .map_err(|e| e.to_string())?;
        while let Some(m) = ws.next().await {
            let m = m.map_err(|e| e.to_string())?;
            let text = match m {
                Message::Text(t) => t,
                Message::Ping(p) => {
                    let _ = ws.send(Message::Pong(p)).await;
                    continue;
                }
                Message::Close(_) => return Ok(()),
                _ => continue,
            };
            let Ok(v) = serde_json::from_str::<Value>(text.as_str()) else {
                continue;
            };
            if v["method"].as_str() == Some("subscribe") && v["success"].as_bool() == Some(false) {
                return Err(format!("subscribe refused: {}", v["error"]));
            }
            if v["channel"].as_str() == Some("executions")
                && let Some(seen) = self.on_executions(&v)
            {
                self.gap_fill(&seen).await;
            }
        }
        Ok(())
    }

    async fn market_stream(self: Arc<Self>) {
        let url = self
            .cfg
            .ws_public_url
            .clone()
            .unwrap_or_else(|| WS_PUBLIC.into());
        let mut rx = self.subs.subscribe();
        let mut backoff = Duration::from_secs(1);
        loop {
            let want: Vec<String> = {
                let set = rx.borrow_and_update().clone();
                let st = self.lock();
                set.iter()
                    .filter_map(|s| st.instruments.get(*s))
                    .filter_map(|i| pairs::ws_symbol(&i.id))
                    .collect()
            };
            if want.is_empty() {
                if rx.changed().await.is_err() {
                    return;
                }
                continue;
            }
            let began = tokio::time::Instant::now();
            tokio::select! {
                r = self.market_once(&url, &want) => {
                    if let Err(e) = r {
                        eprintln!("kraken market data: {e}");
                    }
                    // A connection that ran a while was healthy: the next
                    // drop starts the backoff over.
                    if began.elapsed() > Duration::from_secs(60) {
                        backoff = Duration::from_secs(1);
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(60));
                }
                c = rx.changed() => {
                    if c.is_err() {
                        return;
                    }
                    // Debounce: subscriptions arrive together at start.
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    backoff = Duration::from_secs(1);
                }
            }
        }
    }

    async fn market_once(&self, url: &str, symbols: &[String]) -> Result<(), String> {
        let (mut ws, _) = tokio_tungstenite::connect_async(url)
            .await
            .map_err(|e| e.to_string())?;
        for params in [
            json!({"channel": "ticker", "symbol": symbols, "event_trigger": "bbo"}),
            json!({"channel": "trade", "symbol": symbols, "snapshot": false}),
            json!({"channel": "ohlc", "symbol": symbols, "interval": 1, "snapshot": false}),
        ] {
            let m = json!({"method": "subscribe", "params": params});
            ws.send(Message::Text(m.to_string().into()))
                .await
                .map_err(|e| e.to_string())?;
        }
        let mut candles: BTreeMap<String, Value> = BTreeMap::new();
        while let Some(m) = ws.next().await {
            let text = match m.map_err(|e| e.to_string())? {
                Message::Text(t) => t,
                Message::Ping(p) => {
                    let _ = ws.send(Message::Pong(p)).await;
                    continue;
                }
                Message::Close(_) => return Ok(()),
                _ => continue,
            };
            let Ok(v) = serde_json::from_str::<Value>(text.as_str()) else {
                continue;
            };
            self.on_market(&v, &mut candles);
        }
        Ok(())
    }

    fn sym(&self, ws: &str) -> Option<SymbolId> {
        self.lock().by_ws.get(ws).copied()
    }

    /// One public message. A one-minute candle is sent as a bar when the
    /// next minute's first update shows it has closed.
    fn on_market(&self, v: &Value, candles: &mut BTreeMap<String, Value>) {
        let data = v["data"].as_array().map_or(&[][..], Vec::as_slice);
        match v["channel"].as_str() {
            Some("ticker") => {
                for d in data {
                    let Some(sym) = d["symbol"].as_str().and_then(|s| self.sym(s)) else {
                        continue;
                    };
                    let (Some(bid), Some(ask)) = (f64_of(&d["bid"]), f64_of(&d["ask"])) else {
                        continue;
                    };
                    self.lock().touch.insert(sym, (bid, ask));
                    self.market.quote(Quote {
                        sym,
                        bid,
                        ask,
                        bid_size: f64_of(&d["bid_qty"]).unwrap_or(0.0),
                        ask_size: f64_of(&d["ask_qty"]).unwrap_or(0.0),
                    });
                }
            }
            Some("trade") => {
                for d in data {
                    let Some(sym) = d["symbol"].as_str().and_then(|s| self.sym(s)) else {
                        continue;
                    };
                    if let (Some(price), Some(size)) = (f64_of(&d["price"]), f64_of(&d["qty"])) {
                        self.market
                            .event(EventKind::Trade(Trade { sym, price, size }));
                    }
                }
            }
            Some("ohlc") if v["type"].as_str() == Some("update") => {
                for d in data {
                    let Some(name) = d["symbol"].as_str() else {
                        continue;
                    };
                    let begin = d["interval_begin"].as_str().unwrap_or("");
                    let prev = candles.insert(name.to_string(), d.clone());
                    let Some(p) = prev else { continue };
                    if p["interval_begin"].as_str().unwrap_or("") == begin {
                        continue;
                    }
                    let Some(sym) = self.sym(name) else { continue };
                    if let (Some(open), Some(high), Some(low), Some(close), Some(volume)) = (
                        f64_of(&p["open"]),
                        f64_of(&p["high"]),
                        f64_of(&p["low"]),
                        f64_of(&p["close"]),
                        f64_of(&p["volume"]),
                    ) {
                        self.market.event(EventKind::Bar(Bar {
                            sym,
                            span_secs: 60,
                            open,
                            high,
                            low,
                            close,
                            volume,
                        }));
                    }
                }
            }
            _ => {}
        }
    }
}

impl Venue for KrakenVenue {
    async fn execute(&self, cmd: &Command) -> Result<(), VenueError> {
        match cmd {
            Command::Register { sym, instrument } => {
                let mut st = self.lock();
                let got = st.instruments.intern(instrument.clone());
                if got != *sym {
                    return Err(reject("instrument ids diverged"));
                }
                if let Some(s) = pairs::ws_symbol(&instrument.id) {
                    st.by_ws.insert(s, got);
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
            Command::Cancel { cid, .. } => self.cancel(*cid).await,
            Command::Replace {
                cid,
                new_cid,
                qty,
                kind,
                ..
            } => {
                let (inst, intent) = {
                    let st = self.lock();
                    let Some(old) = st.orders.get(cid).and_then(|t| t.intent) else {
                        return Err(reject("replace of an order this process did not place"));
                    };
                    let intent = OrderIntent {
                        qty: *qty,
                        kind: *kind,
                        ..old
                    };
                    (st.instruments.get(intent.sym).cloned(), intent)
                };
                let inst = inst.ok_or_else(|| reject("unknown instrument"))?;
                self.guard(&inst, &intent)?;
                self.order_fields(*new_cid, &inst, &intent)?;
                self.lock().replacing.insert(*cid, (*new_cid, intent));
                match self.cancel(*cid).await {
                    Ok(()) => Ok(()),
                    Err(e) => {
                        if matches!(e, VenueError::Rejected(_) | VenueError::RateLimited) {
                            self.lock().replacing.remove(cid);
                        }
                        Err(e)
                    }
                }
            }
            Command::SubmitCombo { .. } => Err(VenueError::Rejected(RejectReason::Unsupported(
                "Kraken spot has no multi-leg orders".into(),
            ))),
            _ => Ok(()),
        }
    }

    async fn answer(&self, req: &DataRequest) -> DataPayload {
        match req {
            DataRequest::Quotes { syms } => {
                let names: Vec<(SymbolId, String)> = {
                    let st = self.lock();
                    syms.iter()
                        .filter_map(|s| {
                            let i = st.instruments.get(*s)?;
                            Some((*s, pairs::rest_pair(&i.id)?))
                        })
                        .collect()
                };
                // One pair per call: Kraken keys its answer by its own pair
                // names (XXBTZUSD), which do not map back to a request
                // without the pair list.
                let mut out = vec![];
                for (sym, pair) in names {
                    let r = match self.rest.public("Ticker", &[("pair", pair)]).await {
                        Ok(r) => r,
                        Err(e) => return DataPayload::Error(e.to_string()),
                    };
                    let Some(e) = r.as_object().and_then(|o| o.values().next()) else {
                        continue;
                    };
                    let (Some(ask), Some(bid)) = (
                        e["a"].get(0).and_then(f64_of),
                        e["b"].get(0).and_then(f64_of),
                    ) else {
                        continue;
                    };
                    out.push(Quote {
                        sym,
                        bid,
                        ask,
                        bid_size: e["b"].get(2).and_then(f64_of).unwrap_or(0.0),
                        ask_size: e["a"].get(2).and_then(f64_of).unwrap_or(0.0),
                    });
                }
                // Kraken's Ticker carries no quote time.
                DataPayload::Quotes(out.into_iter().map(|q| QuoteAt::new(q, None)).collect())
            }
            _ => DataPayload::Error("not served by the Kraken adapter".into()),
        }
    }

    /// Cash is the USD balance. Positions are the balances of the
    /// registered pairs' base assets (a base shared by two pairs goes to
    /// the first registered). Equity adds those positions at the mid,
    /// for USD-quoted pairs with a quote seen. Open orders carry our
    /// `sw-` id when they are ours, Kraken's txid otherwise.
    async fn snapshot(&self) -> Result<Snapshot, VenueError> {
        let bal = match self.rest.private("Balance", &[]).await? {
            Ok(r) => r,
            Err(m) => return Err(venue_error(&m)),
        };
        let mut held: BTreeMap<String, Decimal> = BTreeMap::new();
        for (code, v) in bal.as_object().into_iter().flatten() {
            if let (Some(a), Some(q)) = (asset_code(code), dec_of(v)) {
                *held.entry(a).or_default() += q;
            }
        }
        let cash = held.get("USD").copied().unwrap_or_default();
        let mut equity = cash;
        let mut positions = vec![];
        {
            let st = self.lock();
            let mut taken = BTreeSet::new();
            for (sym, i) in st.instruments.iter() {
                let InstrumentId::Crypto { base, quote } = &i.id else {
                    continue;
                };
                if !taken.insert(base.clone()) {
                    continue;
                }
                let q = held.get(base).copied().unwrap_or_default();
                if q.is_zero() {
                    continue;
                }
                positions.push((i.id.clone(), q));
                if quote == "USD"
                    && let Some((b, a)) = st.touch.get(&sym)
                    && let Some(mid) = Price::from_f64((b + a) / 2.0)
                {
                    equity += q * mid.0;
                }
            }
        }
        let open = match self.rest.private("OpenOrders", &[]).await? {
            Ok(r) => r,
            Err(m) => return Err(venue_error(&m)),
        };
        let mut open_orders = vec![];
        for (txid, o) in open["open"].as_object().into_iter().flatten() {
            let id = {
                let st = self.lock();
                o["descr"]["pair"].as_str().and_then(|p| {
                    st.instruments
                        .iter()
                        .find(|(_, i)| pairs::rest_pair(&i.id).as_deref() == Some(p))
                        .map(|(_, i)| i.id.clone())
                })
            };
            let Some(id) = id else { continue };
            let ours = o["userref"].as_i64() == Some(SW_USERREF);
            let client_id = match o["cl_ord_id"].as_str().and_then(|c| c.parse().ok()) {
                Some(c) if ours => render_cid(c),
                _ => txid.clone(),
            };
            open_orders.push(VenueOrder {
                client_id,
                instrument: id,
                filled: dec_of(&o["vol_exec"]).unwrap_or_default(),
            });
        }
        Ok(Snapshot {
            cash: Money(cash),
            equity: Money(equity),
            positions,
            open_orders,
        })
    }

    async fn order_state(&self, cid: ClientOrderId) -> Result<Option<OrderState>, VenueError> {
        let Some(o) = self.find(cid).await? else {
            return Ok(None);
        };
        let v = rest_view(&o);
        let mut updates = vec![];
        if v.accepted {
            updates.push(OrderUpdate::Accepted);
        }
        if v.cum > Decimal::ZERO {
            updates.push(OrderUpdate::Fill {
                cum_qty: Qty(v.cum),
                avg_px: Price(v.avg.normalize()),
                cum_fee: Money(v.fee.unwrap_or_default()),
            });
        }
        match v.end {
            Some(End::Canceled) => updates.push(OrderUpdate::Canceled),
            Some(End::Expired) => updates.push(OrderUpdate::Expired),
            _ => {}
        }
        // Learn it, so later reports and cancels find it.
        {
            let mut st = self.lock();
            let t = st.orders.entry(cid).or_default();
            if t.intent.is_none() {
                t.cum = t.cum.max(v.cum);
                t.accepted |= v.accepted;
                t.closed |= v.end.is_some();
            }
        }
        Ok(Some(OrderState {
            updates,
            open: v.end.is_none(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn asset_codes_lose_their_legacy_prefix() {
        assert_eq!(asset_code("XXBT").as_deref(), Some("BTC"));
        assert_eq!(asset_code("ZUSD").as_deref(), Some("USD"));
        assert_eq!(asset_code("XETH").as_deref(), Some("ETH"));
        assert_eq!(asset_code("SOL").as_deref(), Some("SOL"));
        assert_eq!(asset_code("XXDG").as_deref(), Some("DOGE"));
        assert_eq!(asset_code("ETH.F"), None);
    }

    #[test]
    fn modern_four_letter_codes_are_kept() {
        assert_eq!(asset_code("ZEUS").as_deref(), Some("ZEUS"));
        assert_eq!(asset_code("XCN").as_deref(), Some("XCN"));
        assert_eq!(asset_code("ZEUR").as_deref(), Some("EUR"));
    }

    #[test]
    fn fees_count_in_the_quote_currency() {
        let e = json!({
            "symbol": "BTC/USD", "last_price": 50000,
            "fees": [{"asset": "USD", "qty": 1.5}, {"asset": "BTC", "qty": 0.00001}, {"asset": "KFEE", "qty": 80}]
        });
        assert_eq!(fee_value(&e), Decimal::new(20, 1));
    }

    #[test]
    fn execution_reports_become_views() {
        let trade = json!({
            "exec_type": "trade", "order_status": "partially_filled", "symbol": "BTC/USD", "cum_qty": 0.4,
            "avg_price": 499.5, "exec_id": "T1", "fees": [{"asset": "USD", "qty": 0.12}]
        });
        let v = ws_view(&trade).unwrap();
        assert_eq!(v.cum, Decimal::new(4, 1));
        assert_eq!(v.avg, Decimal::new(4995, 1));
        assert_eq!(v.fee_delta, Some(("T1".into(), Decimal::new(12, 2))));
        assert_eq!(v.end, None);
        let done =
            json!({"exec_type": "trade", "order_status": "filled", "cum_qty": 1, "cum_cost": 500});
        let v = ws_view(&done).unwrap();
        assert_eq!((v.end, v.avg), (Some(End::Filled), Decimal::new(500, 0)));
        assert!(
            ws_view(&json!({"exec_type": "pending_new", "order_status": "pending_new"})).is_none()
        );
        assert_eq!(
            ws_view(&json!({"exec_type": "canceled", "order_status": "canceled"}))
                .unwrap()
                .end,
            Some(End::Canceled)
        );
        let r = rest_view(
            &json!({"status": "canceled", "vol_exec": "4", "price": "499", "fee": "1.2"}),
        );
        assert_eq!(
            (r.cum, r.end, r.fee),
            (
                Decimal::new(4, 0),
                Some(End::Canceled),
                Some(Decimal::new(12, 1))
            )
        );
    }
}
