//! Phase 0 sketch of the venue port (ADR-0002).
//!
//! A venue is an actor behind two bounded channels, not an async trait. The
//! engine never awaits a broker; a slow broker can only fill a queue.
//!
//! This is a sketch to pin the *shape*: names and fields will move in phase 1.
//! `profiles` holds three filled-in capability profiles (Alpaca, Interactive
//! Brokers, Kraken) so the struct is tested against more than one broker.

pub mod check;
pub mod profiles;

use std::collections::BTreeSet;

use rust_decimal::Decimal;
use tokio::{sync::mpsc, task::JoinHandle};
use tokio_util::sync::CancellationToken;

// ── Identity ─────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct VenueId(pub u16);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AccountId(pub String);

/// Engine-side id, `{strategy}-{uuid}`, fresh on every replace. The adapter
/// maps it to whatever the venue wants (IBKR needs a monotonically rising
/// integer, so the adapter keeps the mapping; see `ClientIdRules`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClientOrderId(pub String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AssetClass {
    Equity,
    Crypto,
    EquityOption,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Right {
    Put,
    Call,
}

/// Venue-neutral instrument. OCC is the canonical option form; each adapter's
/// symbology maps it to venue symbols (Alpaca: the OCC string; IBKR: conId or
/// a contract spec; Kraken: has no listed equity options).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum InstrumentId {
    Equity {
        symbol: String,
    },
    CryptoPair {
        base: String,
        quote: String,
    },
    EquityOption {
        underlying: String,
        expiry: (i16, i8, i8),
        right: Right,
        strike: Decimal,
        multiplier: u32,
    },
}

impl InstrumentId {
    pub fn asset_class(&self) -> AssetClass {
        match self {
            Self::Equity { .. } => AssetClass::Equity,
            Self::CryptoPair { .. } => AssetClass::Crypto,
            Self::EquityOption { .. } => AssetClass::EquityOption,
        }
    }
}

// ── Orders ───────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Side {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OrderType {
    Market,
    Limit,
    Stop,
    StopLimit,
    TrailingStop,
    MarketOnClose,
    LimitOnClose,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TimeInForce {
    Day,
    Gtc,
    Ioc,
    Fok,
    Gtd,
    /// At the opening auction.
    Opg,
    /// At the closing auction.
    Cls,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Leg {
    pub instrument: InstrumentId,
    pub side: Side,
    pub ratio: u32,
}

/// Venue-only fields, typed. A strategy that sets one declares its venues;
/// the capability check refuses an ext meant for another venue.
#[derive(Debug, Clone, PartialEq, Default)]
pub enum VenueExt {
    #[default]
    None,
    Alpaca {
        position_intent: Option<AlpacaPositionIntent>,
    },
    Ibkr {
        order_ref: Option<String>,
        outside_rth: bool,
    },
    Kraken {
        post_only: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlpacaPositionIntent {
    BuyToOpen,
    BuyToClose,
    SellToOpen,
    SellToClose,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OrderIntent {
    pub cid: ClientOrderId,
    pub account: AccountId,
    pub instrument: InstrumentId,
    pub side: Side,
    pub qty: Decimal,
    pub order_type: OrderType,
    pub limit: Option<Decimal>,
    pub stop: Option<Decimal>,
    pub tif: TimeInForce,
    pub extended_hours: bool,
    /// Empty for a single-instrument order. Non-empty means a multi-leg order
    /// at a net `limit`; `instrument` is then the first leg's underlying.
    pub legs: Vec<Leg>,
    pub ext: VenueExt,
}

// ── The protocol ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
pub enum VenueCommand {
    Submit(OrderIntent),
    Cancel {
        cid: ClientOrderId,
    },
    /// `new_cid` is always fresh: reusing an id on replace is a known bug.
    Replace {
        cid: ClientOrderId,
        new_cid: ClientOrderId,
        qty: Option<Decimal>,
        limit: Option<Decimal>,
        stop: Option<Decimal>,
    },
    /// Ask for a full snapshot (orders, positions, cash): used on start, after
    /// every reconnect and periodically.
    Reconcile,
}

#[derive(Debug, Clone, PartialEq)]
pub enum OrderUpdate {
    Ack,
    /// Cumulative, never a delta: `filled_qty` only rises, so a duplicate from
    /// the WebSocket + REST merge changes nothing.
    PartialFill {
        filled_qty: Decimal,
        last_qty: Decimal,
        last_px: Decimal,
    },
    Fill {
        filled_qty: Decimal,
        last_qty: Decimal,
        last_px: Decimal,
    },
    Canceled,
    Rejected {
        reason: RejectReason,
    },
    Replaced {
        new_cid: ClientOrderId,
    },
    Expired,
}

/// Typed where the engine acts differently; `Other` keeps the raw text.
#[derive(Debug, Clone, PartialEq)]
pub enum RejectReason {
    InsufficientBuyingPower,
    MarketClosed,
    RateLimited,
    DuplicateClientId,
    Unsupported(String),
    Other(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Position {
    pub instrument: InstrumentId,
    pub qty: Decimal,
    pub avg_px: Decimal,
}

#[derive(Debug, Clone, PartialEq)]
pub enum VenueEvent {
    Order {
        cid: ClientOrderId,
        venue_order_id: String,
        /// Venue's own sequence or timestamp (ns), for ordering the merge.
        venue_ts_ns: i64,
        update: OrderUpdate,
    },
    Snapshot {
        positions: Vec<Position>,
        cash: Decimal,
        open_orders: Vec<ClientOrderId>,
    },
    Connected,
    /// The runtime latches `data_gap` / pauses entries until `Connected`.
    Disconnected {
        reason: String,
    },
}

pub trait Venue: Send + 'static {
    fn id(&self) -> VenueId;
    fn capabilities(&self) -> VenueCapabilities;
    fn spawn(
        self,
        cmds: mpsc::Receiver<VenueCommand>,
        events: mpsc::Sender<VenueEvent>,
        cancel: CancellationToken,
    ) -> JoinHandle<()>;
}

// ── Capabilities ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccountModel {
    /// One net position per instrument (Alpaca, IBKR): per-strategy books
    /// must be virtual sub-ledgers.
    Netting,
    /// Separate long and short positions per instrument.
    Hedging,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExerciseStyle {
    American,
    European,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hours {
    /// Exchange calendar; `extended` says whether pre/post sessions exist.
    Exchange {
        extended: bool,
    },
    AlwaysOpen,
}

/// What a venue accepts, per asset class: the same broker often differs by
/// class (Alpaca crypto takes GTC/IOC only; Alpaca options take DAY only).
#[derive(Debug, Clone, PartialEq)]
pub struct AssetCaps {
    pub order_types: BTreeSet<OrderType>,
    pub tifs: BTreeSet<TimeInForce>,
    pub fractional_qty: bool,
    pub shorting: bool,
    pub hours: Hours,
    /// `None` if multi-leg orders are not accepted; else the max leg count.
    pub max_legs: Option<u8>,
    /// Price increment. Per-instrument in reality (crypto pairs, sub-$1
    /// stocks, penny-pilot options); this is the default, `tick_overrides` in
    /// phase 1 will come from the venue's instrument list.
    pub tick: Decimal,
    pub lot: Decimal,
    pub exercise: Option<ExerciseStyle>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ClientIdRules {
    /// Free text up to `max_len`, unique among open orders. A replace takes a
    /// new id.
    FreeText {
        max_len: usize,
        fresh_on_replace: bool,
    },
    /// Venue requires its own monotonically increasing integer ids (IBKR);
    /// the adapter maps our `ClientOrderId` onto it and tags the order with
    /// a free-text reference for attribution.
    VenueIntegerWithRef { ref_max_len: usize },
}

#[derive(Debug, Clone, PartialEq)]
pub struct RateLimit {
    pub requests: u32,
    pub per_secs: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct VenueCapabilities {
    pub name: &'static str,
    pub assets: Vec<(AssetClass, AssetCaps)>,
    pub account_model: AccountModel,
    pub client_ids: ClientIdRules,
    pub rate_limit: RateLimit,
    pub replace_supported: bool,
}

impl VenueCapabilities {
    pub fn asset(&self, a: AssetClass) -> Option<&AssetCaps> {
        self.assets
            .iter()
            .find(|(c, _)| *c == a)
            .map(|(_, caps)| caps)
    }
}

#[cfg(test)]
mod loopback_test {
    //! Proves the spawn-onto-channels shape works end to end: a venue that
    //! acks every submit, driven the way the live runtime will drive it.
    use super::*;

    struct Loopback;

    impl Venue for Loopback {
        fn id(&self) -> VenueId {
            VenueId(0)
        }
        fn capabilities(&self) -> VenueCapabilities {
            profiles::alpaca()
        }
        fn spawn(
            self,
            mut cmds: mpsc::Receiver<VenueCommand>,
            events: mpsc::Sender<VenueEvent>,
            cancel: CancellationToken,
        ) -> JoinHandle<()> {
            tokio::spawn(async move {
                let _ = events.send(VenueEvent::Connected).await;
                let mut seq = 0;
                loop {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => break,
                        Some(cmd) = cmds.recv() => {
                            if let VenueCommand::Submit(o) = cmd {
                                seq += 1;
                                let ev = VenueEvent::Order { cid: o.cid, venue_order_id: seq.to_string(), venue_ts_ns: seq, update: OrderUpdate::Ack };
                                if events.send(ev).await.is_err() { break; }
                            }
                        }
                        else => break,
                    }
                }
            })
        }
    }

    #[tokio::test]
    async fn submit_is_acked_and_cancel_token_stops_the_actor() {
        let (cmd_tx, cmd_rx) = mpsc::channel(8);
        let (ev_tx, mut ev_rx) = mpsc::channel(8);
        let cancel = CancellationToken::new();
        let h = Loopback.spawn(cmd_rx, ev_tx, cancel.clone());

        assert_eq!(ev_rx.recv().await, Some(VenueEvent::Connected));
        cmd_tx
            .send(VenueCommand::Submit(check::tests::intent()))
            .await
            .unwrap();
        match ev_rx.recv().await {
            Some(VenueEvent::Order {
                update: OrderUpdate::Ack,
                cid,
                ..
            }) => assert_eq!(cid.0, "other-bot-1"),
            other => panic!("expected ack, got {other:?}"),
        }
        cancel.cancel();
        h.await.unwrap();
    }
}
