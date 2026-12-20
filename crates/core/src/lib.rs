//! Domain types for stratwright.
//!
//! Everything here is plain data plus pure functions: no I/O, no async, no
//! wall clock, no randomly ordered collections. That is what lets the same
//! `Engine::step` run in backtests, paper and live, and lets a recorded live
//! session replay to identical commands.
//!
//! Money, quantities and order prices are [`rust_decimal::Decimal`] (through
//! the [`Price`], [`Qty`] and [`Money`] newtypes); market data and signals are
//! `f64`.

pub mod account;
pub mod capabilities;
pub mod command;
pub mod event;
pub mod feed;
pub mod ids;
pub mod instrument;
pub mod ledger;
pub mod market;
pub mod num;
pub mod order;
pub mod time;

pub use account::{AccountEvent, Adoption, CashReason, CorporateAction, ExpiryKind};
pub use capabilities::{AccountModel, AssetCaps, Hours, VenueCapabilities, Violation};
pub use command::{
    ChainRequest, ComboIntent, ComboLeg, Command, DataRequest, Decision, Field, LogLevel, Timer,
};
pub use event::{
    AccountOrder, AccountPosition, AccountSnapshot, ChainGreeks, ChainQuote, ConfigChange,
    CustomEvent, DataEvent, DataPayload, Event, EventKind, OrderEvent, QuoteAt, SessionEvent,
    SessionPhase, TimerEvent, UnmodelledEntry, UnmodelledKind, VenueOrderStatus,
};
pub use feed::{Feed, SliceFeed, VecFeed};
pub use ids::{
    AccountId, BadClientOrderId, ClientOrderId, RequestId, StrategyId, SymbolId, TimerId, VenueId,
};
pub use instrument::{AssetClass, Instrument, InstrumentId, Instruments, OccError, Right};
pub use ledger::{Fill, Ledger, MissingMark, Position};
pub use market::{Adjustment, Bar, Quote, Trade};
pub use num::{Money, Price, Qty, notional};
pub use order::{
    FillDelta, Order, OrderIntent, OrderKind, OrderStatus, OrderType, OrderUpdate, PositionIntent,
    RejectReason, Side, TimeInForce, UpdateOutcome,
};
pub use time::Timestamp;
