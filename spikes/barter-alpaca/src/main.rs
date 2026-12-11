//! Phase 0 spike: plug Alpaca (through alpacars 0.10) into barter-rs 0.14 as an
//! `ExecutionClient`, and record every place the fit is forced.
//!
//! This is throwaway code. It compiles against the real traits so the friction
//! notes in `docs/phase0/adopt-spike-notes.md` cite signatures, not guesses.
//! Every `FRICTION(n)` comment matches a numbered finding in those notes.

// The impls mirror barter's `-> impl Future` signatures on purpose, so the
// friction notes can quote them one-to-one.
#![allow(clippy::manual_async_fn)]

use std::{future::Future, sync::Arc};

use alpacars::trading::{
    client::TradingClient,
    enums::{OrderSide, OrderType, TimeInForce as AlpacaTif},
    requests::OrderRequest,
};
use barter_execution::{
    balance::AssetBalance,
    client::ExecutionClient,
    error::{ApiError, ConnectivityError, OrderError, UnindexedClientError, UnindexedOrderError},
    order::{
        id::OrderId,
        request::{OrderRequestCancel, OrderRequestOpen, UnindexedOrderResponseCancel},
        state::{Cancelled, Open},
        Order, OrderKind, TimeInForce,
    },
    trade::Trade,
    UnindexedAccountEvent, UnindexedAccountSnapshot,
};
use barter_instrument::{
    asset::{name::AssetNameExchange, QuoteAsset},
    exchange::ExchangeId,
    instrument::name::InstrumentNameExchange,
    Side,
};
use chrono::{DateTime, Utc};
use futures::stream::BoxStream;
use rust_decimal::Decimal;

#[derive(Clone)]
pub struct AlpacaExecutionConfig {
    pub api_key: String,
    pub secret_key: String,
    pub paper: bool,
}

#[derive(Clone)]
pub struct AlpacaExecution {
    client: Arc<TradingClient>,
}

/// Maps barter's order shape onto Alpaca's. Pure, so it is unit-tested below.
fn to_alpaca_request(req: &OrderRequestOpen<ExchangeId, &InstrumentNameExchange>) -> OrderRequest {
    let side = match req.state.side {
        Side::Buy => OrderSide::Buy,
        Side::Sell => OrderSide::Sell,
    };
    let symbol = req.key.instrument.name().to_string();
    let qty = req.state.quantity.to_string();

    // FRICTION(1): barter's OrderKind is {Market, Limit}. Alpaca's stop,
    // stop-limit, trailing-stop, bracket/OCO/OTO and `mleg` (multi-leg options)
    // have no representation, so an option roll or a spread cannot be expressed.
    let mut out = match req.state.kind {
        OrderKind::Market => OrderRequest::market(symbol, side, qty),
        OrderKind::Limit => {
            let mut r = OrderRequest::market(symbol, side, qty);
            r.order_type = OrderType::Limit;
            r.limit_price = Some(req.state.price.to_string());
            r
        }
    };

    // FRICTION(2): barter's TimeInForce has no OPG/CLS (auction orders) and
    // `post_only` has no Alpaca meaning; Alpaca's Day maps to
    // GoodUntilEndOfDay, but extended-hours eligibility has nowhere to live.
    out.time_in_force = match req.state.time_in_force {
        TimeInForce::GoodUntilCancelled { .. } => AlpacaTif::Gtc,
        TimeInForce::GoodUntilEndOfDay => AlpacaTif::Day,
        TimeInForce::FillOrKill => AlpacaTif::Fok,
        TimeInForce::ImmediateOrCancel => AlpacaTif::Ioc,
    };

    // barter's ClientOrderId (SmolStr) passes through unchanged. Good: the
    // strategy-prefix attribution scheme from the design survives.
    out.client_order_id = Some(req.key.cid.0.to_string());

    // FRICTION(3): Alpaca's `position_intent` (buy_to_open / sell_to_close ...)
    // is required to disambiguate options closes on some accounts. barter has
    // no per-venue extension field, so it must be inferred or dropped here.
    out
}

fn api_err(e: alpacars::error::AlpacaError) -> UnindexedOrderError {
    // FRICTION(4): AlpacaError carries an HTTP status; barter wants a closed
    // ApiError enum. 429 maps to RateLimit; everything else collapses to a
    // string, so the engine cannot tell "insufficient buying power" from
    // "market closed" without parsing text.
    let msg = e.to_string();
    if msg.contains("429") {
        OrderError::Rejected(ApiError::RateLimit)
    } else {
        OrderError::Rejected(ApiError::OrderRejected(msg))
    }
}

impl ExecutionClient for AlpacaExecution {
    // FRICTION(5): ExchangeId is a closed enum with no Alpaca (or any equities
    // broker). `Other` works for one venue; a second non-crypto venue would
    // collide with it, so real use means forking barter-instrument.
    const EXCHANGE: ExchangeId = ExchangeId::Other;

    type Config = AlpacaExecutionConfig;
    type AccountStream = BoxStream<'static, UnindexedAccountEvent>;

    fn new(config: Self::Config) -> Self {
        let client = TradingClient::new(&config.api_key, &config.secret_key, config.paper)
            .expect("alpacars TradingClient");
        Self {
            client: Arc::new(client),
        }
    }

    fn account_snapshot(
        &self,
        _assets: &[AssetNameExchange],
        _instruments: &[InstrumentNameExchange],
    ) -> impl Future<Output = Result<UnindexedAccountSnapshot, UnindexedClientError>> + Send {
        // FRICTION(6): AccountSnapshot is balances + per-instrument open
        // orders. There is no positions field: barter derives positions from
        // its own trade stream, so an assigned option (shares appear with no
        // order of ours) or a corporate action is invisible to it. The design's
        // "the broker is the truth for positions" rule cannot be expressed.
        async {
            Err(UnindexedClientError::Connectivity(
                ConnectivityError::Socket("spike: not implemented".into()),
            ))
        }
    }

    fn account_stream(
        &self,
        _assets: &[AssetNameExchange],
        _instruments: &[InstrumentNameExchange],
    ) -> impl Future<Output = Result<Self::AccountStream, UnindexedClientError>> + Send {
        // FRICTION(7): this needs alpacars' TradingStream as a `Stream`. Today
        // it is a sync callback inside the socket loop (same gap the design's
        // ADR-0003 addresses), so the adapter must bridge callback -> mpsc ->
        // ReceiverStream itself. Reconnect is also on the adapter: barter's
        // OnDisconnectStrategy only reacts after the fact.
        async { Ok(Box::pin(futures::stream::empty()) as BoxStream<'static, _>) }
    }

    fn cancel_order(
        &self,
        request: OrderRequestCancel<ExchangeId, &InstrumentNameExchange>,
    ) -> impl Future<Output = Option<UnindexedOrderResponseCancel>> + Send {
        let client = self.client.clone();
        let key = barter_execution::order::OrderKey {
            exchange: request.key.exchange,
            instrument: request.key.instrument.clone(),
            strategy: request.key.strategy.clone(),
            cid: request.key.cid.clone(),
        };
        let id = request.state.id.clone();
        async move {
            // Alpaca cancels by broker order id (UUID); barter may only know
            // the cid if the ack has not arrived yet.
            let id = id?;
            let uuid = id.0.parse().ok()?;
            let state = match client.cancel_order_by_id(&uuid).await {
                Ok(()) => Ok(Cancelled::new(id, Utc::now())),
                Err(e) => Err(api_err(e)),
            };
            Some(barter_execution::order::OrderEvent { key, state })
        }
    }

    fn open_order(
        &self,
        request: OrderRequestOpen<ExchangeId, &InstrumentNameExchange>,
    ) -> impl Future<
        Output = Option<
            Order<ExchangeId, InstrumentNameExchange, Result<Open, UnindexedOrderError>>,
        >,
    > + Send {
        let client = self.client.clone();
        let body = to_alpaca_request(&request);
        let key = barter_execution::order::OrderKey {
            exchange: request.key.exchange,
            instrument: request.key.instrument.clone(),
            strategy: request.key.strategy.clone(),
            cid: request.key.cid.clone(),
        };
        let (side, price, quantity, kind, tif) = (
            request.state.side,
            request.state.price,
            request.state.quantity,
            request.state.kind,
            request.state.time_in_force,
        );
        async move {
            let state = match client.submit_order(&body).await {
                Ok(o) => Ok(Open::new(
                    OrderId::new(o.id.to_string()),
                    // FRICTION(8): alpacars speaks jiff, barter speaks chrono.
                    // Two time crates in the tree, converted at every edge.
                    Utc::now(),
                    o.filled_qty
                        .as_deref()
                        .and_then(|q| q.parse().ok())
                        .unwrap_or(Decimal::ZERO),
                )),
                Err(e) => Err(api_err(e)),
            };
            Some(Order {
                key,
                side,
                price,
                quantity,
                kind,
                time_in_force: tif,
                state,
            })
        }
    }

    // FRICTION(9): no replace/modify in the trait. Alpaca's PATCH replace
    // (fresh client_order_id required, a known reused-id bug) becomes
    // cancel + open: two round trips and a window with no working order.

    fn fetch_balances(
        &self,
        _assets: &[AssetNameExchange],
    ) -> impl Future<Output = Result<Vec<AssetBalance<AssetNameExchange>>, UnindexedClientError>>
    {
        async { Ok(vec![]) }
    }

    fn fetch_open_orders(
        &self,
        _instruments: &[InstrumentNameExchange],
    ) -> impl Future<
        Output = Result<Vec<Order<ExchangeId, InstrumentNameExchange, Open>>, UnindexedClientError>,
    > {
        async { Ok(vec![]) }
    }

    fn fetch_trades(
        &self,
        _time_since: DateTime<Utc>,
    ) -> impl Future<Output = Result<Vec<Trade<QuoteAsset, InstrumentNameExchange>>, UnindexedClientError>>
    {
        // FRICTION(10): Trade has no multiplier; option P&L is value_quote() =
        // price * qty, i.e. per share, the classic per-share P&L bug. The instrument
        // spec carries contract_size, but Trade does not, so every consumer
        // must join it back in.
        async { Ok(vec![]) }
    }
}

fn main() {
    // Nothing to run: the spike's value is that it type-checks and the notes.
    println!("barter-alpaca spike: see docs/phase0/adopt-spike-notes.md");
}

#[cfg(test)]
mod tests {
    use super::*;
    use barter_execution::order::{
        id::{ClientOrderId, StrategyId},
        request::RequestOpen,
        OrderEvent, OrderKey,
    };

    #[test]
    fn limit_order_maps_to_alpaca_limit_with_cid() {
        let inst = InstrumentNameExchange::new("IWM260501P00052000");
        let req = OrderEvent {
            key: OrderKey {
                exchange: ExchangeId::Other,
                instrument: &inst,
                strategy: StrategyId::new("other-bot"),
                cid: ClientOrderId::new("other-bot-abc"),
            },
            state: RequestOpen {
                side: Side::Sell,
                price: Decimal::new(125, 2),
                quantity: Decimal::ONE,
                kind: OrderKind::Limit,
                time_in_force: TimeInForce::GoodUntilEndOfDay,
            },
        };
        let out = to_alpaca_request(&req);
        assert_eq!(out.limit_price.as_deref(), Some("1.25"));
        assert_eq!(out.client_order_id.as_deref(), Some("other-bot-abc"));
        assert!(matches!(out.order_type, OrderType::Limit));
        assert!(
            out.position_intent.is_none(),
            "FRICTION(3): nowhere to carry it"
        );
    }
}
