//! Canonical broker execution trait v2, risk-gated wrapper, and mock adapter.

use async_trait::async_trait;
use chrono::Utc;
use rust_decimal::Decimal;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use tokio::sync::Mutex;
use uuid::Uuid;

use tantra_core::{
    Decision, FillReport, InstrumentId, Money, OrderAck, OrderRequest, OrderSide, OrderStatus,
    OrderType, Price, Quantity,
};

use crate::bracket::{
    BracketCapabilities, BracketOrderSpec, BracketTicket, StopUpdate, stop_client_order_id,
};
use crate::decimal::quantity_to_u32_exact;
use crate::error::BrokerError;
use crate::margin::BasketMarginEstimate;
use crate::order_norm::ValidatedOrder;
use crate::tag::OrderTag;
use crate::types::{BrokerHealth, BrokerMargins, BrokerPosition, BrokerTrade, OrderSnapshot};
use tantra_core::Product;

/// Gateway contract for native iceberg legging: `display` must divide the
/// parent quantity exactly into 2..=50 legs (Kite Connect v3 documented caps).
pub fn validate_native_legs(
    parent_quantity: Quantity,
    display_quantity: Quantity,
) -> Result<u32, BrokerError> {
    use rust_decimal::prelude::ToPrimitive;
    let parent = quantity_to_u32_exact(parent_quantity.value())? as u64;
    let display = quantity_to_u32_exact(display_quantity.value())? as u64;
    if display == 0 || display >= parent {
        return Err(BrokerError::InvalidRequest(format!(
            "iceberg display quantity {display} must be non-zero and smaller than parent {parent}"
        )));
    }
    if !parent.is_multiple_of(display) {
        return Err(BrokerError::InvalidRequest(format!(
            "iceberg display quantity {display} must divide parent {parent} exactly"
        )));
    }
    let legs = parent / display;
    if !(2..=50).contains(&legs) {
        return Err(BrokerError::InvalidRequest(format!(
            "iceberg leg count {legs} outside the gateway range 2..=50"
        )));
    }
    legs.to_u32()
        .ok_or_else(|| BrokerError::InvalidRequest("iceberg leg count overflows".into()))
}

/// Unified trait implemented by broker execution adapters (Zerodha, Upstox,
/// Angel One, Paper/Sim).
///
/// # Trait v2 Surface
/// Compared with v1, this adds:
/// - [`BrokerExecutor::health_check`] — session/connection probing
/// - [`BrokerExecutor::fetch_order_book`] — full active order book snapshot
/// - [`BrokerExecutor::find_by_client_order_id`] — idempotent reconciliation lookup
/// - [`BrokerExecutor::fetch_positions`] — Demat and intraday positions
/// - [`BrokerExecutor::fetch_margins`] — real-time cash and margin balances
///
/// Pull-based [`BrokerExecutor::get_order_status`] is retained strictly as a
/// polling fallback; order lifecycles must be driven primarily by push
/// streams ([`crate::ExecutionStream`]).
#[async_trait]
pub trait BrokerExecutor: Send + Sync {
    /// Broker identifier (e.g. "zerodha", "upstox", "angelone", "sim").
    fn name(&self) -> &str;

    /// Check current connection and session health.
    async fn health_check(&self) -> Result<BrokerHealth, BrokerError> {
        let _ = self;
        Err(BrokerError::InvalidRequest(
            "health_check is not implemented by this broker adapter".into(),
        ))
    }

    /// Place a new order with the broker.
    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError>;

    /// Place an order already proven valid against an [`crate::InstrumentSpec`]
    /// and SEBI algorithm tag rules.
    async fn place_validated_order(&self, order: ValidatedOrder) -> Result<OrderAck, BrokerError> {
        self.place_order(order.into_inner()).await
    }

    /// Cancel an active order by broker order ID.
    async fn cancel_order(&self, order_id: &str) -> Result<(), BrokerError>;

    /// Modify an existing open order with updated price or quantity.
    async fn modify_order(
        &self,
        order_id: &str,
        new_price: Option<Price>,
        new_quantity: Option<Quantity>,
    ) -> Result<OrderAck, BrokerError> {
        let _ = (order_id, new_price, new_quantity);
        Err(BrokerError::InvalidRequest(
            "modify_order is not implemented by this broker adapter".into(),
        ))
    }

    /// Submit a bracket order (entry + initial stop + target ladder).
    ///
    /// Brokers with native BO/CO support translate this into a single bracket
    /// order (see [`BrokerExecutor::bracket_capabilities`]); emulated adapters
    /// place an entry order plus resting stop and target child orders.
    /// Adapters that don't implement brackets refuse with
    /// [`BrokerError::InvalidRequest`].
    async fn submit_bracket(&self, spec: BracketOrderSpec) -> Result<BracketTicket, BrokerError> {
        let _ = spec;
        Err(BrokerError::InvalidRequest(
            "submit_bracket is not implemented by this broker adapter".into(),
        ))
    }

    /// Modify the resting stop of an open bracket: trail its price and/or
    /// resize the remaining stop quantity (partial-exit synchronization).
    ///
    /// Adapters that don't implement bracket stops refuse with
    /// [`BrokerError::InvalidRequest`].
    async fn modify_stop(
        &self,
        bracket_id: &str,
        new_stop: Price,
        new_qty: Option<Quantity>,
    ) -> Result<StopUpdate, BrokerError> {
        let _ = (bracket_id, new_stop, new_qty);
        Err(BrokerError::InvalidRequest(
            "modify_stop is not implemented by this broker adapter".into(),
        ))
    }

    /// Per-broker bracket-order capability flags. Defaults to no bracket
    /// support; adapters that implement the contract override this.
    fn bracket_capabilities(&self) -> BracketCapabilities {
        BracketCapabilities::none()
    }

    /// Fetch full active order book snapshot from broker.
    async fn fetch_order_book(&self) -> Result<Vec<OrderSnapshot>, BrokerError> {
        let _ = self;
        Err(BrokerError::InvalidRequest(
            "fetch_order_book is not implemented by this broker adapter".into(),
        ))
    }

    /// Reconcile a prior or ambiguous order submission by client correlation ID.
    ///
    /// Default implementation scans [`BrokerExecutor::fetch_order_book`] and
    /// matches via [`OrderSnapshot::matches_client_order_id`] (checking both
    /// exact UUIDs and compact wire tags).
    async fn find_by_client_order_id(
        &self,
        client_order_id: Uuid,
    ) -> Result<Option<OrderSnapshot>, BrokerError> {
        let book = self.fetch_order_book().await?;
        Ok(book
            .into_iter()
            .find(|snapshot| snapshot.matches_client_order_id(client_order_id)))
    }

    /// Fetch the broker's own executions (trades) of one order.
    async fn fetch_trades(&self, order_id: &str) -> Result<Vec<BrokerTrade>, BrokerError> {
        let _ = (self, order_id);
        Err(BrokerError::InvalidRequest(
            "fetch_trades is not implemented by this broker adapter".into(),
        ))
    }

    /// Fetch current Demat and intraday positions.
    async fn fetch_positions(&self) -> Result<Vec<BrokerPosition>, BrokerError> {
        let _ = self;
        Err(BrokerError::InvalidRequest(
            "fetch_positions is not implemented by this broker adapter".into(),
        ))
    }

    /// Fetch real-time available cash and margin balances.
    async fn fetch_margins(&self) -> Result<BrokerMargins, BrokerError> {
        let _ = self;
        Err(BrokerError::InvalidRequest(
            "fetch_margins is not implemented by this broker adapter".into(),
        ))
    }

    /// Preview the margin a basket of orders would block, including spread benefit.
    async fn estimate_basket_margin(
        &self,
        orders: &[OrderRequest],
    ) -> Result<BasketMarginEstimate, BrokerError> {
        let _ = (self, orders);
        Err(BrokerError::InvalidRequest(
            "estimate_basket_margin is not implemented by this broker adapter".into(),
        ))
    }

    /// Query the latest order status by broker order ID (polling fallback).
    async fn get_order_status(&self, order_id: &str) -> Result<OrderStatus, BrokerError>;
}

/// Optional broker-native iceberg placement (Kite Connect v3 variety
/// `iceberg`).
///
/// Brokers that meter iceberg legs themselves (currently Zerodha) implement
/// this by routing the parent through their native iceberg variety; the leg
/// count is derived from `parent.quantity / display_quantity`. Adapters for
/// venues without a native iceberg route (all but Zerodha today) fall back to
/// the slicer's synthetic iceberg runner, so the default implementation
/// returns [`BrokerError::InvalidRequest`].
#[async_trait]
pub trait IcebergOrderExecutor: Send + Sync {
    /// Place a parent order with broker-native iceberg legging.
    ///
    /// `display_quantity` is the per-leg visible quantity. The broker derives
    /// the leg count as `parent.quantity / display_quantity`, which per the
    /// gateway contract must divide exactly into 2..=50 legs.
    async fn place_iceberg_order(
        &self,
        parent: OrderRequest,
        display_quantity: Quantity,
    ) -> Result<OrderAck, BrokerError> {
        let _ = (parent, display_quantity);
        Err(BrokerError::InvalidRequest(
            "broker-native iceberg placement is not supported by this adapter".into(),
        ))
    }

    /// Derived native leg count for a parent/display pair, validated against
    /// the gateway contract (exact division, 2..=50 legs).
    fn native_iceberg_legs(
        &self,
        parent_quantity: Quantity,
        display_quantity: Quantity,
    ) -> Result<u32, BrokerError> {
        validate_native_legs(parent_quantity, display_quantity)
    }
}

/// Maximum number of resting orders the gate remembers (FIFO eviction).
pub const DEFAULT_RESTING_ORDER_CAPACITY: usize = 10_000;

/// Bounded FIFO `id -> V` index the gate keeps for orders and brackets it let through.
#[derive(Debug)]
struct BoundedIndex<V> {
    map: HashMap<String, V>,
    order: VecDeque<String>,
}

impl<V> Default for BoundedIndex<V> {
    fn default() -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
        }
    }
}

impl<V: Clone> BoundedIndex<V> {
    fn insert(&mut self, id: String, value: V) {
        if self.map.insert(id.clone(), value).is_none() {
            self.order.push_back(id);
        }
        while self.map.len() > DEFAULT_RESTING_ORDER_CAPACITY {
            match self.order.pop_front() {
                Some(old) => {
                    self.map.remove(&old);
                }
                None => break,
            }
        }
    }

    fn get(&self, id: &str) -> Option<V> {
        self.map.get(id).cloned()
    }

    fn remove(&mut self, id: &str) {
        if self.map.remove(id).is_some() {
            self.order.retain(|k| k != id);
        }
    }
}

/// Longest wait for the broker's order book and positions when checking an exit.
const EXIT_CHECK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// Orders placed through the gate: `order_id -> (instrument, algo_id)`.
type RestingOrders = BoundedIndex<(InstrumentId, String)>;
/// Brackets submitted through the gate: `bracket_id -> (entry side, current stop)`.
type GatedBrackets = BoundedIndex<(OrderSide, Price)>;

/// A wrapper around any [`BrokerExecutor`] that strictly enforces pre-trade risk checks
/// via a shared [`tantra_risk::SharedRiskEngine`] prior to forwarding orders to the broker.
///
/// This fulfills the SEBI mandate requiring a deterministic, stateful risk gate
/// between automated strategy decisions and broker execution. Placement, modify
/// bracket entry and bracket stop updates (tighten-only) are all gated.
pub struct RiskGatedExecutor<E: BrokerExecutor> {
    inner: E,
    risk_engine: tantra_risk::SharedRiskEngine,
    resting: std::sync::Mutex<RestingOrders>,
    brackets: std::sync::Mutex<GatedBrackets>,
    /// Per-`(instrument, product)` gate serialising the check-and-reserve section only
    /// (never held across the broker's placement call), so two exits never close the same
    /// quantity while placements on other keys proceed concurrently.
    exits: std::sync::Mutex<HashMap<PlacementKey, Arc<Mutex<()>>>>,
    /// Quantity of orders dispatched to the broker but not yet answered, so an exit's
    /// position check never misses an order still on its way to the broker.
    in_flight: std::sync::Mutex<HashMap<(PlacementKey, OrderSide), Decimal>>,
}

/// Serialisation key for placements: `(instrument, product)`.
type PlacementKey = (InstrumentId, Product);

/// Drops an in-flight reservation when the placement answered or failed.
struct Reservation<'a> {
    in_flight: &'a std::sync::Mutex<HashMap<(PlacementKey, OrderSide), Decimal>>,
    key: (PlacementKey, OrderSide),
    quantity: Decimal,
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        let mut map = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(held) = map.get_mut(&self.key) {
            *held -= self.quantity;
            if *held <= Decimal::ZERO {
                map.remove(&self.key);
            }
        }
    }
}

impl<E: BrokerExecutor> RiskGatedExecutor<E> {
    /// Create a new risk-gated broker executor.
    pub fn new(inner: E, risk_engine: tantra_risk::SharedRiskEngine) -> Self {
        Self {
            inner,
            risk_engine,
            resting: std::sync::Mutex::new(RestingOrders::default()),
            brackets: std::sync::Mutex::new(GatedBrackets::default()),
            exits: std::sync::Mutex::new(HashMap::new()),
            in_flight: std::sync::Mutex::new(HashMap::new()),
        }
    }

    /// Access the underlying broker executor.
    pub fn inner(&self) -> &E {
        &self.inner
    }

    /// Access the shared risk engine.
    pub fn risk_engine(&self) -> &tantra_risk::SharedRiskEngine {
        &self.risk_engine
    }

    fn resting_lock(&self) -> std::sync::MutexGuard<'_, RestingOrders> {
        self.resting.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn brackets_lock(&self) -> std::sync::MutexGuard<'_, GatedBrackets> {
        self.brackets.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Place an order through the mandatory risk gate.
    ///
    /// The order is synchronously evaluated against SEBI OTR limits, circuit price bands,
    /// max notional, daily loss, and platform kill switches. If the risk engine refuses
    /// the order, it is rejected immediately without touching the broker network.
    ///
    /// After the daily-loss limit halted trading, an order that only closes what the broker
    /// reports as held (less same-side orders still working) passes through
    /// [`tantra_risk::RiskEngine::check_order_reducing`]; only that refusal path reads the
    /// broker. An order carries no product, so an instrument held in more than one product
    /// cannot be closed this way. Placements on the same `(instrument, product)` are
    /// serialised through the check-and-reserve section; the lock is released before the
    /// broker call, and the reservation is rolled back when the broker answers or errs.
    pub async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError> {
        let key: PlacementKey = (req.instrument.clone(), req.product);
        let gate = {
            let mut exits = self.exits.lock().unwrap_or_else(|e| e.into_inner());
            if exits.len() > 4096 {
                exits.retain(|_, g| Arc::strong_count(g) > 1);
            }
            exits.entry(key.clone()).or_default().clone()
        };
        let placing = gate.lock().await;
        let reservation = self.check_and_reserve(&req, &key).await?;
        drop(placing);
        let instrument = req.instrument.clone();
        let algo_id = req.algo_id.to_string();

        // 2. Dispatch to Broker (no gate lock held; reservation rolls back on drop).
        let result = self.inner.place_order(req).await;
        drop(reservation);
        let ack = result?;
        // A broker-rejected order never rests, so it cannot be modified later.
        if ack.status != OrderStatus::Rejected {
            self.resting_lock()
                .insert(ack.order_id.clone(), (instrument, algo_id));
        }
        Ok(ack)
    }

    /// Run the risk gate and reserve the order's quantity as in flight.
    async fn check_and_reserve(
        &self,
        req: &OrderRequest,
        key: &PlacementKey,
    ) -> Result<Reservation<'_>, BrokerError> {
        let now = Utc::now();

        // 1. Mandatory Pre-Trade Risk Gate Evaluation. A refusal a closing order could lift
        // is not recorded until it is known whether the order closes.
        let first = self.risk_engine.with(|engine| {
            engine
                .check_order_deferring_exit(req, now)
                .map_err(Box::new)
        });
        if let Err(gate) = first {
            let deferred = match *gate {
                tantra_risk::GateRefusal::Final(refusal) => return Err(BrokerError::from(refusal)),
                tantra_risk::GateRefusal::LiftableByExit(deferred) => deferred,
            };
            match tokio::time::timeout(EXIT_CHECK_TIMEOUT, self.closable(req)).await {
                Ok(Ok(room)) if req.quantity.as_decimal() <= room => {
                    self.risk_engine.with(|engine| {
                        engine
                            .check_order_reducing(req, now)
                            .map_err(BrokerError::from)
                    })?;
                }
                _ => {
                    let refusal = self
                        .risk_engine
                        .with(|engine| engine.record_deferred_refusal(deferred));
                    return Err(BrokerError::from(refusal));
                }
            }
        }

        let quantity = req.quantity.as_decimal();
        let side_key = (key.clone(), req.side);
        *self
            .in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(side_key.clone())
            .or_insert(Decimal::ZERO) += quantity;
        Ok(Reservation {
            in_flight: &self.in_flight,
            key: side_key,
            quantity,
        })
    }

    /// The quantity `order` may close at the broker now: the position on the side it closes,
    /// less the unfilled rest of same-side working orders and in-flight placements, all scoped to
    /// `order.product`; never below zero. The order book is read first, so an exit
    /// filling between the reads errs on the safe side.
    async fn closable(&self, order: &OrderRequest) -> Result<Decimal, BrokerError> {
        let working: Decimal = self
            .inner
            .fetch_order_book()
            .await?
            .iter()
            .filter(|o| {
                o.instrument == order.instrument
                    && o.side == order.side
                    && !o.status.is_terminal()
                    // An order the broker reports without a product is counted (safe side).
                    && o.product.is_none_or(|p| p == order.product)
            })
            .map(|o| (o.quantity.as_decimal() - o.filled_quantity.as_decimal()).max(Decimal::ZERO))
            .sum();
        // Orders dispatched but not yet answered (this order's own reservation excluded:
        // it is taken only after the check passes).
        let in_flight = self
            .in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&((order.instrument.clone(), order.product), order.side))
            .copied()
            .unwrap_or(Decimal::ZERO);
        let working = working + in_flight;
        let positions: Vec<BrokerPosition> = self
            .inner
            .fetch_positions()
            .await?
            .into_iter()
            .filter(|p| {
                p.instrument == order.instrument
                    && p.product == order.product
                    && p.side != crate::types::PositionSide::Flat
            })
            .collect();
        let net: Decimal = positions
            .iter()
            .map(|p| match p.side {
                crate::types::PositionSide::Long => p.quantity.as_decimal(),
                crate::types::PositionSide::Short => -p.quantity.as_decimal(),
                crate::types::PositionSide::Flat => Decimal::ZERO,
            })
            .sum();
        let held = match order.side {
            OrderSide::Sell => net,
            OrderSide::Buy => -net,
        };
        Ok((held - working).max(Decimal::ZERO))
    }

    /// Cancel an order and record cancellation in the risk engine for OTR tracking.
    pub async fn cancel_order(&self, order_id: &str, algo_id: &str) -> Result<(), BrokerError> {
        self.inner.cancel_order(order_id).await?;
        self.resting_lock().remove(order_id);
        self.risk_engine
            .with(|engine| engine.record_cancellation(algo_id, Utc::now()));
        Ok(())
    }

    /// Notify the risk engine of an execution fill report to update OTR and positions.
    pub async fn on_fill(&self, fill: &FillReport) {
        self.risk_engine.with(|engine| engine.record_fill(fill));
    }
}

/// [`BrokerExecutor`] for `Arc<T>`: trait-object brokers (`Arc<dyn BrokerExecutor>`)
/// remain composable under [`RateLimitedBroker`] and [`RiskGatedExecutor`].
#[async_trait]
impl<T: BrokerExecutor + ?Sized> BrokerExecutor for Arc<T> {
    fn name(&self) -> &str {
        (**self).name()
    }

    async fn health_check(&self) -> Result<BrokerHealth, BrokerError> {
        (**self).health_check().await
    }

    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError> {
        (**self).place_order(req).await
    }

    async fn place_validated_order(&self, order: ValidatedOrder) -> Result<OrderAck, BrokerError> {
        (**self).place_validated_order(order).await
    }

    async fn cancel_order(&self, order_id: &str) -> Result<(), BrokerError> {
        (**self).cancel_order(order_id).await
    }

    async fn modify_order(
        &self,
        order_id: &str,
        new_price: Option<Price>,
        new_quantity: Option<Quantity>,
    ) -> Result<OrderAck, BrokerError> {
        (**self)
            .modify_order(order_id, new_price, new_quantity)
            .await
    }

    async fn submit_bracket(&self, spec: BracketOrderSpec) -> Result<BracketTicket, BrokerError> {
        (**self).submit_bracket(spec).await
    }

    async fn modify_stop(
        &self,
        bracket_id: &str,
        new_stop: Price,
        new_qty: Option<Quantity>,
    ) -> Result<StopUpdate, BrokerError> {
        (**self).modify_stop(bracket_id, new_stop, new_qty).await
    }

    fn bracket_capabilities(&self) -> BracketCapabilities {
        (**self).bracket_capabilities()
    }

    async fn fetch_order_book(&self) -> Result<Vec<OrderSnapshot>, BrokerError> {
        (**self).fetch_order_book().await
    }

    async fn find_by_client_order_id(
        &self,
        client_order_id: Uuid,
    ) -> Result<Option<OrderSnapshot>, BrokerError> {
        (**self).find_by_client_order_id(client_order_id).await
    }

    async fn fetch_trades(&self, order_id: &str) -> Result<Vec<BrokerTrade>, BrokerError> {
        (**self).fetch_trades(order_id).await
    }

    async fn fetch_positions(&self) -> Result<Vec<BrokerPosition>, BrokerError> {
        (**self).fetch_positions().await
    }

    async fn fetch_margins(&self) -> Result<BrokerMargins, BrokerError> {
        (**self).fetch_margins().await
    }

    async fn estimate_basket_margin(
        &self,
        orders: &[OrderRequest],
    ) -> Result<BasketMarginEstimate, BrokerError> {
        (**self).estimate_basket_margin(orders).await
    }

    async fn get_order_status(&self, order_id: &str) -> Result<OrderStatus, BrokerError> {
        (**self).get_order_status(order_id).await
    }
}

/// The risk-gated wrapper is itself a [`BrokerExecutor`], so it can be stored as
/// `Arc<dyn BrokerExecutor>` and composed under any further wrapper.
///
/// Gated paths: placement ([`RiskGatedExecutor::place_order`]), `modify_order`
/// (refused fail-closed for orders unknown to the gate; otherwise checked as a
/// `Decision::ModifyOrder`), and the entry leg of `submit_bracket`. Passive reads
/// and the trait-level `cancel_order` (which carries no `algo_id`) delegate to the
/// inner broker; a successful cancel drops the order from the gate's resting index.
/// Use the inherent [`RiskGatedExecutor::cancel_order`] when OTR recording is
/// required.
#[async_trait]
impl<E: BrokerExecutor> BrokerExecutor for RiskGatedExecutor<E> {
    fn name(&self) -> &str {
        self.inner.name()
    }

    async fn health_check(&self) -> Result<BrokerHealth, BrokerError> {
        self.inner.health_check().await
    }

    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError> {
        self.place_order(req).await
    }

    async fn place_validated_order(&self, order: ValidatedOrder) -> Result<OrderAck, BrokerError> {
        self.place_order(order.into_inner()).await
    }

    async fn cancel_order(&self, order_id: &str) -> Result<(), BrokerError> {
        self.inner.cancel_order(order_id).await?;
        self.resting_lock().remove(order_id);
        Ok(())
    }

    async fn modify_order(
        &self,
        order_id: &str,
        new_price: Option<Price>,
        new_quantity: Option<Quantity>,
    ) -> Result<OrderAck, BrokerError> {
        let known = self.resting_lock().get(order_id);
        let Some((instrument, algo_id)) = known else {
            return Err(BrokerError::from(tantra_risk::RiskRefusal::InvalidOrder {
                error: "modify refused: order unknown to the risk gate".into(),
            }));
        };
        let decision = Decision::ModifyOrder {
            instrument,
            new_qty: new_quantity,
            new_price,
            // Registered when the order was placed; the gate checks registration again.
            algo_id: tantra_core::AlgoId::new(algo_id),
            rationale: None,
        };
        self.risk_engine.with(|engine| {
            engine
                .check_decision(&decision, Utc::now())
                .map_err(BrokerError::from)
        })?;
        self.inner
            .modify_order(order_id, new_price, new_quantity)
            .await
    }

    async fn submit_bracket(&self, spec: BracketOrderSpec) -> Result<BracketTicket, BrokerError> {
        self.risk_engine.with(|engine| {
            engine
                .check_order(&spec.entry, Utc::now())
                .map_err(BrokerError::from)
        })?;
        let side = spec.entry.side;
        let initial_stop = spec.initial_stop;
        let ticket = self.inner.submit_bracket(spec).await?;
        self.brackets_lock()
            .insert(ticket.bracket_id.clone(), (side, initial_stop));
        Ok(ticket)
    }

    async fn modify_stop(
        &self,
        bracket_id: &str,
        new_stop: Price,
        new_qty: Option<Quantity>,
    ) -> Result<StopUpdate, BrokerError> {
        // Stops may only tighten (`RiskEngine::check_stop_update`); a bracket the gate
        // did not see is refused fail-closed. Tightening is allowed under halts since
        // it only reduces risk.
        let Some((side, current_stop)) = self.brackets_lock().get(bracket_id) else {
            return Err(BrokerError::from(tantra_risk::RiskRefusal::InvalidOrder {
                error: "stop update refused: bracket unknown to the risk gate".into(),
            }));
        };
        self.risk_engine.with(|engine| {
            engine
                .check_stop_update(side, current_stop, new_stop, Utc::now())
                .map_err(BrokerError::from)
        })?;
        let update = self
            .inner
            .modify_stop(bracket_id, new_stop, new_qty)
            .await?;
        self.brackets_lock()
            .insert(bracket_id.to_string(), (side, update.stop));
        Ok(update)
    }

    fn bracket_capabilities(&self) -> BracketCapabilities {
        self.inner.bracket_capabilities()
    }

    async fn fetch_order_book(&self) -> Result<Vec<OrderSnapshot>, BrokerError> {
        self.inner.fetch_order_book().await
    }

    async fn find_by_client_order_id(
        &self,
        client_order_id: Uuid,
    ) -> Result<Option<OrderSnapshot>, BrokerError> {
        self.inner.find_by_client_order_id(client_order_id).await
    }

    async fn fetch_trades(&self, order_id: &str) -> Result<Vec<BrokerTrade>, BrokerError> {
        self.inner.fetch_trades(order_id).await
    }

    async fn fetch_positions(&self) -> Result<Vec<BrokerPosition>, BrokerError> {
        self.inner.fetch_positions().await
    }

    async fn fetch_margins(&self) -> Result<BrokerMargins, BrokerError> {
        self.inner.fetch_margins().await
    }

    async fn estimate_basket_margin(
        &self,
        orders: &[OrderRequest],
    ) -> Result<BasketMarginEstimate, BrokerError> {
        self.inner.estimate_basket_margin(orders).await
    }

    async fn get_order_status(&self, order_id: &str) -> Result<OrderStatus, BrokerError> {
        self.inner.get_order_status(order_id).await
    }
}

#[derive(Debug, Clone)]
struct MockOrderState {
    request: OrderRequest,
    product: Product,
    status: OrderStatus,
    filled_quantity: Quantity,
}

/// In-memory bracket state kept by [`MockBrokerExecutor`] so `modify_stop`
/// round-trips against the ticket returned by `submit_bracket`.
#[derive(Debug, Clone)]
struct MockBracketState {
    /// Broker order id of the stop child order (deterministic client order id).
    stop_id: String,
    /// Quantity currently covered by the resting stop.
    stop_qty: Quantity,
}

/// Simulated default cash balance: INR 1,000,000.00
fn simulated_cash() -> Money {
    Money::inr(Decimal::from(1_000_000u64))
}

/// A thread-safe mock broker executor for integration testing and deterministic simulation.
#[derive(Debug)]
pub struct MockBrokerExecutor {
    orders: Arc<Mutex<HashMap<String, MockOrderState>>>,
    auto_fill: bool,
    /// Reject every order/cancel attempt (simulated broker outage / refusal).
    reject: bool,
    positions: Arc<Mutex<Vec<BrokerPosition>>>,
    margins: Arc<Mutex<BrokerMargins>>,
    health_ok: bool,
    /// Every order submitted through this mock, in submission order.
    placed: Arc<Mutex<Vec<OrderRequest>>>,
    /// Brackets submitted through this mock, keyed by bracket id.
    brackets: Arc<Mutex<HashMap<String, MockBracketState>>>,
    /// Bracket-order capability flags driving placement strategy selection.
    bracket_caps: BracketCapabilities,
}

impl MockBrokerExecutor {
    /// Create a new mock broker executor.
    pub fn new(auto_fill: bool) -> Self {
        Self {
            orders: Arc::new(Mutex::new(HashMap::new())),
            auto_fill,
            reject: false,
            positions: Arc::new(Mutex::new(Vec::new())),
            margins: Arc::new(Mutex::new(BrokerMargins {
                available_cash: simulated_cash(),
                used_margin: Money::inr(Decimal::ZERO),
                collateral: Money::inr(Decimal::ZERO),
            })),
            health_ok: true,
            placed: Arc::new(Mutex::new(Vec::new())),
            brackets: Arc::new(Mutex::new(HashMap::new())),
            bracket_caps: BracketCapabilities::default(),
        }
    }

    /// A mock that accepts every order and leaves it resting as `New`
    /// (auto-fill disabled) — the canonical deterministic test broker.
    pub fn accept_all() -> Self {
        Self::new(false)
    }

    /// A mock that rejects every order and cancellation (broker refusal mode).
    pub fn reject_all() -> Self {
        Self::new(false).with_reject_all()
    }

    /// Simulate a broker that refuses every order and cancellation.
    pub fn with_reject_all(mut self) -> Self {
        self.reject = true;
        self
    }

    /// Configure the bracket-order capability flags for this mock.
    pub fn with_bracket_capabilities(mut self, caps: BracketCapabilities) -> Self {
        self.bracket_caps = caps;
        self
    }

    /// Every order request submitted through this mock, in submission order.
    pub async fn placed_orders(&self) -> Vec<OrderRequest> {
        self.placed.lock().await.clone()
    }

    /// Configure the simulated cash/margin balances returned by `fetch_margins`.
    pub fn with_margins(self, margins: BrokerMargins) -> Self {
        let margins = Arc::new(Mutex::new(margins));
        Self { margins, ..self }
    }

    /// Configure the simulated holdings returned by `fetch_positions`.
    pub fn with_positions(self, positions: Vec<BrokerPosition>) -> Self {
        let positions = Arc::new(Mutex::new(positions));
        Self { positions, ..self }
    }

    /// Simulate a broker session failure (health_check reports unhealthy).
    pub fn with_session_down(mut self) -> Self {
        self.health_ok = false;
        self
    }
}

#[async_trait]
impl BrokerExecutor for MockBrokerExecutor {
    fn name(&self) -> &str {
        "mock"
    }

    async fn health_check(&self) -> Result<BrokerHealth, BrokerError> {
        Ok(BrokerHealth {
            broker: "mock".into(),
            session_valid: self.health_ok,
            authenticated_user: if self.health_ok {
                Some("mock-user".into())
            } else {
                None
            },
            latency: None,
            detail: if self.health_ok {
                "simulated session active".into()
            } else {
                "simulated session down".into()
            },
        })
    }

    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError> {
        // Record every submission (rejection or not) for test assertions.
        self.placed.lock().await.push(req.clone());

        if self.reject {
            return Err(BrokerError::Rejected(
                "mock broker configured to reject orders".into(),
            ));
        }

        let order_id = format!("MOCK-{}", Uuid::new_v4().simple());
        let initial_status = if self.auto_fill {
            OrderStatus::Filled
        } else {
            OrderStatus::New
        };

        let ack = OrderAck {
            order_id: order_id.clone(),
            client_order_id: req.client_order_id,
            exchange_order_id: Some(format!("EX-{order_id}")),
            status: initial_status,
            timestamp: Utc::now(),
            correlation_id: req.correlation_id,
            client_id: req.client_id.clone(),
            trace_context: None,
        };

        let mut lock = self.orders.lock().await;
        let filled_quantity = if self.auto_fill {
            req.quantity
        } else {
            Quantity::ZERO
        };
        lock.insert(
            order_id,
            MockOrderState {
                request: req,
                product: Product::Delivery,
                status: initial_status,
                filled_quantity,
            },
        );

        Ok(ack)
    }

    async fn cancel_order(&self, order_id: &str) -> Result<(), BrokerError> {
        if self.reject {
            return Err(BrokerError::Rejected(
                "mock broker configured to reject cancellations".into(),
            ));
        }
        let mut lock = self.orders.lock().await;
        if let Some(state) = lock.get_mut(order_id) {
            if state.status.is_terminal() {
                return Err(BrokerError::InvalidRequest(format!(
                    "cannot cancel order {} in terminal state {:?}",
                    order_id, state.status
                )));
            }
            state.status = OrderStatus::Cancelled;
            Ok(())
        } else {
            Err(BrokerError::OrderNotFound(order_id.to_string()))
        }
    }

    async fn fetch_order_book(&self) -> Result<Vec<OrderSnapshot>, BrokerError> {
        let lock = self.orders.lock().await;
        let mut book = Vec::new();
        for (order_id, state) in lock.iter() {
            let req = &state.request;
            book.push(OrderSnapshot {
                average_price: None,
                order_id: order_id.clone(),
                client_order_id: Some(req.client_order_id.as_uuid()),
                exchange_order_id: Some(format!("EX-{order_id}")),
                tag: Some(OrderTag::from_request(req).wire_tag_full()),
                instrument: req.instrument.clone(),
                side: req.side,
                order_type: req.order_type,
                quantity: req.quantity,
                filled_quantity: state.filled_quantity,
                price: req.order_type.limit_price(),
                trigger_price: req.order_type.trigger_price(),
                status: state.status,
                product: Some(state.product),
                timestamp: Utc::now(),
            });
        }
        Ok(book)
    }

    async fn fetch_positions(&self) -> Result<Vec<BrokerPosition>, BrokerError> {
        let lock = self.positions.lock().await;
        Ok(lock.clone())
    }

    async fn fetch_margins(&self) -> Result<BrokerMargins, BrokerError> {
        let lock = self.margins.lock().await;
        Ok(*lock)
    }

    async fn get_order_status(&self, order_id: &str) -> Result<OrderStatus, BrokerError> {
        let lock = self.orders.lock().await;
        if let Some(state) = lock.get(order_id) {
            Ok(state.status)
        } else {
            Err(BrokerError::OrderNotFound(order_id.to_string()))
        }
    }

    fn bracket_capabilities(&self) -> BracketCapabilities {
        self.bracket_caps
    }

    async fn submit_bracket(&self, spec: BracketOrderSpec) -> Result<BracketTicket, BrokerError> {
        let caps = self.bracket_caps;
        if !caps.native_bo && !caps.emulated_multileg {
            return Err(BrokerError::InvalidRequest(
                "mock broker has no bracket placement strategy (native_bo=false, emulated_multileg=false)"
                    .into(),
            ));
        }

        // Native BO/CO: the broker holds entry + stop as a single bracket
        // order, so the ticket's legs collapse onto the one native order.
        if caps.native_bo {
            let entry_qty = spec.entry.quantity;
            self.place_order(spec.entry).await?;
            let bracket_id = format!("MOCK-BO-{}", Uuid::new_v4().simple());
            // Native BO: entry and stop collapse onto the single broker order.
            let stop_id = bracket_id.clone();
            let ticket = BracketTicket {
                bracket_id: bracket_id.clone(),
                entry_id: bracket_id.clone(),
                stop_id,
                target_ids: Vec::new(),
            };
            self.brackets.lock().await.insert(
                bracket_id,
                MockBracketState {
                    stop_id: ticket.stop_id.clone(),
                    stop_qty: entry_qty,
                },
            );
            return Ok(ticket);
        }

        // Emulated multileg: entry + resting stop child + one order per
        // target leg, each recorded in the mock order store.
        let instrument = spec.entry.instrument.clone();
        let side = spec.entry.side;
        let algo_id = spec.entry.algo_id.clone();
        let entry_qty = spec.entry.quantity;
        let entry_ack = self.place_order(spec.entry).await?;
        let stop_req = OrderRequest::with_id(
            Uuid::new_v4(),
            instrument.clone(),
            side.opposite(),
            OrderType::StopLoss(spec.initial_stop),
            entry_qty,
            algo_id.clone(),
        );
        self.place_order(stop_req).await?;
        let bracket_id = format!("MOCK-BR-{}", Uuid::new_v4().simple());
        let stop_id = stop_client_order_id(&bracket_id);
        let mut target_ids = Vec::with_capacity(spec.targets.len());
        for (i, leg) in spec.targets.iter().enumerate() {
            let req = OrderRequest::with_id(
                Uuid::new_v4(),
                instrument.clone(),
                side.opposite(),
                OrderType::Limit(leg.price),
                leg.qty,
                algo_id.clone(),
            );
            self.place_order(req).await?;
            target_ids.push(format!("{bracket_id}#target-{i}"));
        }
        let ticket = BracketTicket {
            bracket_id: bracket_id.clone(),
            entry_id: entry_ack.order_id,
            stop_id: stop_id.clone(),
            target_ids,
        };
        self.brackets.lock().await.insert(
            bracket_id,
            MockBracketState {
                stop_id,
                stop_qty: entry_qty,
            },
        );
        Ok(ticket)
    }

    async fn modify_stop(
        &self,
        bracket_id: &str,
        new_stop: Price,
        new_qty: Option<Quantity>,
    ) -> Result<StopUpdate, BrokerError> {
        let mut brackets = self.brackets.lock().await;
        let state = brackets
            .get_mut(bracket_id)
            .ok_or_else(|| BrokerError::OrderNotFound(bracket_id.to_string()))?;
        if let Some(qty) = new_qty {
            state.stop_qty = qty;
        }
        Ok(StopUpdate {
            bracket_id: bracket_id.to_string(),
            order_id: state.stop_id.clone(),
            stop: new_stop,
            qty: state.stop_qty,
            ts: Utc::now(),
        })
    }
}
