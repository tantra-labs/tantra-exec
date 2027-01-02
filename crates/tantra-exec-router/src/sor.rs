//! Resilient Smart Order Router v2 (plan §3.5, M4).
//!
//! [`ResilientRouter`] is the multi-broker SOR: cost-optimized and
//! latency-aware routing strategies over registered broker accounts, gated
//! by per-account health circuit breakers ([`crate::health`]) and SEBI OTR
//! balancing ([`crate::otr`]), with transparent automated failover.
//!
//! # Routing decision per request
//! 1. Filter registered accounts by health (`Closed`/`HalfOpen`) and OTR
//!    eligibility (ceiling not breached once enforcement has armed).
//! 2. Rank by the configured [`RoutePolicy`]:
//!    - [`RoutePolicy::CostOptimized`] — modeled brokerage ascending, OTR
//!      ratio as the tiebreak (delivery flows land on zero-brokerage
//!      accounts, intraday/derivative flows on flat-fee brokers).
//!    - [`RoutePolicy::LowestLatency`] — rolling RTT ascending.
//!    - [`RoutePolicy::Pinned`] — the pinned account first, everyone else
//!      behind it by account name.
//! 3. Place through the top candidate. On `Transport`/`Timeout` failure the
//!    hop advances to the next-ranked account (transparent automated
//!    failover, plan §4 M4 item 5), up to `max_failover_hops`.
//! 4. Post-send [`BrokerError::OutcomeUnknown`] triggers order-book
//!    reconciliation (`find_by_client_order_id`) on the same broker, never
//!    fails over to another broker, and never trips the circuit breaker.
//! 5. Business-level outcomes (broker rejections) count as gateway-reached
//!    OTR actions and never trigger failover — re-routing a broker-rejected
//!    order would risk double execution.
//!
//! Modifications and cancellations are stateful: they always target the
//! account that owns the child order (failover only applies to new orders).
//! The ownership ledger maps every broker order ID back to its account and
//! parent correlation ID for [`ResilientRouter::record_fill_for_order`],
//! [`ResilientRouter::route_modify`], [`ResilientRouter::route_cancel`], and
//! [`ResilientRouter::live_quantity_for_parent`]. The ledger is bounded to
//! live orders: feed every stream event to [`ResilientRouter::observe_event`]
//! and terminal orders are evicted. After a restart or broker reconnect,
//! [`ResilientRouter::rehydrate`] rebuilds it from each account's order book
//! (open orders only), and an optional [`OrderCorrelationStore`] keeps broker
//! order id → client order id durable.
//!
//! Pre-trade SEBI risk gating stays upstream of this layer: wrap registry
//! executors in [`tantra_exec_core::RiskGatedExecutor`], or use the legacy
//! [`crate::SmartOrderRouter`] for the integrated risk-engine flow.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use uuid::Uuid;

use tantra_core::{
    BasketExecutionSequence, CancelRequest, ModifyRequest, OrderAck, OrderRequest, OrderSide, Price,
};
use tantra_exec_core::{
    BrokerError, BrokerExecutionEvent, BrokerExecutor, CorrelationKey, DecodedOrderTag,
    OrderCorrelationStore, Product,
};

use crate::cost::BrokerCostModel;
use crate::health::{CircuitState, HealthTracker};
use crate::otr::{OtrBalanceConfig, OtrLedger};

/// Routing strategy applied across eligible accounts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoutePolicy {
    /// Rank by modeled brokerage ascending; ties break to the account with
    /// the most OTR headroom. Delivers the plan's cost-optimized split:
    /// delivery → zero-brokerage, intraday/derivatives → flat-fee.
    CostOptimized,
    /// Rank by rolling RTT ascending; unsampled accounts probe first
    /// (optimistic discovery, then measured-fast sticky ranking).
    LowestLatency,
    /// Pin the named account first; remaining accounts follow by name.
    Pinned(String),
}

/// Resilient-router configuration bundle.
#[derive(Debug, Clone, PartialEq)]
pub struct SorConfig {
    /// Account-ranking strategy.
    pub policy: RoutePolicy,
    /// Health circuit-breaker thresholds.
    pub health: crate::health::HealthConfig,
    /// SEBI OTR balancing thresholds.
    pub otr: OtrBalanceConfig,
    /// Failover budget for transport-level failures on new orders
    /// (plan default: 1 hop — primary faulted → next-ranked secondary).
    pub max_failover_hops: u32,
}

impl Default for SorConfig {
    fn default() -> Self {
        Self {
            policy: RoutePolicy::CostOptimized,
            health: crate::health::HealthConfig::default(),
            otr: OtrBalanceConfig::default(),
            max_failover_hops: 1,
        }
    }
}

/// One registered broker account.
pub struct BrokerRegistration {
    /// Routing-stable account label.
    pub name: String,
    /// Broker executor adapter (may already be rate-limited / risk-gated).
    pub executor: Arc<dyn BrokerExecutor>,
    /// Static brokerage model used by cost-based ranking.
    pub cost: BrokerCostModel,
    /// Rolling health circuit breaker.
    pub health: HealthTracker,
    /// Live SEBI OTR accounting.
    pub ledger: Mutex<OtrLedger>,
}

/// Operational snapshot for dashboards and ops tooling.
#[derive(Debug, Clone, PartialEq)]
pub struct BrokerStatus {
    /// Account label.
    pub name: String,
    /// Derived circuit-breaker state.
    pub circuit: CircuitState,
    /// Current OTR ratio (order actions / trades, provisional denominator 1).
    pub otr_ratio: Decimal,
    /// Executed trades on the account.
    pub trades: u64,
}

/// Placement result tagged with the serving account.
#[derive(Debug, Clone, PartialEq)]
pub struct RoutedAck {
    /// Account label the order was placed through.
    pub broker: String,
    /// Broker acknowledgement.
    pub ack: OrderAck,
}

/// Live child order snapshot linked to a parent `correlation_id` across accounts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParentChildOrder {
    /// Owning broker account label.
    pub account: String,
    /// Broker order ID.
    pub order_id: String,
    /// Child client order ID, if known.
    pub client_order_id: Option<Uuid>,
    /// Parent correlation ID.
    pub correlation_id: Option<Uuid>,
    /// Target child quantity.
    pub target: Decimal,
    /// Filled child quantity.
    pub filled: Decimal,
    /// Remaining live quantity (`(target - filled).max(0)`).
    pub remaining: Decimal,
}

/// Ownership record: owning account plus fill progress and parent linkage
/// so live exposure per parent can be queried across accounts and fully filled
/// orders are released without waiting for a terminal event.
#[derive(Debug, Clone)]
struct Owned {
    account: String,
    client_order_id: Option<Uuid>,
    correlation_id: Option<Uuid>,
    target: Decimal,
    filled: Decimal,
}

/// Resilient Smart Order Router v2: multi-broker registration, health
/// circuit breakers, cost-optimized routing, OTR balancing, and automated
/// transport-level failover.
pub struct ResilientRouter {
    config: SorConfig,
    registered: Mutex<Vec<Arc<BrokerRegistration>>>,
    /// Broker order ID → owning account (stateful modify/cancel/fill paths).
    ownership: Mutex<HashMap<String, Owned>>,
    /// Optional durable broker order id → client order id map.
    correlation: Option<Arc<dyn OrderCorrelationStore>>,
}

/// Outcome of [`ResilientRouter::rehydrate`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RehydrateReport {
    /// Open orders now owned.
    pub owned: usize,
    /// Terminal orders found (and released).
    pub released: usize,
    /// `(account, error text)` for accounts whose order book fetch failed.
    pub failed: Vec<(String, String)>,
}

impl Default for ResilientRouter {
    fn default() -> Self {
        Self::new(SorConfig::default())
    }
}

impl ResilientRouter {
    /// Router under `config`.
    pub fn new(config: SorConfig) -> Self {
        Self {
            config,
            registered: Mutex::new(Vec::new()),
            ownership: Mutex::new(HashMap::new()),
            correlation: None,
        }
    }

    /// Attach a correlation store recording broker order id → client id.
    #[must_use]
    pub fn with_correlation_store(mut self, store: Arc<dyn OrderCorrelationStore>) -> Self {
        self.correlation = Some(store);
        self
    }

    fn own(
        &self,
        account: &str,
        order_id: &str,
        client_order_id: Option<Uuid>,
        correlation_id: Option<Uuid>,
        target: Decimal,
        filled: Decimal,
    ) {
        self.ownership
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                order_id.to_string(),
                Owned {
                    account: account.to_string(),
                    client_order_id,
                    correlation_id,
                    target,
                    filled,
                },
            );
        if let (Some(store), Some(id)) = (&self.correlation, client_order_id)
            && !id.is_nil()
            && let Err(error) = store.record(&CorrelationKey::new(account, order_id), id)
        {
            tracing::warn!(%error, order_id, "correlation record failed");
        }
    }

    /// Drop ownership of `order_id` (and its correlation entry). Returns
    /// whether it was owned.
    pub fn release_order(&self, order_id: &str) -> bool {
        let owner = self
            .ownership
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(order_id);
        let Some(Owned { account, .. }) = owner else {
            return false;
        };
        if let Some(store) = &self.correlation
            && let Err(error) = store.remove(&CorrelationKey::new(account, order_id))
        {
            tracing::warn!(%error, order_id, "correlation remove failed");
        }
        true
    }

    /// Whether a live order with this broker order id is owned by an account of this router.
    pub fn owns_order(&self, order_id: &str) -> bool {
        self.ownership
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(order_id)
    }

    /// Number of orders currently owned.
    pub fn tracked_orders(&self) -> usize {
        self.ownership
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    /// Aggregate remaining live quantity across all accounts for `parent_id`
    /// (matching children whose `correlation_id == Some(parent_id)` or
    /// standalone orders whose `client_order_id == Some(parent_id)`).
    pub fn live_quantity_for_parent(&self, parent_id: Uuid) -> Decimal {
        self.ownership
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .filter(|owned| {
                owned.correlation_id == Some(parent_id)
                    || (owned.correlation_id.is_none() && owned.client_order_id == Some(parent_id))
            })
            .map(|owned| (owned.target - owned.filled).max(Decimal::ZERO))
            .sum()
    }

    /// Detailed snapshot of live child orders correlated with `parent_id`
    /// across all accounts.
    pub fn live_orders_for_parent(&self, parent_id: Uuid) -> Vec<ParentChildOrder> {
        let mut out: Vec<ParentChildOrder> = self
            .ownership
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|(_, owned)| {
                owned.correlation_id == Some(parent_id)
                    || (owned.correlation_id.is_none() && owned.client_order_id == Some(parent_id))
            })
            .map(|(order_id, owned)| ParentChildOrder {
                account: owned.account.clone(),
                order_id: order_id.clone(),
                client_order_id: owned.client_order_id,
                correlation_id: owned.correlation_id,
                target: owned.target,
                filled: owned.filled,
                remaining: (owned.target - owned.filled).max(Decimal::ZERO),
            })
            .collect();
        out.sort_by(|a, b| a.account.cmp(&b.account).then(a.order_id.cmp(&b.order_id)));
        out
    }

    /// Feed one broker stream event: terminal orders are released so the
    /// ownership ledger stays bounded to live orders; fills credit OTR.
    /// Consumers should pass every stream event through here.
    pub fn observe_event(&self, event: &BrokerExecutionEvent) {
        match event {
            BrokerExecutionEvent::OrderCancelled { order_id, .. } => {
                self.release_order(order_id);
            }
            BrokerExecutionEvent::OrderRejected {
                order_id: Some(order_id),
                ..
            } => {
                self.release_order(order_id);
            }
            BrokerExecutionEvent::OrderAck(ack) if ack.status.is_terminal() => {
                self.release_order(&ack.order_id);
            }
            BrokerExecutionEvent::Fill(fill) => {
                self.record_fill_for_order(&fill.order_id);
                let cumulative = fill
                    .fill_id
                    .rsplit_once(':')
                    .and_then(|(_, suffix)| suffix.parse::<Decimal>().ok());
                let done = {
                    let mut ownership = self.ownership.lock().unwrap_or_else(|e| e.into_inner());
                    ownership.get_mut(&fill.order_id).is_some_and(|owned| {
                        // Fill ids are cumulative: prefer max() so a replayed
                        // fill cannot double-count.
                        owned.filled = match cumulative {
                            Some(c) => owned.filled.max(c),
                            None => owned.filled + fill.quantity.value(),
                        };
                        owned.target > Decimal::ZERO && owned.filled >= owned.target
                    })
                };
                if done {
                    self.release_order(&fill.order_id);
                }
            }
            BrokerExecutionEvent::Unmatched(update) if update.status.is_terminal() => {
                self.release_order(&update.order_id);
            }
            _ => {}
        }
    }

    /// Rebuild ownership from every account's broker order book. Call on
    /// start (and after a broker reconnect): the order book plus order tags
    /// are the durable source for ownership after a restart. Per-account
    /// fetch failures are reported, not fatal.
    pub async fn rehydrate(&self) -> RehydrateReport {
        let registrations: Vec<Arc<BrokerRegistration>> = self
            .registered
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let mut report = RehydrateReport::default();
        for registration in registrations {
            match registration.executor.fetch_order_book().await {
                Ok(book) => {
                    for snapshot in book {
                        if snapshot.status.is_terminal() {
                            self.release_order(&snapshot.order_id);
                            report.released += 1;
                        } else {
                            let client_id = snapshot.client_order_id.or_else(|| {
                                snapshot
                                    .tag
                                    .as_deref()
                                    .and_then(DecodedOrderTag::decode)
                                    .and_then(|decoded| decoded.exact_uuid())
                            });
                            let existing_corr = self
                                .ownership
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .get(&snapshot.order_id)
                                .and_then(|o| o.correlation_id);
                            self.own(
                                &registration.name,
                                &snapshot.order_id,
                                client_id,
                                existing_corr,
                                snapshot.quantity.value(),
                                snapshot.filled_quantity.value(),
                            );
                            report.owned += 1;
                        }
                    }
                }
                Err(error) => report
                    .failed
                    .push((registration.name.clone(), error.to_string())),
            }
        }
        report
    }

    /// Router-wide configuration.
    pub fn config(&self) -> &SorConfig {
        &self.config
    }

    /// Register one broker account. Duplicate names are rejected.
    pub fn register(
        &self,
        name: impl Into<String>,
        executor: Arc<dyn BrokerExecutor>,
        cost: BrokerCostModel,
    ) -> Result<(), BrokerError> {
        let registration = Arc::new(BrokerRegistration {
            name: name.into(),
            executor,
            cost,
            health: HealthTracker::new(self.config.health.clone()),
            ledger: Mutex::new(OtrLedger::default()),
        });
        let mut registered = self.registered.lock().unwrap();
        if registered
            .iter()
            .any(|existing| existing.name == registration.name)
        {
            return Err(BrokerError::InvalidRequest(format!(
                "broker account '{}' is already registered",
                registration.name
            )));
        }
        registered.push(registration);
        Ok(())
    }

    /// Health/OTR snapshot of every registered account.
    pub fn broker_states(&self, now: DateTime<Utc>) -> Vec<BrokerStatus> {
        self.registered
            .lock()
            .unwrap()
            .iter()
            .map(|registration| {
                let ledger = *registration.ledger.lock().unwrap();
                BrokerStatus {
                    name: registration.name.clone(),
                    circuit: registration.health.state(now),
                    otr_ratio: ledger.otr_ratio(),
                    trades: ledger.trades,
                }
            })
            .collect()
    }

    /// Pure routing decision: ranks every eligible account for `req`
    /// (modeled `product`) under the configured policy and returns the
    /// ordered account names. Exposed to carry the plan §5.2 microsecond
    /// SOR decision-latency benchmark without touching broker transports.
    pub fn plan_route(
        &self,
        req: &OrderRequest,
        product: Product,
        now: DateTime<Utc>,
    ) -> Result<Vec<String>, BrokerError> {
        let ranked = self.rank_candidates(req, product, now)?;
        Ok(ranked
            .iter()
            .map(|registration| registration.name.clone())
            .collect())
    }

    /// Eligible accounts filtered by breaker state + OTR gating, ranked by
    /// policy. Empty → [`BrokerError::InvalidRequest`].
    fn rank_candidates(
        &self,
        req: &OrderRequest,
        product: Product,
        now: DateTime<Utc>,
    ) -> Result<Vec<Arc<BrokerRegistration>>, BrokerError> {
        let registered = self.registered.lock().unwrap();
        let notional = req
            .order_type
            .limit_price()
            .map(|price: Price| price.value() * req.quantity.value())
            .unwrap_or(Decimal::ZERO);
        let mut eligible: Vec<Arc<BrokerRegistration>> = registered
            .iter()
            .filter(|registration| {
                registration.health.is_routable(now)
                    && !registration
                        .ledger
                        .lock()
                        .unwrap()
                        .breaches(&self.config.otr)
            })
            .cloned()
            .collect();
        drop(registered);
        if eligible.is_empty() {
            return Err(BrokerError::InvalidRequest(
                "no eligible broker account: all candidates breaker-tripped or over OTR ceiling"
                    .into(),
            ));
        }
        let otr_config = self.config.otr.clone();
        match &self.config.policy {
            RoutePolicy::CostOptimized => {
                eligible.sort_by(|a, b| {
                    let cost_a = a.cost.order_cost(product, notional);
                    let cost_b = b.cost.order_cost(product, notional);
                    cost_a
                        .cmp(&cost_b)
                        .then_with(|| {
                            b.ledger
                                .lock()
                                .unwrap()
                                .headroom(&otr_config)
                                .cmp(&a.ledger.lock().unwrap().headroom(&otr_config))
                        })
                        .then_with(|| a.name.cmp(&b.name))
                });
            }
            RoutePolicy::LowestLatency => {
                // Optimistic discovery: unsampled accounts probe first (one
                // placement yields a sample), then known-RTT accounts rank
                // by their rolling measurement ascending.
                eligible.sort_by(|a, b| {
                    let rtt_a = a.health.avg_rtt();
                    let rtt_b = b.health.avg_rtt();
                    match (rtt_a, rtt_b) {
                        (Some(measured_a), Some(measured_b)) => measured_a
                            .cmp(&measured_b)
                            .then_with(|| a.name.cmp(&b.name)),
                        (None, Some(_)) => std::cmp::Ordering::Less,
                        (Some(_), None) => std::cmp::Ordering::Greater,
                        (None, None) => a.name.cmp(&b.name),
                    }
                });
            }
            RoutePolicy::Pinned(pinned) => {
                eligible.sort_by(|a, b| {
                    let pinned_a = a.name == *pinned;
                    let pinned_b = b.name == *pinned;
                    pinned_b.cmp(&pinned_a).then_with(|| a.name.cmp(&b.name))
                });
            }
        }
        Ok(eligible)
    }

    /// Route a new parent/child order: rank, place, record parent linkage,
    /// and transparently fail over on transport-level faults within the
    /// configured hop budget.
    pub async fn route_order(
        &self,
        req: OrderRequest,
        product: Product,
        now: DateTime<Utc>,
    ) -> Result<RoutedAck, BrokerError> {
        let candidates = self.rank_candidates(&req, product, now)?;
        let attempts = (self.config.max_failover_hops as usize + 1).min(candidates.len());
        let mut last_error: Option<BrokerError> = None;
        for registration in candidates.into_iter().take(attempts) {
            let started = Instant::now();
            match registration.executor.place_order(req.clone()).await {
                Ok(ack) => {
                    registration.health.record_latency(started.elapsed(), now);
                    registration.health.record_success(now);
                    registration.ledger.lock().unwrap().orders += 1;
                    self.own(
                        &registration.name,
                        &ack.order_id,
                        Some(ack.client_order_id.as_uuid()),
                        req.correlation_id.or(ack.correlation_id),
                        req.quantity.value(),
                        Decimal::ZERO,
                    );
                    return Ok(RoutedAck {
                        broker: registration.name.clone(),
                        ack,
                    });
                }
                // Post-send ambiguity: the request may have reached the venue.
                // Reconcile via order book on the same broker, NEVER fail over
                // to a secondary, and NEVER trip the circuit breaker.
                Err(BrokerError::OutcomeUnknown {
                    client_order_id,
                    message,
                }) => {
                    if let Ok(Some(snapshot)) = registration
                        .executor
                        .find_by_client_order_id(client_order_id)
                        .await
                    {
                        registration.health.record_latency(started.elapsed(), now);
                        registration.health.record_success(now);
                        registration.ledger.lock().unwrap().orders += 1;
                        self.own(
                            &registration.name,
                            &snapshot.order_id,
                            Some(client_order_id),
                            req.correlation_id,
                            req.quantity.value(),
                            snapshot.filled_quantity.value(),
                        );
                        let ack = OrderAck {
                            order_id: snapshot.order_id,
                            client_order_id: client_order_id.into(),
                            exchange_order_id: snapshot.exchange_order_id,
                            status: snapshot.status,
                            timestamp: snapshot.timestamp,
                            correlation_id: req.correlation_id,
                            client_id: req.client_id.clone(),
                            trace_context: req.trace_context,
                        };
                        return Ok(RoutedAck {
                            broker: registration.name.clone(),
                            ack,
                        });
                    }
                    return Err(BrokerError::OutcomeUnknown {
                        client_order_id,
                        message,
                    });
                }
                // Transport-level failure: gateway unreachable → trip-
                // eligible health failure and transparent failover hop.
                Err(error @ BrokerError::Transport(_) | error @ BrokerError::Timeout) => {
                    registration.health.record_failure(now);
                    last_error = Some(error);
                }
                // Business-level outcome (broker/exchange rejection): the
                // gateway was reached, so this counts as a SEBI order action
                // and must NOT be re-routed (double-execution risk).
                Err(other) => {
                    registration.ledger.lock().unwrap().orders += 1;
                    registration.health.record_success(now);
                    return Err(other);
                }
            }
        }
        Err(last_error
            .unwrap_or_else(|| BrokerError::InvalidRequest("no broker accounts registered".into())))
    }

    /// Route a modification to the account that owns `order_id`.
    ///
    /// Stateful routing: no cross-account failover exists for an order that
    /// already lives on its owning broker. OTR modifications count toward
    /// the account's numerator (SEBI order actions).
    pub async fn route_modify(
        &self,
        req: &ModifyRequest,
        now: DateTime<Utc>,
    ) -> Result<OrderAck, BrokerError> {
        let order_id = req.order_id.as_ref().ok_or_else(|| {
            BrokerError::InvalidRequest("route_modify requires a venue order_id".into())
        })?;
        let registration = self.owner(&order_id.0)?;
        registration.ledger.lock().unwrap().modifications += 1;
        let started = Instant::now();
        let result = registration.executor.modify_order(req).await;
        self.record_request_outcome(&registration, started.elapsed(), &result, now);
        result
    }

    /// Route a cancellation to the account that owns the order.
    ///
    /// Cancellations count toward the OTR numerator on the owning account.
    pub async fn route_cancel(
        &self,
        req: &CancelRequest,
        now: DateTime<Utc>,
    ) -> Result<(), BrokerError> {
        let order_id = req.order_id.as_ref().ok_or_else(|| {
            BrokerError::InvalidRequest("route_cancel requires a venue order_id".into())
        })?;
        let registration = self.owner(&order_id.0)?;
        registration.ledger.lock().unwrap().cancellations += 1;
        let started = Instant::now();
        let result = registration.executor.cancel_order(req).await;
        self.record_request_outcome(&registration, started.elapsed(), &result, now);
        result
    }

    /// Credit a fill to a named account's OTR denominator.
    pub fn record_fill(&self, broker: &str) -> bool {
        let registered = self.registered.lock().unwrap();
        match registered.iter().find(|r| r.name == broker) {
            Some(registration) => {
                registration.ledger.lock().unwrap().trades += 1;
                true
            }
            None => false,
        }
    }

    /// Credit a fill via the ownership ledger (broker order ID → account).
    pub fn record_fill_for_order(&self, order_id: &str) -> bool {
        self.ownership
            .lock()
            .unwrap()
            .get(order_id)
            .map(|owned| owned.account.clone())
            .is_some_and(|broker| self.record_fill(&broker))
    }

    fn owner(&self, order_id: &str) -> Result<Arc<BrokerRegistration>, BrokerError> {
        let broker = self
            .ownership
            .lock()
            .unwrap()
            .get(order_id)
            .map(|owned| owned.account.clone())
            .ok_or_else(|| {
                BrokerError::OrderNotFound(format!(
                    "order {order_id} is not owned by any routed account"
                ))
            })?;
        self.registered
            .lock()
            .unwrap()
            .iter()
            .find(|r| r.name == broker)
            .cloned()
            .ok_or_else(|| BrokerError::OrderNotFound(format!("account {broker} deregistered")))
    }

    fn record_request_outcome<T>(
        &self,
        registration: &BrokerRegistration,
        elapsed: std::time::Duration,
        result: &Result<T, BrokerError>,
        now: DateTime<Utc>,
    ) {
        match result {
            Ok(_) => {
                registration.health.record_latency(elapsed, now);
                registration.health.record_success(now);
            }
            Err(error) => {
                if matches!(error, BrokerError::Transport(_) | BrokerError::Timeout) {
                    registration.health.record_failure(now);
                } else if !error.is_outcome_unknown() {
                    registration.health.record_success(now);
                }
            }
        }
    }

    /// Execute a multi-leg basket in wave order according to `sequence`:
    /// - `SellFirstCashFreeing`: Wave 1 = `Sell` legs, Wave 2 = `Buy` legs.
    /// - `BuyFirstMarginBenefit`: Wave 1 = `Buy` legs, Wave 2 = `Sell` legs.
    /// - `ParallelBounded`: all legs in Wave 1.
    ///
    /// Fail-closed: if any leg in Wave 1 fails, Wave 2 is aborted immediately
    /// and never dispatched.
    pub async fn execute_basket(
        &self,
        legs: Vec<BasketOrderLeg>,
        sequence: BasketExecutionSequence,
        now: DateTime<Utc>,
    ) -> Result<BasketExecutionReport, BasketExecutionError> {
        let (wave1, wave2): (Vec<BasketOrderLeg>, Vec<BasketOrderLeg>) = match sequence {
            BasketExecutionSequence::SellFirstCashFreeing => legs
                .into_iter()
                .partition(|l| l.request.side == OrderSide::Sell),
            BasketExecutionSequence::BuyFirstMarginBenefit => legs
                .into_iter()
                .partition(|l| l.request.side == OrderSide::Buy),
            BasketExecutionSequence::ParallelBounded => (legs, Vec::new()),
        };

        let mut wave1_acks = Vec::with_capacity(wave1.len());
        for leg in wave1 {
            match self.route_order(leg.request, leg.product, now).await {
                Ok(ack) => wave1_acks.push(ack),
                Err(error) => {
                    return Err(BasketExecutionError {
                        wave: 1,
                        wave1_acks,
                        wave2_acks: Vec::new(),
                        aborted_wave2: !wave2.is_empty(),
                        error,
                    });
                }
            }
        }

        let mut wave2_acks = Vec::with_capacity(wave2.len());
        for leg in wave2 {
            match self.route_order(leg.request, leg.product, now).await {
                Ok(ack) => wave2_acks.push(ack),
                Err(error) => {
                    return Err(BasketExecutionError {
                        wave: 2,
                        wave1_acks,
                        wave2_acks,
                        aborted_wave2: false,
                        error,
                    });
                }
            }
        }

        Ok(BasketExecutionReport {
            wave1_acks,
            wave2_acks,
        })
    }
}

/// One leg submitted to [`ResilientRouter::execute_basket`].
#[derive(Debug, Clone)]
pub struct BasketOrderLeg {
    /// Canonical order request.
    pub request: OrderRequest,
    /// Product classification.
    pub product: Product,
}

/// Successful multi-wave basket execution report.
#[derive(Debug, Clone)]
pub struct BasketExecutionReport {
    /// Acknowledgements from Wave 1.
    pub wave1_acks: Vec<RoutedAck>,
    /// Acknowledgements from Wave 2.
    pub wave2_acks: Vec<RoutedAck>,
}

/// Fail-closed error returned when a basket wave fails.
#[derive(Debug)]
pub struct BasketExecutionError {
    /// Wave that failed (`1` or `2`).
    pub wave: u8,
    /// Wave 1 acks completed before failure.
    pub wave1_acks: Vec<RoutedAck>,
    /// Wave 2 acks completed before failure.
    pub wave2_acks: Vec<RoutedAck>,
    /// `true` if Wave 2 was aborted because Wave 1 failed.
    pub aborted_wave2: bool,
    /// Underlying broker error.
    pub error: BrokerError,
}
