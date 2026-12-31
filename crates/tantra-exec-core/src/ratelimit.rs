//! Token-bucket rate limiter with strict priority queue jumping.
//!
//! Shields every broker adapter from HTTP 429 bans by matching the exact
//! per-broker API limits (Zerodha 3 orders/s & 10 general/s, Upstox 25/s,
//! Angel One 10/s) while guaranteeing queue priority:
//!
//! | Priority | Class |
//! |----------|-------|
//! | [`RequestPriority::Immediate`] | Emergency kill-switch cancellations and manual panic halts |
//! | [`RequestPriority::High`] | Stop-loss trigger adjustments and limit order cancellations |
//! | [`RequestPriority::Normal`] | Passive order placements and modifications |
//! | [`RequestPriority::Low`] | Background order-book, position and margin polling |
//!
//! # Correctness invariants
//! 1. A waiter is granted only by [`TokenBucketRateLimiter::dispatch`], which
//!    runs under the bucket lock, atomically deducting tokens before marking
//!    the waiter granted and **popping it from its queue**.
//! 2. Therefore a queue contains only waiters that have NOT been granted.
//!    A waiter checks its own shared grant flag to learn its fate — no scans.
//! 3. Token accounting is exact [`rust_decimal::Decimal`] math. No floats, so
//!    grant cadence is deterministic across architectures.
//! 4. Monotonic time comes from an injectable [`RateClock`] backed by
//!    [`tokio::time::Instant`], enabling deterministic paused-clock tests.

use async_trait::async_trait;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::{Decimal, RoundingStrategy};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tantra_core::{
    CancelRequest, GttOrder, GttOrderSpec, MarginBreakdown, ModifyRequest, OrderAck, OrderRequest,
    OrderStatus, PositionConvertRequest, Price, Quantity,
};
use tokio::sync::{Mutex, Notify};
use tokio::time::Instant;
use tracing::warn;
use uuid::Uuid;

use crate::bracket::{BracketCapabilities, BracketOrderSpec, BracketTicket, StopUpdate};
use crate::error::BrokerError;
use crate::executor::BrokerExecutor;
use crate::margin::BasketMarginEstimate;
use crate::order_norm::ValidatedOrder;
use crate::types::{
    BrokerHealth, BrokerHolding, BrokerMargins, BrokerPosition, BrokerTrade, OrderSnapshot,
    SessionHealth,
};

/// Bounded default wait duration for [`TokenBucketRateLimiter::acquire`].
pub const DEFAULT_MAX_WAIT: Duration = Duration::from_secs(5);

/// Monotonic clock abstraction for token bucket refill calculations.
pub trait RateClock: Send + Sync {
    /// Current monotonic instant.
    fn now(&self) -> Instant;
}

/// Default production/test clock backed by [`tokio::time::Instant::now`]
/// (honors `tokio::time::pause()` and `tokio::time::advance()`).
#[derive(Debug, Default, Clone, Copy)]
pub struct TokioRateClock;

impl RateClock for TokioRateClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
}

/// Traffic class isolating separate broker rate budgets.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum RateClass {
    /// Order placement, bracket submission, emergency/limit cancellations.
    Order,
    /// Non-mutating reads: order book, positions, margins, status, health probes.
    Read,
    /// Order modifications / trailing-stop adjustments.
    Modify,
}

impl RateClass {
    /// Canonical lowercase label.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Order => "order",
            Self::Read => "read",
            Self::Modify => "modify",
        }
    }
}

/// Composite key isolating rate limits per `(broker, account_id, class)`.
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, JsonSchema,
)]
pub struct RateLimitKey {
    /// Venue identifier (e.g. `"zerodha"`, `"upstox"`, `"angelone"`).
    pub broker: String,
    /// Client/API account identifier (`"default"` when unspecified).
    pub account_id: String,
    /// Traffic class (`Order`, `Read`, `Modify`).
    pub class: RateClass,
}

impl RateLimitKey {
    /// Construct a new [`RateLimitKey`].
    pub fn new(broker: impl Into<String>, account_id: impl Into<String>, class: RateClass) -> Self {
        Self {
            broker: broker.into(),
            account_id: account_id.into(),
            class,
        }
    }
}

/// Backing store port for distributed (Redis/DB) or in-process per-key rate buckets.
#[async_trait]
pub trait RateLimitStore: Send + Sync {
    /// Attempt an immediate non-blocking acquisition for `(key, cost)` without queueing.
    async fn try_acquire(
        &self,
        key: &RateLimitKey,
        config: &RateLimiterConfig,
        cost: Decimal,
    ) -> Result<bool, BrokerError>;

    /// Query currently available tokens for `key`.
    async fn available_tokens(
        &self,
        key: &RateLimitKey,
        config: &RateLimiterConfig,
    ) -> Result<Decimal, BrokerError>;

    /// Adaptively update bucket capacity/rate for `key`.
    async fn set_limits(
        &self,
        key: &RateLimitKey,
        capacity_tokens: Decimal,
        refill_rate_per_sec: Decimal,
    ) -> Result<(), BrokerError>;
}

/// Process-local in-memory implementation of [`RateLimitStore`] keyed by [`RateLimitKey`].
pub struct InMemoryRateLimitStore {
    clock: Arc<dyn RateClock>,
    buckets: Mutex<BTreeMap<RateLimitKey, Arc<TokenBucketRateLimiter>>>,
}

impl Default for InMemoryRateLimitStore {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for InMemoryRateLimitStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InMemoryRateLimitStore").finish()
    }
}

impl InMemoryRateLimitStore {
    /// Create an in-memory store driven by [`TokioRateClock`].
    pub fn new() -> Self {
        Self::with_clock(Arc::new(TokioRateClock))
    }

    /// Create an in-memory store with an explicit [`RateClock`].
    pub fn with_clock(clock: Arc<dyn RateClock>) -> Self {
        Self {
            clock,
            buckets: Mutex::new(BTreeMap::new()),
        }
    }

    async fn bucket_for(
        &self,
        key: &RateLimitKey,
        config: &RateLimiterConfig,
    ) -> Result<Arc<TokenBucketRateLimiter>, BrokerError> {
        let mut map = self.buckets.lock().await;
        if let Some(existing) = map.get(key) {
            return Ok(existing.clone());
        }
        let label = format!("{}:{}:{}", key.broker, key.account_id, key.class.as_str());
        let limiter = Arc::new(
            TokenBucketRateLimiter::with_clock(config.clone(), self.clock.clone())?
                .with_broker(label),
        );
        map.insert(key.clone(), limiter.clone());
        Ok(limiter)
    }
}

#[async_trait]
impl RateLimitStore for InMemoryRateLimitStore {
    async fn try_acquire(
        &self,
        key: &RateLimitKey,
        config: &RateLimiterConfig,
        cost: Decimal,
    ) -> Result<bool, BrokerError> {
        let bucket = self.bucket_for(key, config).await?;
        bucket.try_acquire(RequestPriority::Normal, cost).await
    }

    async fn available_tokens(
        &self,
        key: &RateLimitKey,
        config: &RateLimiterConfig,
    ) -> Result<Decimal, BrokerError> {
        let bucket = self.bucket_for(key, config).await?;
        Ok(bucket.available_tokens().await)
    }

    async fn set_limits(
        &self,
        key: &RateLimitKey,
        capacity_tokens: Decimal,
        refill_rate_per_sec: Decimal,
    ) -> Result<(), BrokerError> {
        let seed = RateLimiterConfig {
            capacity_tokens,
            refill_rate_per_sec,
            initial_tokens: capacity_tokens,
        };
        let bucket = self.bucket_for(key, &seed).await?;
        bucket
            .set_limits(capacity_tokens, refill_rate_per_sec)
            .await
    }
}

/// Request urgency class controlling queue ordering in [`TokenBucketRateLimiter`].
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum RequestPriority {
    /// Emergency kill-switch cancellations and manual panic halts (jumps every queue).
    Immediate,
    /// Stop-loss trigger adjustments and limit order cancellations.
    High,
    /// Passive order placements and modifications.
    Normal,
    /// Background order-book, position and margin polling.
    Low,
}

impl RequestPriority {
    /// Numeric level; lower value = higher urgency.
    pub fn level(self) -> u8 {
        match self {
            Self::Immediate => 0,
            Self::High => 1,
            Self::Normal => 2,
            Self::Low => 3,
        }
    }

    /// Label string for Prometheus metrics.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Immediate => "immediate",
            Self::High => "high",
            Self::Normal => "normal",
            Self::Low => "low",
        }
    }
}

fn priority_level_str(level: u8) -> &'static str {
    match level {
        0 => "immediate",
        1 => "high",
        2 => "normal",
        _ => "low",
    }
}

/// Token bucket configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RateLimiterConfig {
    /// Maximum burst size (concurrently stored tokens).
    pub capacity_tokens: Decimal,
    /// Steady-state refill in tokens per second.
    pub refill_rate_per_sec: Decimal,
    /// Token balance after construction.
    pub initial_tokens: Decimal,
}

impl RateLimiterConfig {
    /// Validate configuration invariants (positive capacity, sane bounds).
    pub fn validated(self) -> Result<Self, BrokerError> {
        if self.capacity_tokens <= Decimal::ZERO {
            return Err(BrokerError::InvalidRequest(
                "rate limiter capacity must be positive".into(),
            ));
        }
        if self.refill_rate_per_sec < Decimal::ZERO {
            return Err(BrokerError::InvalidRequest(
                "rate limiter refill rate must be non-negative".into(),
            ));
        }
        if self.initial_tokens < Decimal::ZERO || self.initial_tokens > self.capacity_tokens {
            return Err(BrokerError::InvalidRequest(
                "rate limiter initial tokens must be within [0, capacity]".into(),
            ));
        }
        Ok(self)
    }
}

impl Default for RateLimiterConfig {
    fn default() -> Self {
        let ten = Decimal::from(10);
        Self {
            capacity_tokens: ten,
            refill_rate_per_sec: ten,
            initial_tokens: ten,
        }
    }
}

/// Preset per-broker limits reflecting documented Indian broker API constraints.
#[derive(Debug, Clone, Copy)]
pub struct BrokerRateCatalog;

impl BrokerRateCatalog {
    /// Zerodha Kite order mutations: 3 requests per second.
    pub fn zerodha_orders() -> RateLimiterConfig {
        let three = Decimal::from(3);
        RateLimiterConfig {
            capacity_tokens: three,
            refill_rate_per_sec: three,
            initial_tokens: three,
        }
    }

    /// Zerodha Kite general (non-order) API: 10 requests per second.
    pub fn zerodha_general() -> RateLimiterConfig {
        let ten = Decimal::from(10);
        RateLimiterConfig {
            capacity_tokens: ten,
            refill_rate_per_sec: ten,
            initial_tokens: ten,
        }
    }

    /// Upstox v2 API: 25 requests per second.
    pub fn upstox() -> RateLimiterConfig {
        let twenty_five = Decimal::from(25);
        RateLimiterConfig {
            capacity_tokens: twenty_five,
            refill_rate_per_sec: twenty_five,
            initial_tokens: twenty_five,
        }
    }

    /// Angel One SmartAPI: 10 requests per second.
    pub fn angelone() -> RateLimiterConfig {
        let ten = Decimal::from(10);
        RateLimiterConfig {
            capacity_tokens: ten,
            refill_rate_per_sec: ten,
            initial_tokens: ten,
        }
    }

    /// Preset for a broker adapter name and traffic class; returns
    /// [`BrokerError::InvalidRequest`] for unknown broker names.
    pub fn for_broker_class(
        name: &str,
        class: RateClass,
    ) -> Result<RateLimiterConfig, BrokerError> {
        match name {
            "zerodha" => Ok(match class {
                RateClass::Order | RateClass::Modify => Self::zerodha_orders(),
                RateClass::Read => Self::zerodha_general(),
            }),
            "upstox" => Ok(Self::upstox()),
            "angelone" => Ok(Self::angelone()),
            "mock" | "paper" | "sim" => Ok(RateLimiterConfig::default()),
            _ => Err(BrokerError::InvalidRequest(format!(
                "unknown broker rate limit preset: `{name}`"
            ))),
        }
    }

    /// Order-class preset for a broker adapter name; returns
    /// [`BrokerError::InvalidRequest`] for unknown broker names.
    pub fn for_broker(name: &str) -> Result<RateLimiterConfig, BrokerError> {
        Self::for_broker_class(name, RateClass::Order)
    }
}

/// A queued acquisition attempt. Shared: the parking task checks `granted`
/// to learn its fate without holding or scanning the bucket lock.
struct WaiterCore {
    cost: Decimal,
    granted: AtomicBool,
    ticket: Arc<Notify>,
}

struct BucketState {
    config: RateLimiterConfig,
    tokens: Decimal,
    last_update: Instant,
    /// level (lower = higher urgency) -> FIFO of non-granted waiters
    waiters: BTreeMap<u8, VecDeque<Arc<WaiterCore>>>,
}

impl BucketState {
    /// Time until the bucket can afford `cost` tokens.
    fn time_to_afford(&self, cost: Decimal) -> Duration {
        if cost <= self.tokens {
            return Duration::ZERO;
        }
        let rate = self.config.refill_rate_per_sec;
        if rate <= Decimal::ZERO {
            return Duration::from_secs(1);
        }
        seconds_to_duration((cost - self.tokens) / rate)
    }
}

fn seconds_to_duration(secs: Decimal) -> Duration {
    let rounded = secs.round_dp_with_strategy(9, RoundingStrategy::MidpointAwayFromZero);
    let whole = rounded.trunc().to_u64().unwrap_or(u64::MAX).min(86_400);
    let nanos = rounded
        .fract()
        .saturating_mul(Decimal::from(1_000_000_000u64))
        .round_dp_with_strategy(0, RoundingStrategy::MidpointAwayFromZero)
        .to_u64()
        .unwrap_or(0)
        .min(999_999_999);
    Duration::new(whole, nanos as u32)
}

/// Adaptive token-bucket rate limiter with strict-priority wait queues.
pub struct TokenBucketRateLimiter {
    broker: String,
    clock: Arc<dyn RateClock>,
    state: Mutex<BucketState>,
}

impl std::fmt::Debug for TokenBucketRateLimiter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokenBucketRateLimiter")
            .field("broker", &self.broker)
            .finish()
    }
}

impl TokenBucketRateLimiter {
    /// Create a validated rate limiter backed by [`TokioRateClock`].
    pub fn new(config: RateLimiterConfig) -> Result<Self, BrokerError> {
        Self::with_clock(config, Arc::new(TokioRateClock))
    }

    /// Create a validated rate limiter with an injected monotonic clock.
    pub fn with_clock(
        config: RateLimiterConfig,
        clock: Arc<dyn RateClock>,
    ) -> Result<Self, BrokerError> {
        let config = config.validated()?;
        let tokens = config.initial_tokens;
        let now = clock.now();
        Ok(Self {
            broker: "generic".into(),
            clock,
            state: Mutex::new(BucketState {
                config,
                tokens,
                last_update: now,
                waiters: BTreeMap::new(),
            }),
        })
    }

    /// Set broker identifier for telemetry metrics.
    pub fn with_broker(mut self, broker: impl Into<String>) -> Self {
        self.broker = broker.into();
        self
    }

    /// Broker identifier for this limiter.
    pub fn broker(&self) -> &str {
        &self.broker
    }

    /// Create a limiter from the documented preset for the broker name.
    pub fn for_broker(name: &str) -> Result<Self, BrokerError> {
        Ok(Self::new(BrokerRateCatalog::for_broker(name)?)?.with_broker(name))
    }

    /// Create a limiter from the documented preset for `(name, class)`.
    pub fn for_broker_class(name: &str, class: RateClass) -> Result<Self, BrokerError> {
        let cfg = BrokerRateCatalog::for_broker_class(name, class)?;
        Ok(Self::new(cfg)?.with_broker(format!("{name}:{}", class.as_str())))
    }

    /// Adaptively reconfigure capacity & refill rate, clamping the balance.
    pub async fn set_limits(
        &self,
        capacity_tokens: Decimal,
        refill_rate_per_sec: Decimal,
    ) -> Result<(), BrokerError> {
        let config = RateLimiterConfig {
            capacity_tokens,
            refill_rate_per_sec,
            initial_tokens: capacity_tokens,
        }
        .validated()?;
        let now = self.clock.now();
        let mut state = self.state.lock().await;
        state.config = config.clone();
        state.last_update = now;
        state.tokens = state.tokens.min(config.capacity_tokens);
        Ok(())
    }

    /// Current token balance (observability/tests).
    pub async fn available_tokens(&self) -> Decimal {
        let now = self.clock.now();
        let mut state = self.state.lock().await;
        Self::refill(&mut state, now);
        state.tokens
    }

    /// Number of waiters queued per priority level (observability/tests).
    pub async fn queued_counts(&self) -> BTreeMap<u8, usize> {
        let state = self.state.lock().await;
        state
            .waiters
            .iter()
            .map(|(level, q)| (*level, q.len()))
            .collect()
    }

    /// Try consuming `cost` tokens right now without queueing.
    pub async fn try_acquire(
        &self,
        priority: RequestPriority,
        cost: Decimal,
    ) -> Result<bool, BrokerError> {
        if cost <= Decimal::ZERO {
            return Err(BrokerError::InvalidRequest(
                "token cost must be positive".into(),
            ));
        }
        let level = priority.level();
        let now = self.clock.now();
        let mut state = self.state.lock().await;
        Self::refill(&mut state, now);

        let strictly_higher_waiting = state.waiters.range(..level).any(|(_, q)| !q.is_empty());
        let same_level_waiting = state
            .waiters
            .get(&level)
            .map(|q| !q.is_empty())
            .unwrap_or(false);

        if state.tokens >= cost && !strictly_higher_waiting && !same_level_waiting {
            state.tokens -= cost;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Consume tokens, queueing behind strictly higher-priority waiters until granted.
    pub async fn acquire_for(
        &self,
        priority: RequestPriority,
        cost: Decimal,
        max_wait: Duration,
    ) -> Result<(), BrokerError> {
        if cost <= Decimal::ZERO {
            return Err(BrokerError::InvalidRequest(
                "token cost must be positive".into(),
            ));
        }
        let deadline = self.clock.now() + max_wait;
        let level = priority.level();
        let ticket = Arc::new(Notify::new());
        let core = Arc::new(WaiterCore {
            cost,
            granted: AtomicBool::new(false),
            ticket,
        });
        let mut registered = false;

        loop {
            let now = self.clock.now();
            let mut state = self.state.lock().await;
            Self::refill(&mut state, now);

            if core.granted.load(Ordering::SeqCst) {
                return Ok(());
            }

            if now >= deadline {
                if registered {
                    Self::deregister(&self.broker, &mut state, level, &core);
                }
                crate::telemetry::record_rate_limit_drop(&self.broker);
                let waited = max_wait;
                return Err(BrokerError::RateLimited(format!(
                    "broker rate limiter exhausted: priority {priority:?} acquire of {cost} token(s) \
                     timed out after waiting {waited:?}"
                )));
            }

            if !registered {
                let strictly_higher_waiting =
                    state.waiters.range(..level).any(|(_, q)| !q.is_empty());
                let same_level_waiting = state
                    .waiters
                    .get(&level)
                    .map(|q| !q.is_empty())
                    .unwrap_or(false);
                if state.tokens >= cost && !strictly_higher_waiting && !same_level_waiting {
                    state.tokens -= cost;
                    return Ok(());
                }
                state
                    .waiters
                    .entry(level)
                    .or_insert_with(VecDeque::new)
                    .push_back(core.clone());
                registered = true;
                let q_len = state.waiters.get(&level).map(|q| q.len()).unwrap_or(0);
                crate::telemetry::set_queue_depth(
                    &self.broker,
                    priority_level_str(level),
                    q_len as i64,
                );
            }

            Self::dispatch(&self.broker, &mut state);
            if core.granted.load(Ordering::SeqCst) {
                return Ok(());
            }

            let park_delay = state
                .time_to_afford(cost)
                .min(deadline.saturating_duration_since(now))
                .clamp(Duration::from_millis(1), Duration::from_secs(1));
            drop(state);

            tokio::select! {
                _ = core.ticket.notified() => {}
                _ = tokio::time::sleep(park_delay) => {}
            }
        }
    }

    /// Consume tokens with a bounded [`DEFAULT_MAX_WAIT`] timeout.
    pub async fn acquire(
        &self,
        priority: RequestPriority,
        cost: Decimal,
    ) -> Result<(), BrokerError> {
        self.acquire_for(priority, cost, DEFAULT_MAX_WAIT).await
    }

    fn refill(state: &mut BucketState, now: Instant) {
        let elapsed = now.saturating_duration_since(state.last_update);
        state.last_update = now;
        if elapsed.is_zero() {
            return;
        }
        let secs = Decimal::from(elapsed.as_secs())
            + Decimal::from(elapsed.subsec_nanos()) / Decimal::from(1_000_000_000u64);
        let accrual = state.config.refill_rate_per_sec * secs;
        state.tokens = (state.tokens + accrual).min(state.config.capacity_tokens);
    }

    fn dispatch(broker: &str, state: &mut BucketState) {
        loop {
            let head = state
                .waiters
                .iter()
                .filter(|(_, q)| !q.is_empty())
                .map(|(level, q)| (*level, q.front().unwrap().clone()))
                .next();

            let Some((level, head_core)) = head else {
                return;
            };
            if state.tokens < head_core.cost {
                return;
            }
            state.tokens -= head_core.cost;
            head_core.granted.store(true, Ordering::SeqCst);
            Self::pop_waiter(state, &head_core);
            let q_len = state.waiters.get(&level).map(|q| q.len()).unwrap_or(0);
            crate::telemetry::set_queue_depth(broker, priority_level_str(level), q_len as i64);
            head_core.ticket.notify_one();
        }
    }

    fn pop_waiter(state: &mut BucketState, core: &Arc<WaiterCore>) {
        for queue in state.waiters.values_mut() {
            if queue
                .iter()
                .position(|w| Arc::ptr_eq(w, core))
                .map(|idx| queue.remove(idx))
                .is_some()
            {
                return;
            }
        }
        warn!("rate limiter: waiter identity not found in queue (invariant violated?)");
    }

    fn deregister(broker: &str, state: &mut BucketState, level: u8, core: &Arc<WaiterCore>) {
        if let Some(queue) = state.waiters.get_mut(&level)
            && let Some(idx) = queue.iter().position(|w| Arc::ptr_eq(w, core))
        {
            queue.remove(idx);
            let q_len = queue.len();
            crate::telemetry::set_queue_depth(broker, priority_level_str(level), q_len as i64);
            return;
        }
        Self::pop_waiter(state, core);
        let q_len = state.waiters.get(&level).map(|q| q.len()).unwrap_or(0);
        crate::telemetry::set_queue_depth(broker, priority_level_str(level), q_len as i64);
    }
}

/// Generic [`BrokerExecutor`] wrapper that meters every call through per-class,
/// per-account token buckets with priority-ordered waiting.
pub struct RateLimitedBroker<E: BrokerExecutor> {
    inner: E,
    account_id: String,
    orders: Arc<TokenBucketRateLimiter>,
    modify: Arc<TokenBucketRateLimiter>,
    read: Arc<TokenBucketRateLimiter>,
    max_wait: Duration,
}

impl<E: BrokerExecutor> RateLimitedBroker<E> {
    /// Wrap a broker executor with the documented per-class presets for its `name()`.
    pub fn preset(inner: E) -> Result<Self, BrokerError> {
        Self::preset_for_account(inner, "default")
    }

    /// Wrap a broker executor with per-class presets scoped to `account_id`.
    pub fn preset_for_account(
        inner: E,
        account_id: impl Into<String>,
    ) -> Result<Self, BrokerError> {
        let account_id = account_id.into();
        let name = inner.name();
        let order_cfg = BrokerRateCatalog::for_broker_class(name, RateClass::Order)?;
        let modify_cfg = BrokerRateCatalog::for_broker_class(name, RateClass::Modify)?;
        let read_cfg = BrokerRateCatalog::for_broker_class(name, RateClass::Read)?;

        let orders = Arc::new(
            TokenBucketRateLimiter::new(order_cfg)?
                .with_broker(format!("{name}:{account_id}:order")),
        );
        // Zerodha counts place/modify/cancel against the single 3/s order bucket.
        let modify = if name == "zerodha" {
            orders.clone()
        } else {
            Arc::new(
                TokenBucketRateLimiter::new(modify_cfg)?
                    .with_broker(format!("{name}:{account_id}:modify")),
            )
        };
        let read = Arc::new(
            TokenBucketRateLimiter::new(read_cfg)?.with_broker(format!("{name}:{account_id}:read")),
        );
        Ok(Self {
            inner,
            account_id,
            orders,
            modify,
            read,
            max_wait: Duration::from_secs(2),
        })
    }

    /// Wrap a broker executor with a single explicit limiter configuration shared
    /// across all traffic classes.
    pub fn with_config(inner: E, config: RateLimiterConfig) -> Result<Self, BrokerError> {
        let limiter = Arc::new(TokenBucketRateLimiter::new(config)?.with_broker(inner.name()));
        Ok(Self {
            inner,
            account_id: "default".into(),
            orders: limiter.clone(),
            modify: limiter.clone(),
            read: limiter,
            max_wait: Duration::from_secs(2),
        })
    }

    /// Account identifier associated with this rate-limited wrapper.
    pub fn account_id(&self) -> &str {
        &self.account_id
    }

    /// Override the maximum time an acquire will spend queueing.
    pub fn max_wait(mut self, max_wait: Duration) -> Self {
        self.max_wait = max_wait;
        self
    }

    /// Shared order-class limiter handle (for metrics/observability).
    pub fn limiter(&self) -> &Arc<TokenBucketRateLimiter> {
        &self.orders
    }

    /// Read-class limiter handle (isolated from order placement).
    pub fn read_limiter(&self) -> &Arc<TokenBucketRateLimiter> {
        &self.read
    }

    /// Modify-class limiter handle.
    pub fn modify_limiter(&self) -> &Arc<TokenBucketRateLimiter> {
        &self.modify
    }

    /// Underlying executor.
    pub fn inner(&self) -> &E {
        &self.inner
    }

    async fn budget_for(
        &self,
        class: RateClass,
        priority: RequestPriority,
    ) -> Result<(), BrokerError> {
        let bucket = match class {
            RateClass::Order => &self.orders,
            RateClass::Modify => &self.modify,
            RateClass::Read => &self.read,
        };
        bucket
            .acquire_for(priority, Decimal::ONE, self.max_wait)
            .await
            .map_err(|e| BrokerError::RateLimited(format!("token budget exhausted: {e}")))
    }

    /// Kill-switch cancellation: jumps every queue at [`RequestPriority::Immediate`].
    pub async fn cancel_order_now(&self, req: &CancelRequest) -> Result<(), BrokerError> {
        self.budget_for(RateClass::Order, RequestPriority::Immediate)
            .await?;
        self.inner.cancel_order(req).await
    }
}

#[async_trait]
impl<E: BrokerExecutor> BrokerExecutor for RateLimitedBroker<E> {
    fn name(&self) -> &str {
        self.inner.name()
    }

    async fn health_check(&self) -> Result<BrokerHealth, BrokerError> {
        self.budget_for(RateClass::Read, RequestPriority::Low)
            .await?;
        self.inner.health_check().await
    }

    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError> {
        self.budget_for(RateClass::Order, RequestPriority::Normal)
            .await?;
        self.inner.place_order(req).await
    }

    async fn place_validated_order(&self, order: ValidatedOrder) -> Result<OrderAck, BrokerError> {
        self.budget_for(RateClass::Order, RequestPriority::Normal)
            .await?;
        self.inner.place_validated_order(order).await
    }

    async fn cancel_order(&self, req: &CancelRequest) -> Result<(), BrokerError> {
        self.budget_for(RateClass::Order, RequestPriority::High)
            .await?;
        self.inner.cancel_order(req).await
    }

    async fn modify_order(&self, req: &ModifyRequest) -> Result<OrderAck, BrokerError> {
        self.budget_for(RateClass::Modify, RequestPriority::Normal)
            .await?;
        self.inner.modify_order(req).await
    }

    async fn submit_bracket(&self, spec: BracketOrderSpec) -> Result<BracketTicket, BrokerError> {
        self.budget_for(RateClass::Order, RequestPriority::Normal)
            .await?;
        self.inner.submit_bracket(spec).await
    }

    async fn modify_stop(
        &self,
        bracket_id: &str,
        new_stop: Price,
        new_qty: Option<Quantity>,
    ) -> Result<StopUpdate, BrokerError> {
        self.budget_for(RateClass::Modify, RequestPriority::Normal)
            .await?;
        self.inner.modify_stop(bracket_id, new_stop, new_qty).await
    }

    fn bracket_capabilities(&self) -> BracketCapabilities {
        self.inner.bracket_capabilities()
    }

    async fn fetch_order_book(&self) -> Result<Vec<OrderSnapshot>, BrokerError> {
        self.budget_for(RateClass::Read, RequestPriority::Low)
            .await?;
        self.inner.fetch_order_book().await
    }

    async fn fetch_trades(&self, order_id: &str) -> Result<Vec<BrokerTrade>, BrokerError> {
        self.budget_for(RateClass::Read, RequestPriority::Low)
            .await?;
        self.inner.fetch_trades(order_id).await
    }

    async fn find_by_client_order_id(
        &self,
        client_order_id: Uuid,
    ) -> Result<Option<OrderSnapshot>, BrokerError> {
        self.budget_for(RateClass::Read, RequestPriority::Low)
            .await?;
        self.inner.find_by_client_order_id(client_order_id).await
    }

    async fn fetch_positions(&self) -> Result<Vec<BrokerPosition>, BrokerError> {
        self.budget_for(RateClass::Read, RequestPriority::Low)
            .await?;
        self.inner.fetch_positions().await
    }

    async fn fetch_margins(&self) -> Result<BrokerMargins, BrokerError> {
        self.budget_for(RateClass::Read, RequestPriority::Low)
            .await?;
        self.inner.fetch_margins().await
    }

    async fn estimate_basket_margin(
        &self,
        orders: &[OrderRequest],
    ) -> Result<BasketMarginEstimate, BrokerError> {
        self.budget_for(RateClass::Read, RequestPriority::Low)
            .await?;
        self.inner.estimate_basket_margin(orders).await
    }

    async fn cancel_all_orders(&self) -> Result<Vec<String>, BrokerError> {
        self.budget_for(RateClass::Order, RequestPriority::High)
            .await?;
        self.inner.cancel_all_orders().await
    }

    async fn fetch_holdings(&self) -> Result<Vec<BrokerHolding>, BrokerError> {
        self.budget_for(RateClass::Read, RequestPriority::Low)
            .await?;
        self.inner.fetch_holdings().await
    }

    async fn fetch_day_trades(&self) -> Result<Vec<BrokerTrade>, BrokerError> {
        self.budget_for(RateClass::Read, RequestPriority::Low)
            .await?;
        self.inner.fetch_day_trades().await
    }

    async fn convert_position(&self, req: &PositionConvertRequest) -> Result<(), BrokerError> {
        self.budget_for(RateClass::Order, RequestPriority::Normal)
            .await?;
        self.inner.convert_position(req).await
    }

    async fn estimate_order_margin(
        &self,
        req: &OrderRequest,
    ) -> Result<MarginBreakdown, BrokerError> {
        self.budget_for(RateClass::Read, RequestPriority::Low)
            .await?;
        self.inner.estimate_order_margin(req).await
    }

    async fn place_gtt(&self, spec: &GttOrderSpec) -> Result<GttOrder, BrokerError> {
        self.budget_for(RateClass::Order, RequestPriority::Normal)
            .await?;
        self.inner.place_gtt(spec).await
    }

    async fn modify_gtt(&self, id: &str, spec: &GttOrderSpec) -> Result<GttOrder, BrokerError> {
        self.budget_for(RateClass::Modify, RequestPriority::Normal)
            .await?;
        self.inner.modify_gtt(id, spec).await
    }

    async fn cancel_gtt(&self, id: &str) -> Result<(), BrokerError> {
        self.budget_for(RateClass::Order, RequestPriority::High)
            .await?;
        self.inner.cancel_gtt(id).await
    }

    async fn fetch_gtts(&self) -> Result<Vec<GttOrder>, BrokerError> {
        self.budget_for(RateClass::Read, RequestPriority::Low)
            .await?;
        self.inner.fetch_gtts().await
    }

    async fn set_broker_kill_switch(&self, engaged: bool) -> Result<(), BrokerError> {
        self.budget_for(RateClass::Order, RequestPriority::Immediate)
            .await?;
        self.inner.set_broker_kill_switch(engaged).await
    }

    async fn session_health(&self) -> SessionHealth {
        self.inner.session_health().await
    }

    async fn get_order_status(&self, order_id: &str) -> Result<OrderStatus, BrokerError> {
        self.budget_for(RateClass::Read, RequestPriority::Low)
            .await?;
        self.inner.get_order_status(order_id).await
    }
}
