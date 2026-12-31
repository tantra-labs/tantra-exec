//! Time-Weighted Average Price execution (plan §3.4, gap 0006).
//!
//! [`TwapPlan::build`] distributes a parent across `N` legs evenly spaced
//! over the horizon, lifting `N` when the [`FreezeLimitSource`] limit demands
//! more legs so the freeze invariant (`child ≤ Q.freeze`) holds in every leg.
//! Sub-second Gaussian jitter masks the algorithm's footprint on the tape;
//! the jitter stream is deterministic from an explicit seed, keeping the
//! whole schedule reproducible from the audit journal.
//!
//! [`run_twap_with`] (and [`run_twap`]) executes the plan using an injected
//! [`SlicerClock`] and durable [`ParentOrderStore`] so crashes between legs
//! reconcile via `find_by_client_order_id`, never resubmit already-sent legs,
//! and never exceed the parent's total quantity.

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use tantra_core::{
    Clock, FillReport, OrderRequest, OrderSide, OrderStatus, OrderType, Price, Quantity,
};
use tantra_exec_core::{
    BrokerError, BrokerExecutionEvent, BrokerExecutor, ExecutionStream, quantity_to_u32_exact,
};

use super::freeze::FreezeLimitSource;
use super::jitter::JitterSource;
use super::slice::deterministic_leg_client_id;

/// Execution clock combining canonical domain time (`tantra_core::Clock`)
/// with async sleep pacing for TWAP scheduling & chase quiet windows.
#[async_trait]
pub trait SlicerClock: Clock + Send + Sync {
    /// Wait for `duration` according to this clock.
    async fn sleep(&self, duration: Duration);
}

/// Default production wall-clock implementation backed by `Utc::now()` and
/// `tokio::time::sleep`.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemSlicerClock;

impl Clock for SystemSlicerClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

#[async_trait]
impl SlicerClock for SystemSlicerClock {
    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }
}

/// Durable lifecycle state for a single TWAP leg.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParentLegStatus {
    /// Not yet dispatched (or local checkpoint written immediately prior to send).
    Pending,
    /// Dispatched / confirmed live on broker under `active_client_order_id`.
    Submitted,
    /// Target leg quantity filled (or parent cap reached).
    Filled,
    /// Cancelled and chase budget exhausted (remainder parked).
    Cancelled,
    /// Rejected by broker.
    Rejected,
}

/// Persisted state for one child leg of a parent TWAP execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParentLegState {
    /// Zero-based leg index matching [`TwapLeg::index`].
    pub index: u32,
    /// Planned target quantity for this leg.
    pub target_quantity: Decimal,
    /// Cumulative filled quantity credited to this leg across all chase steps.
    pub filled_quantity: Decimal,
    /// Current chase step (0 = initial submission).
    pub chase_step: u32,
    /// Filled quantity recorded on `active_client_order_id` alone (for idempotent snapshot deltas).
    pub step_filled_quantity: Decimal,
    /// Deterministic child client UUID for the in-flight attempt (`{parent}#{leg}#{step}`).
    pub active_client_order_id: Option<Uuid>,
    /// Broker-assigned order ID for `active_client_order_id`, if acknowledged.
    pub broker_order_id: Option<String>,
    /// Current leg lifecycle state.
    pub status: ParentLegStatus,
    /// All broker order IDs submitted for this leg, in order.
    pub submitted_order_ids: Vec<String>,
}

/// Persisted state for a parent TWAP order enabling crash-safe resumption.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParentOrderState {
    /// Parent client order ID.
    pub parent_client_order_id: Uuid,
    /// Total authorized parent quantity (hard upper bound across all legs).
    pub total_quantity: Decimal,
    /// Aggregate filled quantity credited across all legs.
    pub filled_quantity: Decimal,
    /// Total chase re-prices executed.
    pub chase_steps: u32,
    /// Per-leg state in schedule order.
    pub legs: Vec<ParentLegState>,
}

impl ParentOrderState {
    /// Initialize fresh durable state from a parent request and TWAP plan.
    pub fn from_plan(parent: &OrderRequest, plan: &TwapPlan) -> Self {
        let legs = plan
            .legs
            .iter()
            .map(|leg| ParentLegState {
                index: leg.index,
                target_quantity: leg.quantity.value(),
                filled_quantity: Decimal::ZERO,
                chase_step: 0,
                step_filled_quantity: Decimal::ZERO,
                active_client_order_id: None,
                broker_order_id: None,
                status: ParentLegStatus::Pending,
                submitted_order_ids: Vec::new(),
            })
            .collect();
        Self {
            parent_client_order_id: plan.parent_client_order_id,
            total_quantity: parent.quantity.value(),
            filled_quantity: Decimal::ZERO,
            chase_steps: 0,
            legs,
        }
    }

    fn all_placed_legs(&self) -> Vec<String> {
        self.legs
            .iter()
            .flat_map(|leg| leg.submitted_order_ids.iter().cloned())
            .collect()
    }
}

/// Persistence port for [`ParentOrderState`] (gap 0006).
pub trait ParentOrderStore: Send + Sync {
    /// Load saved state for `parent_id`, if any.
    fn load(&self, parent_id: Uuid) -> Result<Option<ParentOrderState>, BrokerError>;
    /// Persist `state` durably before proceeding with the next network action.
    fn save(&self, state: &ParentOrderState) -> Result<(), BrokerError>;
    /// Remove state for `parent_id` (missing entry is `Ok`).
    fn delete(&self, parent_id: Uuid) -> Result<(), BrokerError>;
}

/// Thread-safe in-memory [`ParentOrderStore`] for tests and ephemeral runs.
#[derive(Debug, Default)]
pub struct InMemoryParentOrderStore {
    inner: Mutex<HashMap<Uuid, ParentOrderState>>,
}

impl InMemoryParentOrderStore {
    /// Empty store.
    pub fn new() -> Self {
        Self::default()
    }
}

impl ParentOrderStore for InMemoryParentOrderStore {
    fn load(&self, parent_id: Uuid) -> Result<Option<ParentOrderState>, BrokerError> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| BrokerError::InvalidRequest("parent order store lock poisoned".into()))?;
        Ok(guard.get(&parent_id).cloned())
    }

    fn save(&self, state: &ParentOrderState) -> Result<(), BrokerError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| BrokerError::InvalidRequest("parent order store lock poisoned".into()))?;
        guard.insert(state.parent_client_order_id, state.clone());
        Ok(())
    }

    fn delete(&self, parent_id: Uuid) -> Result<(), BrokerError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| BrokerError::InvalidRequest("parent order store lock poisoned".into()))?;
        guard.remove(&parent_id);
        Ok(())
    }
}

/// Atomic file-backed [`ParentOrderStore`] writing `<parent_id>.json` per parent.
#[derive(Debug, Clone)]
pub struct FileParentOrderStore {
    dir: PathBuf,
}

impl FileParentOrderStore {
    /// Create/open a directory-backed parent state store.
    pub fn open(dir: impl Into<PathBuf>) -> Result<Self, BrokerError> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)
            .map_err(|e| BrokerError::Transport(format!("create parent store dir: {e}")))?;
        Ok(Self { dir })
    }

    fn state_path(&self, parent_id: Uuid) -> PathBuf {
        self.dir.join(format!("{parent_id}.json"))
    }
}

impl ParentOrderStore for FileParentOrderStore {
    fn load(&self, parent_id: Uuid) -> Result<Option<ParentOrderState>, BrokerError> {
        let path = self.state_path(parent_id);
        match File::open(&path) {
            Ok(file) => serde_json::from_reader(file)
                .map(Some)
                .map_err(|e| BrokerError::Transport(format!("decode parent order state: {e}"))),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(BrokerError::Transport(format!(
                "open parent order state: {err}"
            ))),
        }
    }

    fn save(&self, state: &ParentOrderState) -> Result<(), BrokerError> {
        let path = self.state_path(state.parent_client_order_id);
        let tmp = self
            .dir
            .join(format!("{}.tmp", state.parent_client_order_id));
        let bytes = serde_json::to_vec_pretty(state)
            .map_err(|e| BrokerError::Transport(format!("encode parent order state: {e}")))?;
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)
            .map_err(|e| BrokerError::Transport(format!("create temp parent state: {e}")))?;
        file.write_all(&bytes)
            .and_then(|()| file.sync_all())
            .map_err(|e| BrokerError::Transport(format!("write parent order state: {e}")))?;
        std::fs::rename(&tmp, &path)
            .map_err(|e| BrokerError::Transport(format!("rename parent order state: {e}")))?;
        Ok(())
    }

    fn delete(&self, parent_id: Uuid) -> Result<(), BrokerError> {
        let path = self.state_path(parent_id);
        match std::fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(BrokerError::Transport(format!(
                "remove parent order state: {err}"
            ))),
        }
    }
}

/// Limit-chase behaviour knobs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TwapChase {
    /// Maximum re-price attempts per leg (0 disables chasing entirely).
    pub max_steps: u32,
    /// Exact tick size for stepping the limit price (e.g. `0.05`).
    pub tick: Decimal,
    /// Quiet-window after which an unfilled child is cancelled and chased.
    pub chase_after: Duration,
}

impl TwapChase {
    /// Chase config with a Decimal tick parsed exactly from string form.
    pub fn with_tick(
        max_steps: u32,
        tick: &str,
        chase_after: Duration,
    ) -> Result<Self, BrokerError> {
        let tick: Decimal = tick
            .parse()
            .map_err(|e| BrokerError::InvalidRequest(format!("chase tick: {e}")))?;
        if tick <= Decimal::ZERO {
            return Err(BrokerError::InvalidRequest(
                "chase tick must be positive".into(),
            ));
        }
        Ok(Self {
            max_steps,
            tick,
            chase_after,
        })
    }
}

/// TWAP configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TwapConfig {
    /// Desired leg count (lifted automatically when the freeze limit
    /// requires more legs than requested).
    pub slices: u32,
    /// Submission horizon across which legs are evenly spaced.
    pub horizon: Duration,
    /// Gaussian jitter standard deviation in milliseconds (0 = exact grid).
    pub jitter: Duration,
    /// Optional limit-chase policy (limit parents only).
    pub chase: Option<TwapChase>,
}

/// One scheduled leg.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TwapLeg {
    /// Zero-based leg index.
    pub index: u32,
    /// Scheduled submission timestamp (nominal grid + Gaussian jitter).
    pub submitted_at: DateTime<Utc>,
    /// Leg quantity (never above the freeze limit).
    pub quantity: Quantity,
}

/// A deterministic TWAP schedule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TwapPlan {
    /// Parent the plan was built from.
    pub parent_client_order_id: Uuid,
    /// Scheduled legs.
    pub legs: Vec<TwapLeg>,
}

impl TwapPlan {
    /// Build the schedule for a parent order against any [`FreezeLimitSource`].
    ///
    /// # Arguments
    /// - `cfg` — leg count, horizon, jitter, chase policy.
    /// - `source` — authoritative freeze source (in production,
    ///   [`tantra_risk::SharedRiskEngine`]); its limit lifts the leg count
    ///   when `⌈Q / Q.freeze⌉` exceeds `cfg.slices` so every child respects
    ///   the freeze invariant.
    /// - `start` — schedule origin (explicit clock, domain purity).
    /// - `seed` — jitter PRNG seed (auditable derivation from the parent, e.g.
    ///   `parent.client_order_id.as_u128() as u64`).
    ///
    /// # Determinism
    /// Same inputs (including the same seed) produce a byte-identical
    /// schedule; the jitter stream is replayed exactly.
    pub fn build(
        parent: &OrderRequest,
        cfg: &TwapConfig,
        source: &dyn FreezeLimitSource,
        start: DateTime<Utc>,
        seed: u64,
    ) -> Result<TwapPlan, BrokerError> {
        let quantity = quantity_to_u32_exact(parent.quantity.value())? as u64;
        if cfg.slices == 0 {
            return Err(BrokerError::InvalidRequest(
                "TWAP requires at least one slice".into(),
            ));
        }
        let min_legs = match source.freeze_limit(&parent.instrument) {
            Some(limit) => quantity.div_ceil(limit.freeze_quantity.max(1)),
            None => 1,
        };
        let leg_count = (cfg.slices as u64).max(min_legs);
        if leg_count > u32::MAX as u64 {
            return Err(BrokerError::InvalidRequest(
                "TWAP slice count exceeds leg capacity".into(),
            ));
        }

        // Even distribution with the remainder spread over the first legs:
        // every leg ≤ freeze by construction when n ≥ ⌈Q/freeze⌉.
        let base = quantity / leg_count;
        let remainder = quantity % leg_count;

        let mut jitter = JitterSource::from_seed(seed);
        let jitter_sd_ms = cfg.jitter.as_millis() as i64;
        let horizon_ms = cfg.horizon.as_millis() as i128;

        let mut legs = Vec::with_capacity(leg_count as usize);
        for index in 0..leg_count {
            let mut leg_quantity = base;
            if index < remainder {
                leg_quantity += 1;
            }
            let slot_ms = horizon_ms * index as i128 / leg_count as i128;
            let jitter_ms = jitter.gaussian_millis(jitter_sd_ms) as i128;
            let submitted_at = start
                + chrono::Duration::milliseconds(
                    (slot_ms + jitter_ms).clamp(i64::MIN as i128, i64::MAX as i128) as i64,
                );
            legs.push(TwapLeg {
                index: index as u32,
                submitted_at,
                quantity: Quantity::from_u64(leg_quantity),
            });
        }
        Ok(TwapPlan {
            parent_client_order_id: parent.client_order_id.as_uuid(),
            legs,
        })
    }

    /// Deterministic client order ID for `(leg_index, step)`.
    #[must_use]
    pub fn leg_client_order_id(&self, leg_index: u32, step: u32) -> Uuid {
        deterministic_leg_client_id(self.parent_client_order_id, "twap", leg_index, step)
    }

    /// Materialize one submission-ready child for `leg` at initial `step = 0`.
    pub fn child_request(&self, parent: &OrderRequest, leg: &TwapLeg) -> OrderRequest {
        self.child_request_for_step(parent, leg, 0)
    }

    /// Materialize one submission-ready child for `(leg, step)` with deterministic
    /// client order ID and parent correlation.
    pub fn child_request_for_step(
        &self,
        parent: &OrderRequest,
        leg: &TwapLeg,
        step: u32,
    ) -> OrderRequest {
        OrderRequest {
            client_order_id: self.leg_client_order_id(leg.index, step).into(),
            instrument: parent.instrument.clone(),
            side: parent.side,
            order_type: parent.order_type,
            quantity: leg.quantity,
            tif: parent.tif,
            product: parent.product,
            algo_id: parent.algo_id.clone(),
            tag: parent.tag.clone(),
            client_id: parent.client_id.clone(),
            correlation_id: Some(self.parent_client_order_id),
            trace_context: parent.trace_context,
            variety: tantra_core::OrderVariety::Regular,
            disclosed_quantity: None,
        }
    }
}

/// Aggregate output of a TWAP run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TwapOutcome {
    /// Broker order IDs of submitted legs, in submission order.
    pub placed_legs: Vec<String>,
    /// Total filled quantity observed on the stream / reconciled snapshots.
    pub filled: Quantity,
    /// Number of chase re-prices executed.
    pub chase_steps: u32,
}

/// Execute a [`TwapPlan`] with default [`SystemSlicerClock`] and an
/// ephemeral in-memory [`ParentOrderStore`].
pub async fn run_twap(
    executor: &dyn BrokerExecutor,
    stream: &mut dyn ExecutionStream,
    parent: &OrderRequest,
    plan: &TwapPlan,
    chase: Option<&TwapChase>,
) -> Result<TwapOutcome, BrokerError> {
    let clock = SystemSlicerClock;
    let store = InMemoryParentOrderStore::new();
    run_twap_with(executor, stream, parent, plan, chase, &clock, &store).await
}

/// Execute (or crash-resume) a [`TwapPlan`] against an explicit
/// [`SlicerClock`] and durable [`ParentOrderStore`].
///
/// # Recovery & Quantity Invariant
/// - Loads persisted [`ParentOrderState`] when present; reconciles any
///   in-flight leg (`active_client_order_id`) via
///   [`BrokerExecutor::find_by_client_order_id`] before ever calling
///   [`BrokerExecutor::place_order`].
/// - Never resubmits already-submitted/filled legs.
/// - Caps every leg submission and every credited fill delta so aggregate
///   filled quantity can never exceed `parent.quantity`.
pub async fn run_twap_with(
    executor: &dyn BrokerExecutor,
    stream: &mut dyn ExecutionStream,
    parent: &OrderRequest,
    plan: &TwapPlan,
    chase: Option<&TwapChase>,
    clock: &dyn SlicerClock,
    store: &dyn ParentOrderStore,
) -> Result<TwapOutcome, BrokerError> {
    let mut state = match store.load(plan.parent_client_order_id)? {
        Some(existing) => {
            if existing.legs.len() != plan.legs.len() {
                return Err(BrokerError::InvalidRequest(format!(
                    "persisted TWAP state has {} legs, plan has {}",
                    existing.legs.len(),
                    plan.legs.len()
                )));
            }
            existing
        }
        None => {
            let fresh = ParentOrderState::from_plan(parent, plan);
            store.save(&fresh)?;
            fresh
        }
    };

    for (leg_idx, leg) in plan.legs.iter().enumerate() {
        let leg_status = state.legs[leg_idx].status;
        if matches!(
            leg_status,
            ParentLegStatus::Filled | ParentLegStatus::Cancelled | ParentLegStatus::Rejected
        ) {
            continue;
        }

        // Sleep until the leg's schedule slot only when not yet dispatched.
        if leg_status == ParentLegStatus::Pending
            && state.legs[leg_idx].active_client_order_id.is_none()
        {
            let now = clock.now();
            let delta = leg.submitted_at - now;
            let delta = if delta > chrono::Duration::zero() {
                delta.to_std().map_err(|e| {
                    BrokerError::Transport(format!("schedule sleep conversion: {e}"))
                })?
            } else {
                Duration::ZERO
            };
            if !delta.is_zero() {
                clock.sleep(delta).await;
            }
        }

        await_leg_with_state(
            executor, stream, parent, plan, leg, leg_idx, chase, clock, store, &mut state,
        )
        .await?;
    }

    Ok(TwapOutcome {
        placed_legs: state.all_placed_legs(),
        filled: Quantity::try_new(state.filled_quantity.min(state.total_quantity))
            .unwrap_or(Quantity::ZERO),
        chase_steps: state.chase_steps,
    })
}

fn credit_fill_delta(state: &mut ParentOrderState, leg_idx: usize, raw_delta: Decimal) -> Decimal {
    if raw_delta <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    let parent_headroom = (state.total_quantity - state.filled_quantity).max(Decimal::ZERO);
    let leg_headroom = (state.legs[leg_idx].target_quantity - state.legs[leg_idx].filled_quantity)
        .max(Decimal::ZERO);
    let credit = raw_delta.min(parent_headroom).min(leg_headroom);
    if credit > Decimal::ZERO {
        state.legs[leg_idx].step_filled_quantity += credit;
        state.legs[leg_idx].filled_quantity += credit;
        state.filled_quantity += credit;
    }
    credit
}

enum ReconcileAction {
    WaitForOrder(String),
    NextStep,
    LegDone,
}

fn apply_cancelled_transition(
    leg_idx: usize,
    chase: Option<&TwapChase>,
    store: &dyn ParentOrderStore,
    state: &mut ParentOrderState,
) -> Result<ReconcileAction, BrokerError> {
    let step = state.legs[leg_idx].chase_step;
    match chase {
        Some(clause) if step < clause.max_steps => {
            state.legs[leg_idx].chase_step += 1;
            state.chase_steps += 1;
            state.legs[leg_idx].active_client_order_id = None;
            state.legs[leg_idx].broker_order_id = None;
            state.legs[leg_idx].step_filled_quantity = Decimal::ZERO;
            state.legs[leg_idx].status = ParentLegStatus::Pending;
            store.save(state)?;
            Ok(ReconcileAction::NextStep)
        }
        _ => {
            state.legs[leg_idx].status = ParentLegStatus::Cancelled;
            store.save(state)?;
            Ok(ReconcileAction::LegDone)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn reconcile_existing_attempt(
    executor: &dyn BrokerExecutor,
    leg: &TwapLeg,
    leg_idx: usize,
    client_id: Uuid,
    chase: Option<&TwapChase>,
    store: &dyn ParentOrderStore,
    state: &mut ParentOrderState,
) -> Result<Option<ReconcileAction>, BrokerError> {
    if let Some(snap) = executor.find_by_client_order_id(client_id).await? {
        let delta = (snap.filled_quantity.value() - state.legs[leg_idx].step_filled_quantity)
            .max(Decimal::ZERO);
        let _ = credit_fill_delta(state, leg_idx, delta);
        if !state.legs[leg_idx]
            .submitted_order_ids
            .iter()
            .any(|id| id == &snap.order_id)
        {
            state.legs[leg_idx]
                .submitted_order_ids
                .push(snap.order_id.clone());
        }
        state.legs[leg_idx].broker_order_id = Some(snap.order_id.clone());
        state.legs[leg_idx].status = ParentLegStatus::Submitted;
        store.save(state)?;

        let leg_done_by_qty = state.legs[leg_idx].filled_quantity
            >= state.legs[leg_idx].target_quantity
            || state.filled_quantity >= state.total_quantity;
        if leg_done_by_qty || snap.status == OrderStatus::Filled {
            state.legs[leg_idx].status = ParentLegStatus::Filled;
            store.save(state)?;
            return Ok(Some(ReconcileAction::LegDone));
        }

        return match snap.status {
            OrderStatus::Rejected => {
                state.legs[leg_idx].status = ParentLegStatus::Rejected;
                store.save(state)?;
                Err(BrokerError::Rejected(format!(
                    "leg {} rejected before resume",
                    leg.index
                )))
            }
            OrderStatus::Cancelled | OrderStatus::Expired => Ok(Some(apply_cancelled_transition(
                leg_idx, chase, store, state,
            )?)),
            OrderStatus::PendingNew | OrderStatus::New | OrderStatus::PartiallyFilled => {
                Ok(Some(ReconcileAction::WaitForOrder(snap.order_id)))
            }
            OrderStatus::Filled => unreachable!("handled above"),
        };
    }

    if state.legs[leg_idx].status == ParentLegStatus::Submitted
        && let Some(oid) = state.legs[leg_idx].broker_order_id.clone()
    {
        return match executor.get_order_status(&oid).await? {
            OrderStatus::Filled => {
                let remaining = (state.legs[leg_idx].target_quantity
                    - state.legs[leg_idx].filled_quantity)
                    .max(Decimal::ZERO);
                let _ = credit_fill_delta(state, leg_idx, remaining);
                state.legs[leg_idx].status = ParentLegStatus::Filled;
                store.save(state)?;
                Ok(Some(ReconcileAction::LegDone))
            }
            OrderStatus::Rejected => {
                state.legs[leg_idx].status = ParentLegStatus::Rejected;
                store.save(state)?;
                Err(BrokerError::Rejected(format!(
                    "leg {} rejected before resume",
                    leg.index
                )))
            }
            OrderStatus::Cancelled | OrderStatus::Expired => Ok(Some(apply_cancelled_transition(
                leg_idx, chase, store, state,
            )?)),
            OrderStatus::PendingNew | OrderStatus::New | OrderStatus::PartiallyFilled => {
                Ok(Some(ReconcileAction::WaitForOrder(oid)))
            }
        };
    }

    Ok(None)
}

#[allow(clippy::too_many_arguments)]
async fn await_leg_with_state(
    executor: &dyn BrokerExecutor,
    stream: &mut dyn ExecutionStream,
    parent: &OrderRequest,
    plan: &TwapPlan,
    leg: &TwapLeg,
    leg_idx: usize,
    chase: Option<&TwapChase>,
    clock: &dyn SlicerClock,
    store: &dyn ParentOrderStore,
    state: &mut ParentOrderState,
) -> Result<(), BrokerError> {
    loop {
        let parent_headroom = (state.total_quantity - state.filled_quantity).max(Decimal::ZERO);
        let leg_headroom = (state.legs[leg_idx].target_quantity
            - state.legs[leg_idx].filled_quantity)
            .max(Decimal::ZERO);
        let remaining = leg_headroom.min(parent_headroom);
        if remaining <= Decimal::ZERO {
            state.legs[leg_idx].status = ParentLegStatus::Filled;
            store.save(state)?;
            return Ok(());
        }

        let step = state.legs[leg_idx].chase_step;
        let child_client_id = plan.leg_client_order_id(leg.index, step);

        let order_id = if state.legs[leg_idx].active_client_order_id == Some(child_client_id) {
            match reconcile_existing_attempt(
                executor,
                leg,
                leg_idx,
                child_client_id,
                chase,
                store,
                state,
            )
            .await?
            {
                Some(ReconcileAction::LegDone) => return Ok(()),
                Some(ReconcileAction::NextStep) => continue,
                Some(ReconcileAction::WaitForOrder(oid)) => oid,
                None => {
                    submit_step(
                        executor, parent, plan, leg, leg_idx, step, remaining, chase, store, state,
                    )
                    .await?
                }
            }
        } else {
            submit_step(
                executor, parent, plan, leg, leg_idx, step, remaining, chase, store, state,
            )
            .await?
        };

        // Might have completed during OutcomeUnknown reconciliation in submit_step.
        if matches!(
            state.legs[leg_idx].status,
            ParentLegStatus::Filled | ParentLegStatus::Cancelled
        ) || state.legs[leg_idx].filled_quantity >= state.legs[leg_idx].target_quantity
            || state.filled_quantity >= state.total_quantity
        {
            if state.legs[leg_idx].status != ParentLegStatus::Cancelled {
                state.legs[leg_idx].status = ParentLegStatus::Filled;
                store.save(state)?;
            }
            return Ok(());
        }
        // If OutcomeUnknown recovery saw an earlier Cancelled transition to Pending step + 1:
        if state.legs[leg_idx].status == ParentLegStatus::Pending
            && state.legs[leg_idx].active_client_order_id.is_none()
        {
            continue;
        }

        // Each active child begins its own quiet/cancel cycle.
        let mut cancel_requested = false;
        loop {
            let wait = chase.map(|c| c.chase_after);
            let event = match wait {
                Some(window) => {
                    tokio::select! {
                        biased;
                        ev = stream.next_event() => ev?,
                        () = clock.sleep(window) => {
                            if !cancel_requested {
                                executor
                                    .cancel_order(&tantra_exec_core::cancel_by_order_id(
                                        parent.instrument.clone(),
                                        order_id.clone(),
                                    ))
                                    .await
                                    .map_err(|e| BrokerError::Rejected(format!("chase cancel: {e}")))?;
                                cancel_requested = true;
                                continue;
                            }
                            return Err(BrokerError::Transport(
                                "twap chase: cancel ack not observed before the quiet window"
                                    .into(),
                            ));
                        }
                    }
                }
                None => stream.next_event().await?,
            };
            if event.order_id() != Some(order_id.as_str()) {
                continue;
            }
            match event {
                BrokerExecutionEvent::OrderAck(_) | BrokerExecutionEvent::Unmatched(_) => {}
                BrokerExecutionEvent::Fill(FillReport { quantity, .. }) => {
                    let _ = credit_fill_delta(state, leg_idx, quantity.value());
                    let done = state.legs[leg_idx].filled_quantity
                        >= state.legs[leg_idx].target_quantity
                        || state.filled_quantity >= state.total_quantity;
                    if done {
                        state.legs[leg_idx].status = ParentLegStatus::Filled;
                        store.save(state)?;
                        return Ok(());
                    }
                    store.save(state)?;
                }
                BrokerExecutionEvent::OrderCancelled { .. } => {
                    match apply_cancelled_transition(leg_idx, chase, store, state)? {
                        ReconcileAction::LegDone => return Ok(()),
                        ReconcileAction::NextStep => break,
                        ReconcileAction::WaitForOrder(_) => unreachable!(),
                    }
                }
                BrokerExecutionEvent::OrderRejected { reason, .. } => {
                    state.legs[leg_idx].status = ParentLegStatus::Rejected;
                    store.save(state)?;
                    return Err(BrokerError::Rejected(reason));
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn submit_step(
    executor: &dyn BrokerExecutor,
    parent: &OrderRequest,
    plan: &TwapPlan,
    leg: &TwapLeg,
    leg_idx: usize,
    step: u32,
    remaining: Decimal,
    chase: Option<&TwapChase>,
    store: &dyn ParentOrderStore,
    state: &mut ParentOrderState,
) -> Result<String, BrokerError> {
    let mut child = plan.child_request_for_step(parent, leg, step);
    child.quantity = Quantity::try_new(remaining).unwrap_or(Quantity::ZERO);
    if let Some(clause) = chase
        && let OrderType::Limit(base_price) = parent.order_type
        && step > 0
    {
        child.order_type =
            OrderType::Limit(chased_price(base_price, parent.side, clause.tick, step)?);
    }

    state.legs[leg_idx].active_client_order_id = Some(child.client_order_id.as_uuid());
    state.legs[leg_idx].step_filled_quantity = Decimal::ZERO;
    state.legs[leg_idx].status = ParentLegStatus::Pending;
    store.save(state)?;

    match executor.place_order(child).await {
        Ok(ack) => {
            state.legs[leg_idx].status = ParentLegStatus::Submitted;
            state.legs[leg_idx].broker_order_id = Some(ack.order_id.clone());
            state.legs[leg_idx]
                .submitted_order_ids
                .push(ack.order_id.clone());
            store.save(state)?;
            Ok(ack.order_id)
        }
        Err(BrokerError::OutcomeUnknown {
            client_order_id,
            message,
        }) => {
            if let Some(action) = reconcile_existing_attempt(
                executor,
                leg,
                leg_idx,
                client_order_id,
                chase,
                store,
                state,
            )
            .await?
            {
                match action {
                    ReconcileAction::WaitForOrder(oid) => Ok(oid),
                    ReconcileAction::LegDone | ReconcileAction::NextStep => Ok(state.legs[leg_idx]
                        .broker_order_id
                        .clone()
                        .unwrap_or_default()),
                }
            } else {
                Err(BrokerError::OutcomeUnknown {
                    client_order_id,
                    message,
                })
            }
        }
        Err(err) => Err(err),
    }
}

/// Limit price after `steps` chase ticks toward the aggressing side.
///
/// Buy legs step up (toward the ask), sell legs step down. Exact Decimal
/// arithmetic; the result is revalidated by the executor's price formatting.
fn chased_price(
    base: Price,
    side: OrderSide,
    tick: Decimal,
    steps: u32,
) -> Result<Price, BrokerError> {
    let magnitude = tick * Decimal::from(steps);
    let moved = match side {
        OrderSide::Buy => base.value() + magnitude,
        OrderSide::Sell => base.value() - magnitude,
    };
    if moved <= Decimal::ZERO {
        return Err(BrokerError::InvalidRequest(format!(
            "chase crossed below the cent floor: {moved}"
        )));
    }
    Price::try_new(moved).map_err(|e| BrokerError::InvalidRequest(e.to_string()))
}
