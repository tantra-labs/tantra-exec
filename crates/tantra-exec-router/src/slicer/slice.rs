//! Automatic parent-order slicing against scrip freeze limits (plan §3.4).
//!
//! [`FreezeLimitSlicer::plan`] decomposes a parent [`OrderRequest`] into
//! `N = ⌈Q / Q.freeze⌉` greedy children of size `min(remaining, freeze)`, the
//! documented split. Children inherit every parent leg (instrument, side,
//! type, prices, TIF, SEBI algo id) and stay synchronized through the SEBI
//! audit trail: each child carries a deterministic client UUID in
//! `client_order_id` (`parent#slice#leg`) and the parent's UUID in
//! `correlation_id`, so all legs of one parent group into a single audit chain.
//!
//! Freeze limits are read dynamically from any [`FreezeLimitSource`] (in
//! production, [`tantra_risk::SharedRiskEngine`]) so slicer splits never drift
//! from the risk gate (gap 0017).

use std::sync::Arc;

use sha2::{Digest, Sha256};
use uuid::Uuid;

use tantra_core::{OrderRequest, Quantity};
use tantra_exec_core::{BrokerError, BrokerExecutor, quantity_to_u32_exact};
use tantra_risk::SharedRiskEngine;

use super::freeze::FreezeLimitSource;

/// Derive a deterministic RFC-4122 child `client_order_id` from
/// `(parent_id, algo_tag, leg_index, step)` so broker-side
/// `find_by_client_order_id` deduplicates crash/timeout retries without
/// duplicate order submission (gap 0006).
#[must_use]
pub fn deterministic_leg_client_id(
    parent_id: Uuid,
    algo_tag: &str,
    leg_index: u32,
    step: u32,
) -> Uuid {
    let input = format!("tantra:slicer:v1:{parent_id}:{algo_tag}:{leg_index}:{step}");
    let digest = Sha256::digest(input.as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

/// One planned child order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SliceLeg {
    /// Zero-based child index inside the plan.
    pub index: u32,
    /// Child quantity (never above the applicable freeze limit).
    pub quantity: Quantity,
    /// Deterministic child client order ID, distinct per leg.
    pub client_order_id: Uuid,
}

/// A deterministic decomposition of one parent order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlicePlan {
    /// Parent client order ID the children correlate to.
    pub parent_client_order_id: Uuid,
    /// Applicable freeze limit driving the split (informative for logs).
    pub freeze_quantity: Option<u64>,
    /// Children in submission order.
    pub legs: Vec<SliceLeg>,
}

impl SlicePlan {
    /// Total child quantity (must reconstruct the parent's quantity).
    pub fn total_quantity(&self) -> Quantity {
        let mut sum = rust_decimal::Decimal::ZERO;
        for leg in &self.legs {
            sum += leg.quantity.value();
        }
        Quantity::try_new(sum).unwrap_or(Quantity::ZERO)
    }

    /// Materialize submission-ready child [`OrderRequest`]s.
    ///
    /// Child legs inherit the parent fully; only quantity and identities are
    /// rewritten. Correlation targets the parent so downstream OMS/audit can
    /// group the synchronized leg chain.
    pub fn into_order_requests(&self, parent: &OrderRequest) -> Vec<OrderRequest> {
        self.legs
            .iter()
            .map(|leg| OrderRequest {
                client_order_id: leg.client_order_id.into(),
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
            })
            .collect()
    }
}

/// Freeze-limit aware slicer reading dynamically from a [`FreezeLimitSource`].
#[derive(Clone)]
pub struct FreezeLimitSlicer {
    source: Arc<dyn FreezeLimitSource>,
}

impl std::fmt::Debug for FreezeLimitSlicer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FreezeLimitSlicer")
            .field("source", &"Arc<dyn FreezeLimitSource>")
            .finish()
    }
}

impl FreezeLimitSlicer {
    /// Slicer backed by any [`FreezeLimitSource`].
    pub fn new(source: Arc<dyn FreezeLimitSource>) -> Self {
        Self { source }
    }

    /// Slicer wired directly to the shared risk engine's `freeze_limits`
    /// so slicing always matches the pre-trade risk gate (gap 0017).
    pub fn from_risk_engine(engine: SharedRiskEngine) -> Self {
        Self::new(Arc::new(engine))
    }

    /// Underlying freeze-limit source handle.
    pub fn freeze_source(&self) -> &Arc<dyn FreezeLimitSource> {
        &self.source
    }

    /// Plan the freeze-limit split of one parent order.
    ///
    /// # Errors
    /// - [`BrokerError::InvalidRequest`] for non-positive or fractional
    ///   parent quantities (exactness mandate).
    pub fn plan(&self, parent: &OrderRequest) -> Result<SlicePlan, BrokerError> {
        let freeze = self.source.freeze_limit(&parent.instrument);
        plan_against_limit(parent, freeze.map(|f| f.freeze_quantity))
    }
}

/// Free-function plan against an explicit cap (`None` = single leg).
///
/// Greedy full-freeze chunks: `N = ⌈Q / freeze⌉` legs, each
/// `min(remaining, freeze)`, the last leg carrying the remainder. Keeps the
/// leg count minimal and children maximally actionable.
pub fn plan_against_limit(
    parent: &OrderRequest,
    freeze: Option<u64>,
) -> Result<SlicePlan, BrokerError> {
    let quantity = quantity_to_u32_exact(parent.quantity.value())? as u64;
    let limit = freeze.unwrap_or(u64::MAX).max(1);
    let leg_count = quantity.div_ceil(limit);
    if leg_count > u32::MAX as u64 {
        return Err(BrokerError::InvalidRequest(
            "slice plan exceeds leg capacity".into(),
        ));
    }
    let parent_id = parent.client_order_id.as_uuid();
    let mut legs = Vec::with_capacity(leg_count as usize);
    let mut remaining = quantity;
    let mut index = 0u32;
    while remaining > 0 {
        let chunk = remaining.min(limit);
        legs.push(SliceLeg {
            index,
            quantity: Quantity::from_u64(chunk),
            client_order_id: deterministic_leg_client_id(parent_id, "slice", index, 0),
        });
        remaining -= chunk;
        index += 1;
    }
    Ok(SlicePlan {
        parent_client_order_id: parent_id,
        freeze_quantity: freeze,
        legs,
    })
}

/// Place every leg of a [`SlicePlan`] sequentially on the broker.
///
/// Leg submission is synchronous in order; on the first broker error the
/// orchestrator aborts immediately and returns the error (the completed
/// prefix stays on the exchange — callers reconcile via the execution
/// stream). Works both directly and through
/// [`tantra_exec_core::RateLimitedBroker`]/[`tantra_exec_core::RiskGatedExecutor`]
/// wrappers since only the [`BrokerExecutor`] trait is required.
pub async fn place_slice_plan(
    executor: &dyn BrokerExecutor,
    parent: &OrderRequest,
    plan: &SlicePlan,
) -> Result<Vec<tantra_core::OrderAck>, BrokerError> {
    let children = plan.into_order_requests(parent);
    let mut acks = Vec::with_capacity(children.len());
    for child in children {
        acks.push(executor.place_order(child).await?);
    }
    Ok(acks)
}
