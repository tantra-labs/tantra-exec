//! Canonical execution audit sink port, domain [`AuditEvent`] taxonomy, and
//! [`FanOutAuditSink`] multiplexer (plan `0029-one-audit-sink`).

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::Serialize;
use tantra_core::{FillReport, InstrumentId, OrderAck, OrderRequest, Price, Quantity};
use uuid::Uuid;

/// Structured pre-trade risk-breach telemetry event emitted alongside an order
/// refusal so metrics/alerting sinks can classify rule breaches without
/// polluting regulatory order-lifecycle journals.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RiskBreachEvent {
    pub ts: DateTime<Utc>,
    pub algo_id: String,
    pub instrument: InstrumentId,
    pub refusal_reason: String,
    pub rule_code: &'static str,
    pub eval_duration_us: u64,
    pub requested_qty: Option<Quantity>,
    pub requested_price: Option<Price>,
}

/// Canonical execution-subsystem audit event passed to [`AuditSink`].
#[derive(Debug, Clone)]
pub enum AuditEvent {
    /// Outbound parent order submission attempt prior to broker ack.
    OrderAttempt {
        request: Box<OrderRequest>,
        timestamp: DateTime<Utc>,
    },
    /// Pre-trade risk gate rejection of an [`OrderRequest`].
    RiskRefusal {
        request: Box<OrderRequest>,
        refusal_reason: String,
        eval_duration_us: u64,
        timestamp: DateTime<Utc>,
    },
    /// Rule-classified risk breach companion signal.
    RiskBreach(RiskBreachEvent),
    /// Broker gateway acknowledgement of a submitted order.
    BrokerAck {
        request: Box<OrderRequest>,
        ack: Box<OrderAck>,
        dispatch_duration_us: u64,
    },
    /// Order cancellation recorded across the execution boundary.
    Cancellation {
        algo_id: String,
        client_id: String,
        correlation_id: Uuid,
        client_order_id: Option<Uuid>,
        order_id: String,
        instrument: String,
        reason: String,
        latency_us: u64,
        timestamp: DateTime<Utc>,
    },
    /// Order price/quantity modification recorded across the execution boundary.
    Modification {
        algo_id: String,
        client_id: String,
        correlation_id: Uuid,
        client_order_id: Option<Uuid>,
        order_id: String,
        instrument: String,
        new_price: Option<Price>,
        new_qty: Quantity,
        latency_us: u64,
        timestamp: DateTime<Utc>,
    },
    /// Confirmed execution fill reported by a broker or exchange feed.
    Fill(Box<FillReport>),
    /// Synthetic or estimated fill (e.g. paper/sim estimate) kept distinct from
    /// regulatory exchange fills.
    EstimatedFill(Box<FillReport>),
}

impl AuditEvent {
    /// Canonical UTC capture/occurrence timestamp of this event.
    #[must_use]
    pub fn timestamp(&self) -> DateTime<Utc> {
        match self {
            Self::OrderAttempt { timestamp, .. }
            | Self::RiskRefusal { timestamp, .. }
            | Self::Cancellation { timestamp, .. }
            | Self::Modification { timestamp, .. } => *timestamp,
            Self::RiskBreach(breach) => breach.ts,
            Self::BrokerAck { ack, .. } => ack.timestamp,
            Self::Fill(fill) | Self::EstimatedFill(fill) => fill.timestamp,
        }
    }
}

/// Failure modes returned by an [`AuditSink`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AuditSinkError {
    /// Sink queue, worker, or backing lock is temporarily unavailable.
    #[error("audit sink unavailable: {0}")]
    Unavailable(String),
    /// Event violated a sink integrity, tamper, or retention invariant.
    #[error("audit event rejected: {0}")]
    Rejected(String),
    /// Storage or serialization I/O failure.
    #[error("audit I/O error: {0}")]
    Io(String),
}

/// Single execution-audit port consumed by risk-gated executors, routers, and
/// stream reconcilers.
#[async_trait]
pub trait AuditSink: Send + Sync {
    /// Record one execution [`AuditEvent`].
    async fn record(&self, event: &AuditEvent) -> Result<(), AuditSinkError>;
}

/// Composite [`AuditSink`] that forwards every event to all configured sinks in
/// order without short-circuiting on error.
#[derive(Clone, Default)]
pub struct FanOutAuditSink {
    sinks: Vec<Arc<dyn AuditSink>>,
}

impl FanOutAuditSink {
    /// Construct a fan-out sink forwarding to `sinks` in order.
    #[must_use]
    pub fn new(sinks: Vec<Arc<dyn AuditSink>>) -> Self {
        Self { sinks }
    }

    /// Number of downstream sinks registered.
    #[must_use]
    pub fn len(&self) -> usize {
        self.sinks.len()
    }

    /// Returns `true` when no downstream sinks are registered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.sinks.is_empty()
    }
}

impl fmt::Debug for FanOutAuditSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FanOutAuditSink")
            .field("sink_count", &self.sinks.len())
            .finish()
    }
}

#[async_trait]
impl AuditSink for FanOutAuditSink {
    async fn record(&self, event: &AuditEvent) -> Result<(), AuditSinkError> {
        let mut first_err: Option<AuditSinkError> = None;
        for sink in &self.sinks {
            if let Err(err) = sink.record(event).await
                && first_err.is_none()
            {
                first_err = Some(err);
            }
        }
        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}
