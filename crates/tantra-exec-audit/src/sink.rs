//! [`AuditSink`] adapter bridging [`tantra_exec_core::audit::AuditEvent`] into
//! the hash-chained SEBI regulatory [`AsyncAuditWriter`] (plan
//! `0029-one-audit-sink`).

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::json;
use tantra_exec_core::audit::{AuditEvent as CoreAuditEvent, AuditSink, AuditSinkError};

use crate::entry::{AuditEvent, AuditSpec};
use crate::journal::{AsyncAuditWriter, JournalError};

fn format_request_price(request: &tantra_exec_core::OrderRequest) -> String {
    request
        .order_type
        .limit_price()
        .map(|p| p.value().to_string())
        .unwrap_or_default()
}

fn map_journal_error(err: JournalError) -> AuditSinkError {
    match err {
        JournalError::QueueFull | JournalError::WriterClosed | JournalError::Locked(_) => {
            AuditSinkError::Unavailable(err.to_string())
        }
        JournalError::Tamper(_) | JournalError::RetentionViolation(_) => {
            AuditSinkError::Rejected(err.to_string())
        }
        JournalError::Io(_) | JournalError::Serde(_) | JournalError::Parquet(_) => {
            AuditSinkError::Io(err.to_string())
        }
    }
}

/// Map a canonical [`CoreAuditEvent`] into a regulatory `(captured_at, AuditSpec)`
/// entry suitable for [`crate::journal::AuditJournal`].
///
/// # Skipped variants
/// [`CoreAuditEvent::RiskBreach`] and [`CoreAuditEvent::EstimatedFill`] are
/// intentionally mapped to `None` and skipped:
/// - `RiskBreach` is a rule-level operational telemetry companion emitted
///   alongside [`CoreAuditEvent::RiskRefusal`] (which already records the
///   rejected order attempt), not a distinct order record.
/// - `EstimatedFill` represents a synthetic/simulated fill estimate rather than
///   an authoritative broker/exchange execution record and must never be sealed
///   into the regulatory SEBI order-lifecycle journal.
#[must_use]
pub fn map_audit_event(event: &CoreAuditEvent) -> Option<(DateTime<Utc>, AuditSpec)> {
    match event {
        CoreAuditEvent::OrderAttempt { request, timestamp } => {
            let raw_payload = json!({
                "kind": "order_attempt",
                "instrument": request.instrument.to_string(),
                "correlation_id": request.correlation_id,
                "tag": request.tag,
            })
            .to_string();
            Some((
                *timestamp,
                AuditSpec {
                    client_order_id: request.client_order_id.into(),
                    exchange_order_id: None,
                    algo_id: request.algo_id.as_str().to_owned(),
                    client_account_id: request.client_id_str().to_owned(),
                    client_pan: String::new(),
                    side: format!("{:?}", request.side),
                    product: format!("{:?}", request.product),
                    order_type: format!("{:?}", request.order_type),
                    quantity: request.quantity.value().to_string(),
                    price: format_request_price(request),
                    event: AuditEvent::Placed,
                    raw_payload,
                },
            ))
        }
        CoreAuditEvent::BrokerAck {
            request,
            ack,
            dispatch_duration_us,
        } => {
            let raw_payload = json!({
                "kind": "broker_ack",
                "instrument": request.instrument.to_string(),
                "broker_order_id": ack.order_id,
                "status": format!("{:?}", ack.status),
                "correlation_id": request.correlation_id,
                "dispatch_duration_us": dispatch_duration_us,
            })
            .to_string();
            Some((
                ack.timestamp,
                AuditSpec {
                    client_order_id: ack.client_order_id.into(),
                    exchange_order_id: ack
                        .exchange_order_id
                        .clone()
                        .or_else(|| Some(ack.order_id.clone())),
                    algo_id: request.algo_id.as_str().to_owned(),
                    client_account_id: request.client_id_str().to_owned(),
                    client_pan: String::new(),
                    side: format!("{:?}", request.side),
                    product: format!("{:?}", request.product),
                    order_type: format!("{:?}", request.order_type),
                    quantity: request.quantity.value().to_string(),
                    price: format_request_price(request),
                    event: AuditEvent::Placed,
                    raw_payload,
                },
            ))
        }
        CoreAuditEvent::Modification {
            algo_id,
            client_id,
            correlation_id,
            client_order_id,
            order_id,
            instrument,
            new_price,
            new_qty,
            latency_us,
            timestamp,
        } => {
            let raw_payload = json!({
                "kind": "modification",
                "instrument": instrument,
                "broker_order_id": order_id,
                "correlation_id": correlation_id,
                "latency_us": latency_us,
            })
            .to_string();
            Some((
                *timestamp,
                AuditSpec {
                    client_order_id: client_order_id.unwrap_or(*correlation_id),
                    exchange_order_id: Some(order_id.clone()),
                    algo_id: algo_id.clone(),
                    client_account_id: client_id.clone(),
                    client_pan: String::new(),
                    side: "NONE".to_owned(),
                    product: String::new(),
                    order_type: "modification".to_owned(),
                    quantity: new_qty.value().to_string(),
                    price: new_price.map(|p| p.value().to_string()).unwrap_or_default(),
                    event: AuditEvent::Modified,
                    raw_payload,
                },
            ))
        }
        CoreAuditEvent::Cancellation {
            algo_id,
            client_id,
            correlation_id,
            client_order_id,
            order_id,
            instrument,
            reason,
            latency_us,
            timestamp,
        } => {
            let raw_payload = json!({
                "kind": "cancellation",
                "instrument": instrument,
                "broker_order_id": order_id,
                "reason": reason,
                "correlation_id": correlation_id,
                "latency_us": latency_us,
            })
            .to_string();
            Some((
                *timestamp,
                AuditSpec {
                    client_order_id: client_order_id.unwrap_or(*correlation_id),
                    exchange_order_id: Some(order_id.clone()),
                    algo_id: algo_id.clone(),
                    client_account_id: client_id.clone(),
                    client_pan: String::new(),
                    side: "NONE".to_owned(),
                    product: String::new(),
                    order_type: "cancel".to_owned(),
                    quantity: "0".to_owned(),
                    price: String::new(),
                    event: AuditEvent::Cancelled,
                    raw_payload,
                },
            ))
        }
        CoreAuditEvent::RiskRefusal {
            request,
            refusal_reason,
            eval_duration_us,
            timestamp,
        } => {
            let raw_payload = json!({
                "kind": "risk_refusal",
                "instrument": request.instrument.to_string(),
                "refusal_reason": refusal_reason,
                "eval_duration_us": eval_duration_us,
                "correlation_id": request.correlation_id,
            })
            .to_string();
            Some((
                *timestamp,
                AuditSpec {
                    client_order_id: request.client_order_id.into(),
                    exchange_order_id: None,
                    algo_id: request.algo_id.as_str().to_owned(),
                    client_account_id: request.client_id_str().to_owned(),
                    client_pan: String::new(),
                    side: format!("{:?}", request.side),
                    product: format!("{:?}", request.product),
                    order_type: format!("{:?}", request.order_type),
                    quantity: request.quantity.value().to_string(),
                    price: format_request_price(request),
                    event: AuditEvent::Rejected,
                    raw_payload,
                },
            ))
        }
        CoreAuditEvent::Fill(fill) => {
            let raw_payload = json!({
                "kind": "fill",
                "instrument": fill.instrument.to_string(),
                "fill_id": fill.fill_id,
                "broker_order_id": fill.order_id,
                "correlation_id": fill.correlation_id,
            })
            .to_string();
            Some((
                fill.timestamp,
                AuditSpec {
                    client_order_id: fill.client_order_id.into(),
                    exchange_order_id: Some(fill.order_id.clone()),
                    algo_id: fill.algo_id.as_str().to_owned(),
                    client_account_id: fill.client_id_str().to_owned(),
                    client_pan: String::new(),
                    side: format!("{:?}", fill.side),
                    product: format!("{:?}", fill.product),
                    order_type: "fill".to_owned(),
                    quantity: fill.quantity.value().to_string(),
                    price: fill.price.value().to_string(),
                    event: AuditEvent::Filled,
                    raw_payload,
                },
            ))
        }
        CoreAuditEvent::RiskBreach(_) | CoreAuditEvent::EstimatedFill(_) => None,
    }
}

/// [`AuditSink`] backed by an [`AsyncAuditWriter`] over the hash-chained SEBI
/// regulatory [`crate::journal::AuditJournal`].
///
/// Non-order events ([`CoreAuditEvent::RiskBreach`] and
/// [`CoreAuditEvent::EstimatedFill`]) are intentionally skipped on purpose
/// (`Ok(())` without appending a journal record) because `RiskBreach` is an
/// operational telemetry companion to `RiskRefusal` and `EstimatedFill` is a
/// non-authoritative simulated fill estimate rather than a regulatory order
/// record.
#[derive(Clone)]
pub struct JournalAuditSink {
    writer: Arc<AsyncAuditWriter>,
}

impl JournalAuditSink {
    /// Wrap a shared [`AsyncAuditWriter`].
    #[must_use]
    pub fn new(writer: Arc<AsyncAuditWriter>) -> Self {
        Self { writer }
    }

    /// Wrap an owned [`AsyncAuditWriter`] inside an internal [`Arc`].
    #[must_use]
    pub fn from_writer(writer: AsyncAuditWriter) -> Self {
        Self {
            writer: Arc::new(writer),
        }
    }

    /// Borrow the underlying [`AsyncAuditWriter`].
    #[must_use]
    pub fn writer(&self) -> &AsyncAuditWriter {
        &self.writer
    }

    /// Barrier ensuring all previously queued order records have been sealed
    /// and fsynced on disk.
    ///
    /// # Errors
    /// Maps any [`JournalError`] from [`AsyncAuditWriter::flush`] to
    /// [`AuditSinkError`].
    pub async fn flush(&self) -> Result<(), AuditSinkError> {
        self.writer.flush().await.map_err(map_journal_error)
    }
}

impl fmt::Debug for JournalAuditSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JournalAuditSink").finish_non_exhaustive()
    }
}

#[async_trait]
impl AuditSink for JournalAuditSink {
    async fn record(&self, event: &CoreAuditEvent) -> Result<(), AuditSinkError> {
        let Some((captured_at, spec)) = map_audit_event(event) else {
            return Ok(());
        };
        self.writer
            .record(captured_at, spec)
            .await
            .map(|_| ())
            .map_err(map_journal_error)
    }
}
