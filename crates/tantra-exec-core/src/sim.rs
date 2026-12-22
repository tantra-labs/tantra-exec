//! Deterministic simulation/paper execution port; the sync counterpart to
//! `BrokerExecutor`, stamped with explicit timestamps so simulated venues
//! replay byte-identically — AGENTS §4.3.3 dual execution target.

use chrono::{DateTime, Utc};
use std::sync::Arc;
use tantra_core::{InstrumentId, OrderRequest, OrderSide, Quantity};
use uuid::Uuid;

/// One order still resting at a simulated venue.
#[derive(Debug, Clone, PartialEq)]
pub struct SimOpenOrder {
    /// Venue order id, as returned by `submit_order`.
    pub broker_order_id: String,
    /// Client order id the order was submitted under, when the venue keeps it.
    pub client_order_id: Option<Uuid>,
    /// Traded instrument.
    pub instrument: InstrumentId,
    /// Order direction.
    pub side: OrderSide,
    /// Quantity still unfilled.
    pub remaining: Quantity,
}

/// Abstraction for a broker execution venue.
///
/// Every operation receives the dispatch timestamp explicitly so that
/// simulated venues are temporally deterministic: replaying the same
/// timestamped sequence produces byte-identical fills.
pub trait SimExecutionPort: Send + Sync {
    /// Return the canonical name of the broker (e.g., `"paper"`, `"zerodha"`).
    fn broker_name(&self) -> &'static str;

    /// Submit a concrete [`OrderRequest`] to the broker venue at instant `now`.
    fn submit_order(&self, order: &OrderRequest, now: DateTime<Utc>) -> Result<String, String>;

    /// Request cancellation of an open order by broker order ID at instant `now`.
    fn cancel_order(&self, broker_order_id: &str, now: DateTime<Utc>) -> Result<(), String>;

    /// List the orders still resting at the venue at instant `now`.
    ///
    /// The default reports that the venue cannot list open orders.
    fn open_orders(&self, _now: DateTime<Utc>) -> Result<Vec<SimOpenOrder>, String> {
        Err("open orders are not supported by this venue".into())
    }
}

impl<T: SimExecutionPort + ?Sized> SimExecutionPort for Arc<T> {
    fn broker_name(&self) -> &'static str {
        (**self).broker_name()
    }

    fn submit_order(&self, order: &OrderRequest, now: DateTime<Utc>) -> Result<String, String> {
        (**self).submit_order(order, now)
    }

    fn cancel_order(&self, broker_order_id: &str, now: DateTime<Utc>) -> Result<(), String> {
        (**self).cancel_order(broker_order_id, now)
    }

    fn open_orders(&self, now: DateTime<Utc>) -> Result<Vec<SimOpenOrder>, String> {
        (**self).open_orders(now)
    }
}
