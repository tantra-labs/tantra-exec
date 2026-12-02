//! Broker-order-id to client-order-id correlation port.
//!
//! Broker streams and order books only carry the broker's own order id (and,
//! at best, a lossy wire tag). The [`OrderCorrelationStore`] remembers which
//! client order id a broker order belongs to so that fills recovered after a
//! reconnect or a restart are attributed correctly instead of to a nil UUID.

use std::collections::HashMap;
use std::sync::RwLock;

use tantra_core::uuid::Uuid;

use crate::error::BrokerError;

/// Key of one broker order within a routing-stable account.
///
/// `account` is the routing-stable account label (it identifies broker and
/// account, like `ResilientRouter` registration names).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CorrelationKey {
    /// Routing-stable account label.
    pub account: String,
    /// Broker-assigned order id.
    pub broker_order_id: String,
}

impl CorrelationKey {
    /// Build a key from an account label and a broker order id.
    pub fn new(account: impl Into<String>, broker_order_id: impl Into<String>) -> Self {
        Self {
            account: account.into(),
            broker_order_id: broker_order_id.into(),
        }
    }
}

/// Port mapping broker order ids to client order ids.
///
/// Synchronous with short critical sections; durable implementations (sqlite
/// via `tantra-runtime-persistence`) live at L3, the in-memory one lives here.
pub trait OrderCorrelationStore: Send + Sync {
    /// Remember that `key` belongs to `client_order_id` (overwrites).
    fn record(&self, key: &CorrelationKey, client_order_id: Uuid) -> Result<(), BrokerError>;
    /// Look up the client order id for `key`.
    fn resolve(&self, key: &CorrelationKey) -> Result<Option<Uuid>, BrokerError>;
    /// Forget `key` (no-op when absent).
    fn remove(&self, key: &CorrelationKey) -> Result<(), BrokerError>;
}

/// Bounded in-memory [`OrderCorrelationStore`].
#[derive(Debug)]
pub struct InMemoryOrderCorrelationStore {
    capacity: usize,
    map: RwLock<HashMap<CorrelationKey, Uuid>>,
}

impl InMemoryOrderCorrelationStore {
    /// Create a store holding at most `capacity` keys.
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            map: RwLock::new(HashMap::new()),
        }
    }

    /// Number of stored correlations.
    pub fn len(&self) -> usize {
        self.map.read().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// True when no correlations are stored.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Default for InMemoryOrderCorrelationStore {
    fn default() -> Self {
        Self::new(65_536)
    }
}

impl OrderCorrelationStore for InMemoryOrderCorrelationStore {
    fn record(&self, key: &CorrelationKey, client_order_id: Uuid) -> Result<(), BrokerError> {
        let mut map = self.map.write().unwrap_or_else(|e| e.into_inner());
        if !map.contains_key(key) && map.len() >= self.capacity {
            return Err(BrokerError::InvalidRequest(format!(
                "order correlation store full (capacity {})",
                self.capacity
            )));
        }
        map.insert(key.clone(), client_order_id);
        Ok(())
    }

    fn resolve(&self, key: &CorrelationKey) -> Result<Option<Uuid>, BrokerError> {
        Ok(self
            .map
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
            .copied())
    }

    fn remove(&self, key: &CorrelationKey) -> Result<(), BrokerError> {
        self.map
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(key);
        Ok(())
    }
}
