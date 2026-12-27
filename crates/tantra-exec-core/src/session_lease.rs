//! In-memory single-session lease coordinator (Plan 0028 Phase B1).
//!
//! Pure in-memory, WASM-safe implementation of [`tantra_core::SessionLease`]
//! using [`std::sync::Mutex`] and a monotonic fencing-token epoch counter.

use core::time::Duration;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tantra_core::{Clock, HolderId, LeaseError, LeaseGrant, PortError, SessionKey, SessionLease};

#[derive(Debug)]
struct LeaseTable {
    next_epoch: u64,
    entries: HashMap<SessionKey, (HolderId, LeaseGrant)>,
}

/// Pure in-memory [`SessionLease`] backed by an injected [`Clock`].
pub struct InMemorySessionLease {
    clock: Arc<dyn Clock>,
    state: Mutex<LeaseTable>,
}

impl std::fmt::Debug for InMemorySessionLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InMemorySessionLease")
            .field("state", &self.state)
            .finish()
    }
}

impl InMemorySessionLease {
    /// Create a new in-memory session lease coordinator using `clock`.
    #[must_use]
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            clock,
            state: Mutex::new(LeaseTable {
                next_epoch: 1,
                entries: HashMap::new(),
            }),
        }
    }

    fn validate_ttl(ttl: Duration) -> Result<chrono::Duration, LeaseError> {
        if ttl.is_zero() {
            return Err(LeaseError::InvalidInput(
                "lease ttl must be positive".to_owned(),
            ));
        }
        chrono::Duration::from_std(ttl)
            .map_err(|e| LeaseError::InvalidInput(format!("invalid lease ttl: {e}")))
    }
}

impl SessionLease for InMemorySessionLease {
    fn acquire(
        &self,
        key: &SessionKey,
        holder: &HolderId,
        ttl: Duration,
    ) -> Result<LeaseGrant, LeaseError> {
        let ttl_chrono = Self::validate_ttl(ttl)?;
        let now = self.clock.now();

        let mut table = self.state.lock().map_err(|_| {
            LeaseError::Unavailable(PortError::ConnectionFailed(
                "lease mutex poisoned".to_owned(),
            ))
        })?;

        if let Some((current_holder, current_grant)) = table.entries.get(key)
            && !current_grant.is_expired_at(now)
            && current_holder != holder
        {
            return Err(LeaseError::HeldByOther {
                holder: current_holder.clone(),
                until: current_grant.expires_at,
            });
        }

        let epoch = table.next_epoch;
        table.next_epoch = table.next_epoch.checked_add(1).ok_or_else(|| {
            LeaseError::Unavailable(PortError::ConnectionFailed("epoch overflow".to_owned()))
        })?;

        let grant = LeaseGrant {
            epoch,
            expires_at: now + ttl_chrono,
        };
        table.entries.insert(key.clone(), (holder.clone(), grant));
        Ok(grant)
    }

    fn renew(
        &self,
        key: &SessionKey,
        grant: &LeaseGrant,
        ttl: Duration,
    ) -> Result<LeaseGrant, LeaseError> {
        let ttl_chrono = Self::validate_ttl(ttl)?;
        let now = self.clock.now();

        let mut table = self.state.lock().map_err(|_| {
            LeaseError::Unavailable(PortError::ConnectionFailed(
                "lease mutex poisoned".to_owned(),
            ))
        })?;

        let Some((_, current_grant)) = table.entries.get_mut(key) else {
            return Err(LeaseError::Expired);
        };

        if current_grant.epoch != grant.epoch || current_grant.is_expired_at(now) {
            return Err(LeaseError::Expired);
        }

        let candidate_expiry = now + ttl_chrono;
        if candidate_expiry > current_grant.expires_at {
            current_grant.expires_at = candidate_expiry;
        }
        Ok(*current_grant)
    }

    fn release(&self, key: &SessionKey, grant: &LeaseGrant) -> Result<(), LeaseError> {
        let mut table = self.state.lock().map_err(|_| {
            LeaseError::Unavailable(PortError::ConnectionFailed(
                "lease mutex poisoned".to_owned(),
            ))
        })?;

        let Some((_, current_grant)) = table.entries.get(key) else {
            return Err(LeaseError::Expired);
        };

        if current_grant.epoch != grant.epoch {
            return Err(LeaseError::Expired);
        }

        table.entries.remove(key);
        Ok(())
    }
}
