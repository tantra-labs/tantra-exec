//! Single-session lease gateway with background renewal and fail-closed fencing
//! (Plan 0028 Phase B5).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tantra_core::{Clock, HolderId, LeaseError, LeaseGrant, PortError, SessionKey, SessionLease};
use tokio::sync::watch;
use tokio::task::JoinHandle;

/// Default wall-clock implementation for production [`SessionGateway`].
#[derive(Debug, Default)]
struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

/// Lifecycle state of a [`SessionGateway`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GatewayState {
    /// Lease is active and renewing; both new orders and cancels are allowed.
    Active(LeaseGrant),
    /// A renewal attempt failed while `now < grant.expires_at`.
    /// New orders are refused immediately; only cancels are allowed until `expires_at`.
    RenewFailed(LeaseGrant),
    /// Lease has expired or been shut down; all order/cancel operations are refused.
    Expired,
}

/// Coordinates exclusive single-session lease acquisition, periodic `ttl / 3`
/// background renewal, and fail-closed order/cancel fencing.
pub struct SessionGateway {
    lease: Arc<dyn SessionLease>,
    key: SessionKey,
    state: Arc<Mutex<GatewayState>>,
    shutdown_tx: watch::Sender<bool>,
    renew_task: Mutex<Option<JoinHandle<()>>>,
}

impl std::fmt::Debug for SessionGateway {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionGateway")
            .field("key", &self.key)
            .field("state", &self.state())
            .finish()
    }
}

impl SessionGateway {
    /// Acquire an exclusive lease and spawn the background `ttl / 3` renew task
    /// using the system UTC clock.
    pub async fn acquire_and_start(
        lease: Arc<dyn SessionLease>,
        key: SessionKey,
        holder: HolderId,
        ttl: Duration,
    ) -> Result<Self, LeaseError> {
        Self::acquire_and_start_with_clock(lease, key, holder, ttl, Arc::new(SystemClock)).await
    }

    /// Acquire an exclusive lease and spawn the background `ttl / 3` renew task
    /// using an injected [`Clock`].
    pub async fn acquire_and_start_with_clock(
        lease: Arc<dyn SessionLease>,
        key: SessionKey,
        holder: HolderId,
        ttl: Duration,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, LeaseError> {
        let lease_for_acquire = Arc::clone(&lease);
        let key_for_acquire = key.clone();
        let grant = tokio::task::spawn_blocking(move || {
            lease_for_acquire.acquire(&key_for_acquire, &holder, ttl)
        })
        .await
        .map_err(|e| {
            LeaseError::Unavailable(PortError::ConnectionFailed(format!(
                "acquire task failed: {e}"
            )))
        })??;

        let state = Arc::new(Mutex::new(GatewayState::Active(grant)));
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let renew_interval = (ttl / 3).max(Duration::from_millis(1));
        let task_lease = Arc::clone(&lease);
        let task_key = key.clone();
        let task_state = Arc::clone(&state);
        let task_shutdown_tx = shutdown_tx.clone();

        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(renew_interval) => {}
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                }

                let current_grant = match task_state.lock() {
                    Ok(guard) => match *guard {
                        GatewayState::Active(g) | GatewayState::RenewFailed(g) => g,
                        GatewayState::Expired => break,
                    },
                    Err(_) => break,
                };

                let renew_lease = Arc::clone(&task_lease);
                let renew_key = task_key.clone();
                let renew_res = tokio::task::spawn_blocking(move || {
                    renew_lease.renew(&renew_key, &current_grant, ttl)
                })
                .await;

                let now = clock.now();
                let mut should_stop = false;

                if let Ok(mut guard) = task_state.lock() {
                    if matches!(*guard, GatewayState::Expired) {
                        should_stop = true;
                    } else {
                        match renew_res {
                            Ok(Ok(new_grant)) => {
                                *guard = GatewayState::Active(new_grant);
                            }
                            Ok(Err(_)) | Err(_) => {
                                if now < current_grant.expires_at {
                                    *guard = GatewayState::RenewFailed(current_grant);
                                } else {
                                    *guard = GatewayState::Expired;
                                    should_stop = true;
                                }
                            }
                        }
                    }
                } else {
                    should_stop = true;
                }

                if should_stop {
                    let _ = task_shutdown_tx.send(true);
                    break;
                }
            }
        });

        Ok(Self {
            lease,
            key,
            state,
            shutdown_tx,
            renew_task: Mutex::new(Some(handle)),
        })
    }

    /// Current gateway lifecycle state.
    #[must_use]
    pub fn state(&self) -> GatewayState {
        self.state
            .lock()
            .map(|g| *g)
            .unwrap_or(GatewayState::Expired)
    }

    /// Current lease grant if not expired.
    #[must_use]
    pub fn current_grant(&self) -> Option<LeaseGrant> {
        match self.state() {
            GatewayState::Active(g) | GatewayState::RenewFailed(g) => Some(g),
            GatewayState::Expired => None,
        }
    }

    /// Subscribe to lease-loss / shutdown notifications.
    #[must_use]
    pub fn subscribe_shutdown(&self) -> watch::Receiver<bool> {
        self.shutdown_tx.subscribe()
    }

    /// Gate new order submission: requires [`GatewayState::Active`] with matching
    /// `epoch` and `now < grant.expires_at`.
    pub fn check_new_order(&self, now: DateTime<Utc>, epoch: u64) -> Result<(), LeaseError> {
        match self.state() {
            GatewayState::Active(grant) if grant.epoch == epoch && !grant.is_expired_at(now) => {
                Ok(())
            }
            GatewayState::Active(_) | GatewayState::RenewFailed(_) | GatewayState::Expired => {
                Err(LeaseError::Expired)
            }
        }
    }

    /// Gate order cancellation: allowed in [`GatewayState::Active`] or
    /// [`GatewayState::RenewFailed`] while `epoch` matches and `now < grant.expires_at`.
    pub fn check_cancel(&self, now: DateTime<Utc>, epoch: u64) -> Result<(), LeaseError> {
        match self.state() {
            GatewayState::Active(grant) | GatewayState::RenewFailed(grant)
                if grant.epoch == epoch && !grant.is_expired_at(now) =>
            {
                Ok(())
            }
            GatewayState::Active(_) | GatewayState::RenewFailed(_) | GatewayState::Expired => {
                Err(LeaseError::Expired)
            }
        }
    }

    /// Stop background renewal and release the underlying lease.
    pub async fn shutdown(&self) -> Result<(), LeaseError> {
        let _ = self.shutdown_tx.send(true);

        let handle = self.renew_task.lock().ok().and_then(|mut g| g.take());
        if let Some(h) = handle {
            h.abort();
            let _ = h.await;
        }

        let grant = {
            let mut guard = self.state.lock().map_err(|_| {
                LeaseError::Unavailable(PortError::ConnectionFailed(
                    "gateway state mutex poisoned".to_owned(),
                ))
            })?;
            let prev = match *guard {
                GatewayState::Active(g) | GatewayState::RenewFailed(g) => Some(g),
                GatewayState::Expired => None,
            };
            *guard = GatewayState::Expired;
            prev
        };

        if let Some(grant) = grant {
            let lease = Arc::clone(&self.lease);
            let key = self.key.clone();
            tokio::task::spawn_blocking(move || lease.release(&key, &grant))
                .await
                .map_err(|e| {
                    LeaseError::Unavailable(PortError::ConnectionFailed(format!(
                        "release task failed: {e}"
                    )))
                })??;
        }

        Ok(())
    }
}
