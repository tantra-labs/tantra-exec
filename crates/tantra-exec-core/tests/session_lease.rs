//! Conformance and edge-case tests for [`InMemorySessionLease`] (Plan 0028 Phase B1/B8).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tantra_core::{
    Clock, HolderId, LeaseError, SessionKey, SessionLease, run_session_lease_contract,
};
use tantra_exec_core::InMemorySessionLease;

struct ControllableClock {
    now: Mutex<DateTime<Utc>>,
}

impl ControllableClock {
    fn new(start: DateTime<Utc>) -> Self {
        Self {
            now: Mutex::new(start),
        }
    }

    fn advance(&self, delta: Duration) {
        let mut guard = self.now.lock().expect("clock lock");
        *guard += chrono::Duration::from_std(delta).expect("valid delta");
    }
}

impl Clock for ControllableClock {
    fn now(&self) -> DateTime<Utc> {
        *self.now.lock().expect("clock lock")
    }
}

#[test]
fn in_memory_session_lease_satisfies_core_contract() {
    let start = DateTime::parse_from_rfc3339("2026-06-01T09:15:00Z")
        .expect("valid timestamp")
        .with_timezone(&Utc);
    let clock = Arc::new(ControllableClock::new(start));
    let lease = InMemorySessionLease::new(Arc::clone(&clock) as Arc<dyn Clock>);

    run_session_lease_contract(&lease, &|delta| clock.advance(delta));
}

#[test]
fn two_contenders_held_by_other_and_expiry_higher_epoch() {
    let start = DateTime::parse_from_rfc3339("2026-06-01T09:15:00Z")
        .expect("valid timestamp")
        .with_timezone(&Utc);
    let clock = Arc::new(ControllableClock::new(start));
    let lease = InMemorySessionLease::new(Arc::clone(&clock) as Arc<dyn Clock>);

    let key = SessionKey::try_new("zerodha", "key-1").expect("valid key");
    let holder_a = HolderId::try_new("node-a").expect("valid holder a");
    let holder_b = HolderId::try_new("node-b").expect("valid holder b");
    let ttl = Duration::from_secs(30);

    let grant_a = lease.acquire(&key, &holder_a, ttl).expect("acquire A");
    assert_eq!(grant_a.epoch, 1);

    let err = lease
        .acquire(&key, &holder_b, ttl)
        .expect_err("contender B must be rejected");
    assert_eq!(
        err,
        LeaseError::HeldByOther {
            holder: holder_a.clone(),
            until: grant_a.expires_at,
        }
    );

    // Advance past expiry; holder B takes over with strictly higher epoch.
    clock.advance(Duration::from_secs(31));
    assert_eq!(lease.renew(&key, &grant_a, ttl), Err(LeaseError::Expired));

    let grant_b = lease.acquire(&key, &holder_b, ttl).expect("acquire B");
    assert!(grant_b.epoch > grant_a.epoch);
    assert_eq!(lease.release(&key, &grant_a), Err(LeaseError::Expired));
    lease.release(&key, &grant_b).expect("release B");
}

#[test]
fn rejects_zero_ttl() {
    let clock = Arc::new(ControllableClock::new(Utc::now()));
    let lease = InMemorySessionLease::new(clock);
    let key = SessionKey::try_new("zerodha", "key-zero").expect("valid key");
    let holder = HolderId::try_new("node-a").expect("valid holder");

    let err = lease
        .acquire(&key, &holder, Duration::ZERO)
        .expect_err("zero ttl must fail");
    assert!(matches!(err, LeaseError::InvalidInput(_)));
}
