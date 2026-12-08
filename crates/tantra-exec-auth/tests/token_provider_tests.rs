//! TDD tests for Gap 0008 (auth side): per-broker IST expiry anchors and
//! single-flight `TokenProvider`.

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tantra_exec_auth::credentials::{
    BrokerCredentials, BrokerName, CredentialStore, MemoryCredentialStore,
};
use tantra_exec_auth::error::AuthError;
use tantra_exec_auth::login::LoginFlow;
use tantra_exec_auth::tokens::{
    ClockFn, SessionManager, SessionTokenProvider, SessionTokens, StaticTokenProvider, TokenCache,
    TokenProvider, next_ist_run,
};

fn ts(rfc3339: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(rfc3339).unwrap().into()
}

struct SlowCountingFlow {
    broker: &'static str,
    calls: AtomicUsize,
    delay: std::time::Duration,
    ttl_hours: i64,
}

#[async_trait]
impl LoginFlow for SlowCountingFlow {
    fn broker(&self) -> &str {
        self.broker
    }

    async fn login(
        &self,
        _creds: &BrokerCredentials,
        now: DateTime<Utc>,
    ) -> Result<SessionTokens, AuthError> {
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(SessionTokens {
            access_token: format!("{}-tok-{n}", self.broker).into(),
            refresh_token: None,
            feed_token: Some(format!("{}-feed-{n}", self.broker).into()),
            issued_at: now,
            // Deliberately overly long (36h) to test clamping against broker IST anchor.
            expires_at: now + ChronoDuration::hours(self.ttl_hours),
        })
    }
}

#[test]
fn per_broker_ist_expiry_anchors_match_specification() {
    assert_eq!(BrokerName::Zerodha.expiry_anchor_ist(), (6, 0));
    assert_eq!(BrokerName::Upstox.expiry_anchor_ist(), (3, 30));
    assert_eq!(BrokerName::AngelOne.expiry_anchor_ist(), (5, 0));

    // 2026-10-22 03:30 UTC == 09:00 IST.
    // All anchors (06:00, 03:30, 05:00 IST) have passed today -> roll to 2026-10-23 IST.
    let now = ts("2026-10-22T03:30:00+00:00");
    assert_eq!(
        BrokerName::Zerodha.next_expiry_at(now),
        next_ist_run(now, 6, 0)
    );
    assert_eq!(
        BrokerName::Zerodha.next_expiry_at(now).to_rfc3339(),
        "2026-10-23T00:30:00+00:00"
    );
    assert_eq!(
        BrokerName::Upstox.next_expiry_at(now).to_rfc3339(),
        "2026-10-22T22:00:00+00:00"
    );
    assert_eq!(
        BrokerName::AngelOne.next_expiry_at(now).to_rfc3339(),
        "2026-10-22T23:30:00+00:00"
    );
}

#[tokio::test]
async fn session_manager_clamps_optimistic_expiry_to_broker_anchor() {
    let store = Arc::new(MemoryCredentialStore::new());
    store
        .save(&BrokerCredentials {
            broker: "zerodha".into(),
            ..Default::default()
        })
        .await
        .unwrap();

    let now = ts("2026-10-22T03:30:00+00:00"); // 09:00 IST
    let flow = Arc::new(SlowCountingFlow {
        broker: "zerodha",
        calls: AtomicUsize::new(0),
        delay: std::time::Duration::ZERO,
        ttl_hours: 48,
    });
    let mgr = SessionManager::new(store, Arc::new(TokenCache::new()))
        .with_flow(BrokerName::Zerodha, flow);

    let tokens = mgr.session(BrokerName::Zerodha, now).await.unwrap();
    // 06:00 IST next day == 2026-10-23T00:30:00Z, even though flow returned +48h.
    assert_eq!(tokens.expires_at, ts("2026-10-23T00:30:00+00:00"));
}

#[tokio::test]
async fn session_token_provider_deduplicates_concurrent_logins_and_refreshes() {
    let store = Arc::new(MemoryCredentialStore::new());
    store
        .save(&BrokerCredentials {
            broker: "zerodha".into(),
            ..Default::default()
        })
        .await
        .unwrap();

    let flow = Arc::new(SlowCountingFlow {
        broker: "zerodha",
        calls: AtomicUsize::new(0),
        delay: std::time::Duration::from_millis(25),
        ttl_hours: 12,
    });
    let mgr = Arc::new(
        SessionManager::new(store, Arc::new(TokenCache::new()))
            .with_flow(BrokerName::Zerodha, flow.clone()),
    );
    let now_ref = Arc::new(std::sync::Mutex::new(ts("2026-10-22T03:30:00+00:00")));
    let clock: ClockFn = {
        let now_ref = now_ref.clone();
        Arc::new(move || *now_ref.lock().unwrap())
    };

    let provider = Arc::new(SessionTokenProvider::with_clock(
        BrokerName::Zerodha,
        mgr,
        clock,
    ));

    // 16 concurrent callers on cold cache -> exactly ONE login.
    let mut handles = Vec::new();
    for _ in 0..16 {
        let p = provider.clone();
        handles.push(tokio::spawn(async move {
            p.current()
                .await
                .unwrap()
                .access_token
                .expose_secret()
                .to_string()
        }));
    }
    for h in handles {
        assert_eq!(h.await.unwrap(), "zerodha-tok-1");
    }
    assert_eq!(flow.calls.load(Ordering::SeqCst), 1);

    // 16 concurrent retry-after-401 callers seeing stale `zerodha-tok-1` -> ONE refresh.
    let mut refresh_handles = Vec::new();
    for _ in 0..16 {
        let p = provider.clone();
        refresh_handles.push(tokio::spawn(async move {
            p.refresh_after_auth_failure("zerodha-tok-1")
                .await
                .unwrap()
                .access_token
                .expose_secret()
                .to_string()
        }));
    }
    for h in refresh_handles {
        assert_eq!(h.await.unwrap(), "zerodha-tok-2");
    }
    assert_eq!(flow.calls.load(Ordering::SeqCst), 2);

    // Explicit invalidate + force_refresh rotates again.
    provider.invalidate().await;
    let rotated = provider.force_refresh().await.unwrap();
    assert_eq!(rotated.access_token.expose_secret(), "zerodha-tok-3");
    assert_eq!(flow.calls.load(Ordering::SeqCst), 3);

    // Static provider never silently re-mints on force_refresh.
    let static_p = StaticTokenProvider::new("static-secret");
    assert_eq!(
        static_p
            .current()
            .await
            .unwrap()
            .access_token
            .expose_secret(),
        "static-secret"
    );
    assert!(static_p.force_refresh().await.is_err());
}
