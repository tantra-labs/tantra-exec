//! SessionStore backends and SessionManager persistence wiring.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use chrono::{DateTime, Duration, TimeZone, Utc};
use tantra_core::SecretString;
use tantra_exec_auth::CredentialStore;
use tantra_exec_auth::{
    AuthError, BrokerCredentials, BrokerName, EncryptedFileSessionStore, LoginFlow,
    MemoryCredentialStore, MemorySessionStore, SessionKey, SessionManager, SessionStore,
    SessionTokens, TokenCache,
};

fn temp_dir() -> PathBuf {
    std::env::temp_dir().join(format!("tantra-exec-auth-{}", uuid::Uuid::new_v4()))
}

fn now() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 3, 4, 0, 0).unwrap()
}

fn tokens(access: &str) -> SessionTokens {
    SessionTokens {
        access_token: SecretString::new(access),
        refresh_token: Some(SecretString::new("refresh-xyz")),
        feed_token: None,
        issued_at: now(),
        expires_at: now() + Duration::hours(8),
    }
}

fn key(b: u8) -> SessionKey {
    SessionKey::from_bytes([b; 32])
}

#[tokio::test]
async fn memory_round_trip() {
    let s = MemorySessionStore::new();
    assert!(s.load(BrokerName::Zerodha).await.unwrap().is_none());
    s.save(BrokerName::Zerodha, &tokens("a")).await.unwrap();
    assert_eq!(
        s.load(BrokerName::Zerodha).await.unwrap().unwrap(),
        tokens("a")
    );
    s.clear(BrokerName::Zerodha).await.unwrap();
    assert!(s.load(BrokerName::Zerodha).await.unwrap().is_none());
}

#[tokio::test]
async fn encrypted_round_trip_and_no_plaintext() {
    let dir = temp_dir();
    let s = EncryptedFileSessionStore::new(&dir, key(7));
    s.save(BrokerName::Upstox, &tokens("access-plain-123"))
        .await
        .unwrap();
    let back = s.load(BrokerName::Upstox).await.unwrap().unwrap();
    assert_eq!(back.access_token.expose_secret(), "access-plain-123");
    assert_eq!(back.refresh_token.unwrap().expose_secret(), "refresh-xyz");
    assert_eq!(back.expires_at, now() + Duration::hours(8));
    let bytes = std::fs::read(dir.join("upstox.session")).unwrap();
    assert!(!bytes.windows(16).any(|w| w == b"access-plain-123"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(dir.join("upstox.session"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    s.clear(BrokerName::Upstox).await.unwrap();
    s.clear(BrokerName::Upstox).await.unwrap();
    assert!(s.load(BrokerName::Upstox).await.unwrap().is_none());
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn wrong_key_and_tampering_fail_authentication() {
    let dir = temp_dir();
    let s = EncryptedFileSessionStore::new(&dir, key(1));
    s.save(BrokerName::Zerodha, &tokens("t")).await.unwrap();
    let wrong = EncryptedFileSessionStore::new(&dir, key(2));
    assert!(matches!(
        wrong.load(BrokerName::Zerodha).await.unwrap_err(),
        AuthError::Crypto(_)
    ));
    let path = dir.join("zerodha.session");
    let mut bytes = std::fs::read(&path).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0x01;
    std::fs::write(&path, bytes).unwrap();
    assert!(matches!(
        s.load(BrokerName::Zerodha).await.unwrap_err(),
        AuthError::Crypto(_)
    ));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn session_file_cannot_be_replayed_for_another_broker() {
    let dir = temp_dir();
    let s = EncryptedFileSessionStore::new(&dir, key(1));
    s.save(BrokerName::Zerodha, &tokens("kite-token"))
        .await
        .unwrap();
    std::fs::copy(dir.join("zerodha.session"), dir.join("upstox.session")).unwrap();
    assert!(matches!(
        s.load(BrokerName::Upstox).await.unwrap_err(),
        AuthError::Crypto(_)
    ));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn session_key_debug_redacted_and_hex_validated() {
    let k = SessionKey::from_hex(&"ab".repeat(32)).unwrap();
    assert!(!format!("{k:?}").contains("ab"));
    assert!(format!("{k:?}").contains("REDACTED"));
    assert!(SessionKey::from_hex("abcd").is_err());
    assert!(SessionKey::from_hex(&"zz".repeat(32)).is_err());
}

struct CountingFlow {
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl LoginFlow for CountingFlow {
    fn broker(&self) -> &str {
        "zerodha"
    }
    async fn login(
        &self,
        _creds: &BrokerCredentials,
        now: DateTime<Utc>,
    ) -> Result<SessionTokens, AuthError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(SessionTokens {
            access_token: SecretString::new("fresh"),
            refresh_token: None,
            feed_token: None,
            issued_at: now,
            expires_at: now + Duration::hours(8),
        })
    }
}

async fn manager(sessions: Arc<MemorySessionStore>, flow: Arc<CountingFlow>) -> SessionManager {
    let creds = Arc::new(MemoryCredentialStore::new());
    creds
        .save(&BrokerCredentials {
            broker: "zerodha".into(),
            api_key: "k".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    SessionManager::new(creds, Arc::new(TokenCache::new()))
        .with_flow(BrokerName::Zerodha, flow)
        .with_session_store(sessions)
}

#[tokio::test]
async fn manager_reuses_persisted_session_without_login() {
    let sessions = Arc::new(MemorySessionStore::new());
    sessions
        .save(BrokerName::Zerodha, &tokens("persisted"))
        .await
        .unwrap();
    let flow = Arc::new(CountingFlow {
        calls: AtomicUsize::new(0),
    });
    let m = manager(sessions, flow.clone()).await;
    let t = m.session(BrokerName::Zerodha, now()).await.unwrap();
    assert_eq!(t.access_token.expose_secret(), "persisted");
    assert_eq!(flow.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn manager_persists_fresh_login_and_force_refresh_clears() {
    let sessions = Arc::new(MemorySessionStore::new());
    let flow = Arc::new(CountingFlow {
        calls: AtomicUsize::new(0),
    });
    let m = manager(sessions.clone(), flow.clone()).await;
    m.session(BrokerName::Zerodha, now()).await.unwrap();
    assert_eq!(flow.calls.load(Ordering::SeqCst), 1);
    let saved = sessions.load(BrokerName::Zerodha).await.unwrap().unwrap();
    assert_eq!(saved.access_token.expose_secret(), "fresh");
    m.force_refresh(BrokerName::Zerodha, now()).await.unwrap();
    assert_eq!(flow.calls.load(Ordering::SeqCst), 2);
}
