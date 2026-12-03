//! Secret-redaction contracts (tantra-exec gap 0007).

use chrono::{TimeZone, Utc};
use static_assertions::assert_not_impl_any;
use tantra_exec_auth::{
    BrokerCredentials, CredentialStore, MemoryCredentialStore, SessionTokens, Totp,
};

assert_not_impl_any!(BrokerCredentials: serde::Serialize);
assert_not_impl_any!(SessionTokens: serde::Serialize);

fn creds() -> BrokerCredentials {
    BrokerCredentials {
        broker: "zerodha".into(),
        api_key: "pubkey".into(),
        api_secret: "SECRET-api-9f1".into(),
        user_id: "AB1234".into(),
        password: "SECRET-pass-7c2".into(),
        totp_seed: "GEZDGNBVGY3TQOJQ".into(),
        tpin: "SECRET-tpin-5d3".into(),
        redirect_uri: String::new(),
    }
}

#[test]
fn broker_credentials_debug_is_redacted() {
    let out = format!("{:?}", creds());
    for leak in [
        "SECRET-api-9f1",
        "SECRET-pass-7c2",
        "GEZDGNBVGY3TQOJQ",
        "SECRET-tpin-5d3",
    ] {
        assert!(!out.contains(leak), "leaked {leak}: {out}");
    }
    assert!(out.contains("[REDACTED]"));
    assert!(out.contains("AB1234"));
}

#[test]
fn session_tokens_debug_is_redacted() {
    let t = SessionTokens {
        access_token: "SECRET-access-1".into(),
        refresh_token: Some("SECRET-refresh-2".into()),
        feed_token: Some("SECRET-feed-3".into()),
        issued_at: Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
        expires_at: Utc.with_ymd_and_hms(2026, 1, 2, 0, 0, 0).unwrap(),
    };
    let out = format!("{t:?}");
    for leak in ["SECRET-access-1", "SECRET-refresh-2", "SECRET-feed-3"] {
        assert!(!out.contains(leak), "leaked {leak}: {out}");
    }
    assert!(out.contains("[REDACTED]"));
}

#[test]
fn totp_debug_is_redacted() {
    let totp = Totp::from_base32("GEZDGNBVGY3TQOJQ").unwrap();
    let out = format!("{totp:?}");
    assert!(out.contains("[REDACTED]"));
    assert!(!out.contains("GEZDGNBVGY3TQOJQ"));
    // Raw key bytes of "1234567890" must not appear either.
    assert!(!out.contains("49, 50, 51"));
}

#[tokio::test]
async fn memory_store_debug_is_redacted() {
    let store = MemoryCredentialStore::new();
    store.save(&creds()).await.unwrap();
    let out = format!("{store:?}");
    assert!(!out.contains("SECRET-api-9f1"));
    assert!(!out.contains("GEZDGNBVGY3TQOJQ"));
}
