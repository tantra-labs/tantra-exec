//! TDD tests for Gap 0016: `VaultCredentialStore` (feature = `vault`).

#![cfg(feature = "vault")]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tantra_core::SecretString;
use tantra_exec_auth::credentials::{BrokerName, CredentialStore};
use tantra_exec_auth::error::AuthError;
use tantra_exec_auth::{VaultAuth, VaultConfig, VaultCredentialStore};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

async fn spawn_stub<F>(handler: F) -> String
where
    F: Fn(String, usize) -> (u16, String, Duration) + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handler = Arc::new(handler);
    let seq = Arc::new(AtomicUsize::new(0));

    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let h = handler.clone();
            let n = seq.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let read = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..read]).to_string();
                let (status, body, delay) = h(req, n);
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                let reason = match status {
                    200 => "OK",
                    403 => "Forbidden",
                    404 => "Not Found",
                    _ => "Error",
                };
                let resp = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });

    format!("http://{addr}")
}

#[tokio::test]
async fn vault_kv2_reads_credentials_and_k8s_login_with_renewal() {
    let dir = std::env::temp_dir().join(format!("tantra-vault-jwt-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let jwt_path = dir.join("token");
    std::fs::write(&jwt_path, "k8s-sa-jwt-xyz").unwrap();

    let login_calls = Arc::new(AtomicUsize::new(0));
    let login_calls_ref = login_calls.clone();

    let url = spawn_stub(move |req, _| {
        let first_line = req.lines().next().unwrap_or("");
        if first_line.starts_with("POST /v1/auth/kubernetes/login ") {
            login_calls_ref.fetch_add(1, Ordering::SeqCst);
            assert!(req.contains("\"role\":\"tantra-exec\""));
            assert!(req.contains("\"jwt\":\"k8s-sa-jwt-xyz\""));
            return (
                200,
                r#"{"auth":{"client_token":"hvs.k8s-token-1","lease_duration":3600}}"#.into(),
                Duration::ZERO,
            );
        }
        if first_line.starts_with("GET /v1/secret/data/tantra/zerodha ") {
            assert!(req.to_ascii_lowercase().contains("x-vault-token: hvs.k8s-token-1"));
            return (
                200,
                r#"{"data":{"data":{"api_key":"v-key","api_secret":"v-sec","user_id":"VU1","password":"v-pw","totp_seed":"GEZDGNBVGY3TQOJQ","tpin":"112233","redirect_uri":"https://cb"}}}"#.into(),
                Duration::ZERO,
            );
        }
        if first_line.starts_with("POST /v1/auth/token/renew-self ") {
            return (
                200,
                r#"{"auth":{"client_token":"hvs.k8s-token-1","lease_duration":7200}}"#.into(),
                Duration::ZERO,
            );
        }
        (404, "{}".into(), Duration::ZERO)
    })
    .await;

    let store =
        VaultCredentialStore::new(VaultConfig::kubernetes(url, "tantra-exec", &jwt_path)).unwrap();

    let creds = store
        .load(BrokerName::Zerodha)
        .await
        .unwrap()
        .expect("vault entry present");
    assert_eq!(creds.api_key, "v-key");
    assert_eq!(creds.api_secret.expose_secret(), "v-sec");
    assert_eq!(creds.totp_seed.expose_secret(), "GEZDGNBVGY3TQOJQ");
    assert_eq!(creds.tpin.expose_secret(), "112233");

    // Second read reuses cached Vault client token (no second k8s login).
    store.load(BrokerName::Zerodha).await.unwrap().unwrap();
    assert_eq!(login_calls.load(Ordering::SeqCst), 1);

    // Missing broker returns Ok(None) on 404.
    assert!(store.load(BrokerName::Upstox).await.unwrap().is_none());

    // Explicit renewal works without leaking token in Debug.
    store.renew_token().await.unwrap();
    let dbg = format!("{store:?}");
    assert!(!dbg.contains("hvs.k8s-token-1"));

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn vault_403_never_leaks_body_and_timeout_is_network_error() {
    let secret_body = r#"{"errors":["permission denied: SUPER_SECRET_DIAGNOSTIC"]}"#;
    let url = spawn_stub(move |_, n| {
        if n == 0 {
            (403, secret_body.to_string(), Duration::ZERO)
        } else {
            (200, "{}".into(), Duration::from_millis(300))
        }
    })
    .await;

    let mut cfg = VaultConfig::token(url, SecretString::new("hvs.bad"));
    assert!(matches!(cfg.auth, VaultAuth::Token(_)));
    cfg.timeout = Duration::from_millis(75);
    let store = VaultCredentialStore::new(cfg).unwrap();

    let err = store.load(BrokerName::Zerodha).await.unwrap_err();
    assert!(!err.to_string().contains("SUPER_SECRET_DIAGNOSTIC"));
    assert!(matches!(err, AuthError::Config(_)));

    let err_timeout = store.load(BrokerName::Zerodha).await.unwrap_err();
    assert!(matches!(err_timeout, AuthError::Network(_)));
}
