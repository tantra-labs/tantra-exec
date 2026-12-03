//! FileCredentialStore (mounted-secret layout) behavior.

use std::path::{Path, PathBuf};
use tantra_exec_auth::credentials::{BrokerName, CredentialStore, FileCredentialStore};
use tantra_exec_auth::error::AuthError;

fn temp_root() -> PathBuf {
    let d = std::env::temp_dir().join(format!("tantra-exec-auth-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(d.join("zerodha")).unwrap();
    d
}

fn put(root: &Path, field: &str, value: &str, _mode: u32) {
    let p = root.join("zerodha").join(field);
    std::fs::write(&p, value).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(_mode)).unwrap();
    }
}

#[tokio::test]
async fn loads_broker_directory() {
    let root = temp_root();
    put(&root, "api_key", "kite-key\n", 0o600);
    put(&root, "api_secret", "kite-secret\r\n", 0o440);
    put(&root, "user_id", "ZQ1", 0o600);
    let store = FileCredentialStore::new(&root);
    let c = store.load(BrokerName::Zerodha).await.unwrap().unwrap();
    assert_eq!(c.api_key, "kite-key");
    assert_eq!(c.api_secret.expose_secret(), "kite-secret");
    assert_eq!(c.user_id, "ZQ1");
    assert!(c.tpin.is_empty());
    std::fs::remove_dir_all(&root).unwrap();
}

#[tokio::test]
async fn missing_api_key_is_none() {
    let root = temp_root();
    let store = FileCredentialStore::new(&root);
    assert!(store.load(BrokerName::Zerodha).await.unwrap().is_none());
    assert!(store.load(BrokerName::Upstox).await.unwrap().is_none());
    std::fs::remove_dir_all(&root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn world_readable_secret_is_rejected() {
    let root = temp_root();
    put(&root, "api_key", "k", 0o600);
    put(&root, "api_secret", "s", 0o644);
    let err = FileCredentialStore::new(&root)
        .load(BrokerName::Zerodha)
        .await
        .unwrap_err();
    assert!(matches!(err, AuthError::Config(_)));
    std::fs::remove_dir_all(&root).unwrap();
}

#[tokio::test]
async fn save_and_delete_are_read_only() {
    let root = temp_root();
    let store = FileCredentialStore::new(&root);
    assert!(matches!(
        store.delete(BrokerName::Zerodha).await.unwrap_err(),
        AuthError::Config(_)
    ));
    let creds = tantra_exec_auth::BrokerCredentials::default();
    assert!(matches!(
        store.save(&creds).await.unwrap_err(),
        AuthError::Config(_)
    ));
    std::fs::remove_dir_all(&root).unwrap();
}
