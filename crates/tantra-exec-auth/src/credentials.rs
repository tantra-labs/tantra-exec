//! Broker credentials and secure storage backends.
//!
//! Secrets are sourced from (in order of security):
//! 1. The native OS keyring via `keyring-rs` (feature `keyring`)
//! 2. Environment variables (`TANTRA_{BROKER}_{FIELD}`, optionally `..._FILE`)
//!    for headless servers; legacy `HONBA_*` names are a deprecated alias
//! 3. A read-only mounted-secret directory ([`FileCredentialStore`])
//! 4. An in-process memory store for deterministic tests

use crate::error::AuthError;
use serde::{Deserialize, Serialize};
use std::str::FromStr;
use tantra_core::SecretString;
use tokio::sync::Mutex as AsyncMutex;

/// Supported brokers with dedicated headless login flows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum BrokerName {
    /// Zerodha Kite Connect v3
    Zerodha,
    /// Upstox v2 OAuth2
    Upstox,
    /// Angel One SmartAPI 2.0
    AngelOne,
}

impl BrokerName {
    /// Documented daily IST session expiry anchor `(hour_ist, minute_ist)`:
    /// - Zerodha: 06:00 IST
    /// - Upstox: 03:30 IST
    /// - Angel One: 05:00 IST
    pub const fn expiry_anchor_ist(self) -> (u32, u32) {
        match self {
            Self::Zerodha => (6, 0),
            Self::Upstox => (3, 30),
            Self::AngelOne => (5, 0),
        }
    }

    /// Next UTC expiration timestamp matching this broker's IST daily anchor strictly after `now`.
    pub fn next_expiry_at(
        self,
        now: chrono::DateTime<chrono::Utc>,
    ) -> chrono::DateTime<chrono::Utc> {
        let (h, m) = self.expiry_anchor_ist();
        crate::tokens::next_ist_run(now, h, m)
    }

    /// Clamp a login-reported `expires_at` so a session never outlives the
    /// broker's documented daily IST expiry anchor.
    pub fn clamp_expiry(
        self,
        now: chrono::DateTime<chrono::Utc>,
        expires_at: chrono::DateTime<chrono::Utc>,
    ) -> chrono::DateTime<chrono::Utc> {
        expires_at.min(self.next_expiry_at(now))
    }

    /// Canonical adapter identifier ("zerodha", "upstox", "angelone").
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Zerodha => "zerodha",
            Self::Upstox => "upstox",
            Self::AngelOne => "angelone",
        }
    }

    /// Environment variable prefix, e.g. `TANTRA_ZERODHA_API_KEY`.
    fn env_prefix(self) -> String {
        format!("TANTRA_{}", self.as_str().to_uppercase())
    }

    /// Deprecated legacy prefix, e.g. `HONBA_ZERODHA_API_KEY`.
    fn legacy_env_prefix(self) -> String {
        format!("HONBA_{}", self.as_str().to_uppercase())
    }
}

impl FromStr for BrokerName {
    type Err = AuthError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "zerodha" | "kite" => Ok(Self::Zerodha),
            "upstox" => Ok(Self::Upstox),
            "angelone" | "angel" | "smartapi" => Ok(Self::AngelOne),
            other => Err(AuthError::Config(format!(
                "unknown broker name '{other}' (expected zerodha | upstox | angelone)"
            ))),
        }
    }
}

/// Broker login credentials for headless session bootstrap.
///
/// Secret fields are [`SecretString`]: redacted in `Debug`, zeroized on drop.
/// The struct deliberately does NOT implement `Serialize`; the single
/// deliberate exposure boundary is [`BrokerCredentials::to_storage_json`].
#[derive(Clone, Default, PartialEq, Eq, Deserialize)]
pub struct BrokerCredentials {
    /// Broker adapter name
    pub broker: String,
    /// API key (public app identifier)
    pub api_key: String,
    /// API secret (used for login checksums / token exchange)
    pub api_secret: SecretString,
    /// User/client id (Zerodha: "AB1234", Angel One: client code)
    pub user_id: String,
    /// Login password (broker web password)
    #[serde(default)]
    pub password: SecretString,
    /// Base32 TOTP seed for RFC 6238 codes
    #[serde(default)]
    pub totp_seed: SecretString,
    /// CDSL eDIS TPIN (delivery authorization)
    #[serde(default)]
    pub tpin: SecretString,
    /// OAuth2 redirect URI (Upstox)
    #[serde(default)]
    pub redirect_uri: String,
}

impl std::fmt::Debug for BrokerCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BrokerCredentials")
            .field("broker", &self.broker)
            .field("api_key", &self.api_key)
            .field("api_secret", &"[REDACTED]")
            .field("user_id", &self.user_id)
            .field("password", &"[REDACTED]")
            .field("totp_seed", &"[REDACTED]")
            .field("tpin", &"[REDACTED]")
            .field("redirect_uri", &self.redirect_uri)
            .finish()
    }
}

#[cfg(feature = "keyring")]
#[derive(Serialize)]
struct StoredCredentials<'a> {
    broker: &'a str,
    api_key: &'a str,
    api_secret: &'a str,
    user_id: &'a str,
    #[serde(skip_serializing_if = "str::is_empty")]
    password: &'a str,
    #[serde(skip_serializing_if = "str::is_empty")]
    totp_seed: &'a str,
    #[serde(skip_serializing_if = "str::is_empty")]
    tpin: &'a str,
    #[serde(skip_serializing_if = "str::is_empty")]
    redirect_uri: &'a str,
}

impl BrokerCredentials {
    /// A 6-digit TOTP for the standard broker authenticator configuration.
    pub fn totp_code_at(&self, unix_seconds: u64) -> Result<String, AuthError> {
        let totp = crate::totp::Totp::from_base32(self.totp_seed.expose_secret())?;
        Ok(totp.code_at(unix_seconds))
    }

    /// Serialize secrets in the clear for the OS keyring. This is the one
    /// deliberate exposure boundary; the output must go straight to the keyring.
    #[cfg(feature = "keyring")]
    fn to_storage_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(&StoredCredentials {
            broker: &self.broker,
            api_key: &self.api_key,
            api_secret: self.api_secret.expose_secret(),
            user_id: &self.user_id,
            password: self.password.expose_secret(),
            totp_seed: self.totp_seed.expose_secret(),
            tpin: self.tpin.expose_secret(),
            redirect_uri: &self.redirect_uri,
        })
    }
}

/// Pluggable credential storage.
///
/// Implementations must never log or serialize secrets outside their dedicated
/// storage boundaries. `save` on read-only stores returns [`AuthError::Config`].
#[async_trait::async_trait]
pub trait CredentialStore: Send + Sync {
    /// Load stored credentials; `Ok(None)` when nothing is stored.
    async fn load(&self, broker: BrokerName) -> Result<Option<BrokerCredentials>, AuthError>;

    /// Persist credentials (overwrites existing entry).
    async fn save(&self, creds: &BrokerCredentials) -> Result<(), AuthError>;

    /// Remove stored credentials.
    async fn delete(&self, broker: BrokerName) -> Result<(), AuthError>;
}

/// Environment-variable backed credential store.
///
/// Per field the precedence is `TANTRA_{BROKER}_{FIELD}_FILE` (path to a file
/// holding the value) > `TANTRA_{BROKER}_{FIELD}` > legacy
/// `HONBA_{BROKER}_{FIELD}` (deprecated alias, logs a warning).
/// Fields: `API_KEY`, `API_SECRET`, `USER_ID`, `PASSWORD`, `TOTP_SEED`,
/// `TPIN`, `REDIRECT_URI`.
#[derive(Debug, Clone, Copy, Default)]
pub struct EnvCredentialStore;

impl EnvCredentialStore {
    async fn read_field(broker: BrokerName, field: &str) -> Result<Option<String>, AuthError> {
        let prefix = broker.env_prefix();
        let file_var = format!("{prefix}_{field}_FILE");
        if let Some(path) = std::env::var(&file_var)
            .ok()
            .filter(|v| !v.trim().is_empty())
        {
            let raw = tokio::fs::read_to_string(&path).await.map_err(|e| {
                AuthError::Config(format!(
                    "cannot read file named by {file_var}: {}",
                    e.kind()
                ))
            })?;
            let v = raw.trim_end().to_string();
            return Ok((!v.trim().is_empty()).then_some(v));
        }
        let var = format!("{prefix}_{field}");
        if let Some(v) = std::env::var(&var).ok().filter(|v| !v.trim().is_empty()) {
            return Ok(Some(v));
        }
        let legacy = format!("{}_{field}", broker.legacy_env_prefix());
        if let Some(v) = std::env::var(&legacy).ok().filter(|v| !v.trim().is_empty()) {
            tracing::warn!(var = %legacy, "deprecated HONBA_* credential variable; rename to TANTRA_*");
            return Ok(Some(v));
        }
        Ok(None)
    }
}

#[async_trait::async_trait]
impl CredentialStore for EnvCredentialStore {
    async fn load(&self, broker: BrokerName) -> Result<Option<BrokerCredentials>, AuthError> {
        let Some(api_key) = Self::read_field(broker, "API_KEY").await? else {
            // Nothing configured for this broker at all.
            return Ok(None);
        };
        Ok(Some(BrokerCredentials {
            broker: broker.as_str().to_string(),
            api_key,
            api_secret: SecretString::new(
                Self::read_field(broker, "API_SECRET")
                    .await?
                    .unwrap_or_default(),
            ),
            user_id: Self::read_field(broker, "USER_ID")
                .await?
                .unwrap_or_default(),
            password: SecretString::new(
                Self::read_field(broker, "PASSWORD")
                    .await?
                    .unwrap_or_default(),
            ),
            totp_seed: SecretString::new(
                Self::read_field(broker, "TOTP_SEED")
                    .await?
                    .unwrap_or_default(),
            ),
            tpin: SecretString::new(Self::read_field(broker, "TPIN").await?.unwrap_or_default()),
            redirect_uri: Self::read_field(broker, "REDIRECT_URI")
                .await?
                .unwrap_or_default(),
        }))
    }

    /// Env stores are read-only: set environment variables instead.
    async fn save(&self, _creds: &BrokerCredentials) -> Result<(), AuthError> {
        Err(AuthError::Config(
            "env credential store is read-only; export TANTRA_* variables instead".into(),
        ))
    }

    /// Env stores are read-only.
    async fn delete(&self, _broker: BrokerName) -> Result<(), AuthError> {
        Err(AuthError::Config(
            "env credential store is read-only; unset TANTRA_* variables instead".into(),
        ))
    }
}

/// Read-only credential store over a mounted-secret directory
/// (Kubernetes secret volume layout): `<root>/<broker>/<field>` with
/// lowercase field names `api_key`, `api_secret`, `user_id`, `password`,
/// `totp_seed`, `tpin`, `redirect_uri`.
///
/// On unix, a secret file with any world permission bit (`mode & 0o007`) is
/// rejected. Group-readable files (k8s `defaultMode` 0440) are accepted.
#[derive(Debug, Clone)]
pub struct FileCredentialStore {
    root: std::path::PathBuf,
}

impl FileCredentialStore {
    /// Store rooted at `root`.
    pub fn new(root: impl Into<std::path::PathBuf>) -> Self {
        Self { root: root.into() }
    }

    async fn read_field(
        &self,
        broker: BrokerName,
        field: &str,
    ) -> Result<Option<String>, AuthError> {
        let path = self.root.join(broker.as_str()).join(field);
        let meta = match tokio::fs::metadata(&path).await {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => {
                return Err(AuthError::Config(format!(
                    "cannot stat credential file {}: {}",
                    path.display(),
                    e.kind()
                )));
            }
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if meta.permissions().mode() & 0o007 != 0 {
                return Err(AuthError::Config(format!(
                    "credential file {} is world-accessible; chmod o-rwx",
                    path.display()
                )));
            }
        }
        #[cfg(not(unix))]
        let _ = meta;
        let raw = tokio::fs::read_to_string(&path).await.map_err(|e| {
            AuthError::Config(format!(
                "cannot read credential file {}: {}",
                path.display(),
                e.kind()
            ))
        })?;
        let v = raw.trim_end().to_string();
        Ok((!v.trim().is_empty()).then_some(v))
    }
}

#[async_trait::async_trait]
impl CredentialStore for FileCredentialStore {
    async fn load(&self, broker: BrokerName) -> Result<Option<BrokerCredentials>, AuthError> {
        let Some(api_key) = self.read_field(broker, "api_key").await? else {
            return Ok(None);
        };
        Ok(Some(BrokerCredentials {
            broker: broker.as_str().to_string(),
            api_key,
            api_secret: SecretString::new(
                self.read_field(broker, "api_secret")
                    .await?
                    .unwrap_or_default(),
            ),
            user_id: self
                .read_field(broker, "user_id")
                .await?
                .unwrap_or_default(),
            password: SecretString::new(
                self.read_field(broker, "password")
                    .await?
                    .unwrap_or_default(),
            ),
            totp_seed: SecretString::new(
                self.read_field(broker, "totp_seed")
                    .await?
                    .unwrap_or_default(),
            ),
            tpin: SecretString::new(self.read_field(broker, "tpin").await?.unwrap_or_default()),
            redirect_uri: self
                .read_field(broker, "redirect_uri")
                .await?
                .unwrap_or_default(),
        }))
    }

    async fn save(&self, _creds: &BrokerCredentials) -> Result<(), AuthError> {
        Err(AuthError::Config(
            "file credential store is read-only; provision the secret volume instead".into(),
        ))
    }

    async fn delete(&self, _broker: BrokerName) -> Result<(), AuthError> {
        Err(AuthError::Config(
            "file credential store is read-only; remove the secret volume entry instead".into(),
        ))
    }
}

/// In-process memory store for deterministic tests and simulated sessions.
#[derive(Debug, Default)]
pub struct MemoryCredentialStore {
    entries: AsyncMutex<std::collections::HashMap<String, BrokerCredentials>>,
}

impl MemoryCredentialStore {
    /// Empty store.
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait::async_trait]
impl CredentialStore for MemoryCredentialStore {
    async fn load(&self, broker: BrokerName) -> Result<Option<BrokerCredentials>, AuthError> {
        let entries = self.entries.lock().await;
        Ok(entries.get(broker.as_str()).cloned())
    }

    async fn save(&self, creds: &BrokerCredentials) -> Result<(), AuthError> {
        let broker = BrokerName::from_str(&creds.broker)?;
        let mut entries = self.entries.lock().await;
        entries.insert(broker.as_str().to_string(), creds.clone());
        Ok(())
    }

    async fn delete(&self, broker: BrokerName) -> Result<(), AuthError> {
        let mut entries = self.entries.lock().await;
        entries.remove(broker.as_str());
        Ok(())
    }
}

/// Native OS keyring credentials (macOS Keychain / Windows Credential Manager /
/// Linux secret-service), enabled behind the `keyring` cargo feature.
#[cfg(feature = "keyring")]
#[derive(Debug, Clone)]
pub struct KeyringCredentialStore {
    service: String,
}

#[cfg(feature = "keyring")]
impl KeyringCredentialStore {
    /// Store under service `tantra-exec-auth` / account `{broker}`.
    pub fn new() -> Self {
        Self {
            service: "tantra-exec-auth".to_string(),
        }
    }

    fn entry(&self, broker: BrokerName) -> Result<keyring::Entry, AuthError> {
        keyring::Entry::new(&self.service, broker.as_str())
            .map_err(|e| AuthError::Keyring(e.to_string()))
    }
}

#[cfg(feature = "keyring")]
impl Default for KeyringCredentialStore {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(feature = "keyring")]
#[async_trait::async_trait]
impl CredentialStore for KeyringCredentialStore {
    async fn load(&self, broker: BrokerName) -> Result<Option<BrokerCredentials>, AuthError> {
        let entry = self.entry(broker)?;
        match entry.get_password() {
            Ok(json) => serde_json::from_str(&json)
                .map(Some)
                .map_err(|e| AuthError::Keyring(format!("stored credential parse error: {e}"))),
            Err(keyring::Error::NoEntry) => Ok(None),
            Err(e) => Err(AuthError::Keyring(e.to_string())),
        }
    }

    async fn save(&self, creds: &BrokerCredentials) -> Result<(), AuthError> {
        let broker = BrokerName::from_str(&creds.broker)?;
        let json = creds
            .to_storage_json()
            .map_err(|e| AuthError::Keyring(format!("credential serialize error: {e}")))?;
        self.entry(broker)?
            .set_password(&json)
            .map_err(|e| AuthError::Keyring(e.to_string()))
    }

    async fn delete(&self, broker: BrokerName) -> Result<(), AuthError> {
        let entry = self.entry(broker)?;
        match entry.delete_credential() {
            Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
            Err(e) => Err(AuthError::Keyring(e.to_string())),
        }
    }
}
