//! HashiCorp Vault KV v2 credential store (`feature = "vault"`).
//!
//! Reads `v1/{mount}/data/{prefix}/{broker}` using `reqwest` with explicit
//! timeouts and TLS verification enabled. Supports both static Vault tokens
//! and Kubernetes service-account JWT authentication with automatic renewal.
//! HTTP response bodies are never logged.

use std::path::PathBuf;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde::Deserialize;
use tantra_core::SecretString;
use tokio::sync::Mutex;

use crate::credentials::{BrokerCredentials, BrokerName, CredentialStore};
use crate::error::AuthError;

/// Authentication mode for [`VaultCredentialStore`].
#[derive(Clone)]
pub enum VaultAuth {
    /// Pre-provisioned Vault token (`X-Vault-Token`).
    Token(SecretString),
    /// Kubernetes service-account JWT exchange against `/v1/auth/{mount_path}/login`.
    Kubernetes {
        /// Vault Kubernetes auth role name.
        role: String,
        /// Path to the mounted service-account JWT file.
        jwt_path: PathBuf,
        /// Vault auth mount path (default `"kubernetes"`).
        mount_path: String,
    },
}

impl std::fmt::Debug for VaultAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Token(_) => f.debug_tuple("Token").field(&"[REDACTED]").finish(),
            Self::Kubernetes {
                role,
                jwt_path,
                mount_path,
            } => f
                .debug_struct("Kubernetes")
                .field("role", role)
                .field("jwt_path", jwt_path)
                .field("mount_path", mount_path)
                .finish(),
        }
    }
}

/// Configuration for [`VaultCredentialStore`].
#[derive(Debug, Clone)]
pub struct VaultConfig {
    /// Base Vault URL (e.g. `https://vault.internal:8200`).
    pub address: String,
    /// KV v2 mount path (default `"secret"`).
    pub mount_path: String,
    /// Secret path prefix (default `"tantra"` -> `secret/data/tantra/{broker}`).
    pub secret_prefix: String,
    /// Vault authentication method.
    pub auth: VaultAuth,
    /// Per-request timeout.
    pub timeout: Duration,
}

impl VaultConfig {
    /// Configure static-token Vault access against KV v2 `secret/data/tantra/{broker}`.
    pub fn token(address: impl Into<String>, token: SecretString) -> Self {
        Self {
            address: address.into(),
            mount_path: "secret".into(),
            secret_prefix: "tantra".into(),
            auth: VaultAuth::Token(token),
            timeout: Duration::from_secs(5),
        }
    }

    /// Configure Kubernetes service-account JWT Vault access against KV v2
    /// `secret/data/tantra/{broker}`.
    pub fn kubernetes(
        address: impl Into<String>,
        role: impl Into<String>,
        jwt_path: impl Into<PathBuf>,
    ) -> Self {
        Self {
            address: address.into(),
            mount_path: "secret".into(),
            secret_prefix: "tantra".into(),
            auth: VaultAuth::Kubernetes {
                role: role.into(),
                jwt_path: jwt_path.into(),
                mount_path: "kubernetes".into(),
            },
            timeout: Duration::from_secs(5),
        }
    }
}

#[derive(Default)]
struct CachedVaultToken {
    token: Option<SecretString>,
    expires_at: Option<DateTime<Utc>>,
}

/// HashiCorp Vault KV v2 [`CredentialStore`].
pub struct VaultCredentialStore {
    cfg: VaultConfig,
    client: reqwest::Client,
    session: Mutex<CachedVaultToken>,
}

impl std::fmt::Debug for VaultCredentialStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VaultCredentialStore")
            .field("address", &self.cfg.address)
            .field("mount_path", &self.cfg.mount_path)
            .field("secret_prefix", &self.cfg.secret_prefix)
            .field("auth", &self.cfg.auth)
            .finish()
    }
}

#[derive(Deserialize)]
struct VaultAuthEnvelope {
    auth: Option<VaultAuthPayload>,
}

#[derive(Deserialize)]
struct VaultAuthPayload {
    client_token: String,
    #[serde(default)]
    lease_duration: Option<i64>,
}

#[derive(Deserialize)]
struct VaultKv2Envelope {
    data: Option<VaultKv2Outer>,
}

#[derive(Deserialize)]
struct VaultKv2Outer {
    data: Option<VaultSecretFields>,
}

#[derive(Deserialize)]
struct VaultSecretFields {
    #[serde(default)]
    api_key: String,
    #[serde(default)]
    api_secret: String,
    #[serde(default)]
    user_id: String,
    #[serde(default)]
    password: String,
    #[serde(default)]
    totp_seed: String,
    #[serde(default)]
    tpin: String,
    #[serde(default)]
    redirect_uri: String,
}

impl VaultCredentialStore {
    /// Construct a [`VaultCredentialStore`] with explicit timeouts and TLS verification.
    pub fn new(cfg: VaultConfig) -> Result<Self, AuthError> {
        Self::with_egress(cfg, &tantra_core::EgressConfig::default())
    }

    /// Construct a [`VaultCredentialStore`] enforcing the given [`tantra_core::EgressConfig`].
    pub fn with_egress(
        cfg: VaultConfig,
        egress: &tantra_core::EgressConfig,
    ) -> Result<Self, AuthError> {
        let client = crate::egress::build_http_client(egress, cfg.timeout)
            .map_err(|e| AuthError::Config(format!("failed to build Vault HTTP client: {e}")))?;

        Ok(Self {
            cfg,
            client,
            session: Mutex::new(CachedVaultToken::default()),
        })
    }

    fn base_url(&self) -> &str {
        self.cfg.address.trim_end_matches('/')
    }

    async fn resolve_token(&self) -> Result<SecretString, AuthError> {
        match &self.cfg.auth {
            VaultAuth::Token(tok) => Ok(tok.clone()),
            VaultAuth::Kubernetes {
                role,
                jwt_path,
                mount_path,
            } => {
                let mut guard = self.session.lock().await;
                let now = Utc::now();
                if let Some(tok) = &guard.token {
                    let valid = guard
                        .expires_at
                        .map(|exp| exp - now > ChronoDuration::seconds(30))
                        .unwrap_or(true);
                    if valid {
                        return Ok(tok.clone());
                    }
                }

                let jwt = tokio::fs::read_to_string(jwt_path).await.map_err(|e| {
                    AuthError::Config(format!(
                        "cannot read vault kubernetes jwt {}: {}",
                        jwt_path.display(),
                        e.kind()
                    ))
                })?;
                let jwt = jwt.trim().to_string();
                if jwt.is_empty() {
                    return Err(AuthError::Config(format!(
                        "vault kubernetes jwt file {} is empty",
                        jwt_path.display()
                    )));
                }

                let url = format!(
                    "{}/v1/auth/{}/login",
                    self.base_url(),
                    mount_path.trim_matches('/')
                );
                let res = self
                    .client
                    .post(&url)
                    .json(&serde_json::json!({ "role": role, "jwt": jwt }))
                    .send()
                    .await
                    .map_err(|e| AuthError::Network(format!("vault auth login failed: {e}")))?;

                let status = res.status().as_u16();
                if status == 401 || status == 403 {
                    return Err(AuthError::Config(format!(
                        "vault kubernetes login rejected (HTTP {status})"
                    )));
                }
                if status >= 400 {
                    return Err(AuthError::Protocol {
                        broker: "vault".into(),
                        detail: format!("vault kubernetes login failed (HTTP {status})"),
                    });
                }

                let env: VaultAuthEnvelope = res.json().await.map_err(|_| AuthError::Protocol {
                    broker: "vault".into(),
                    detail: "invalid vault auth response payload".into(),
                })?;
                let auth = env.auth.ok_or_else(|| AuthError::Protocol {
                    broker: "vault".into(),
                    detail: "vault auth response missing auth block".into(),
                })?;
                let tok = SecretString::new(auth.client_token);
                let exp = auth
                    .lease_duration
                    .filter(|d| *d > 0)
                    .map(|secs| now + ChronoDuration::seconds(secs));
                guard.token = Some(tok.clone());
                guard.expires_at = exp;
                Ok(tok)
            }
        }
    }

    /// Renew the current dynamic Vault token via `/v1/auth/token/renew-self`.
    pub async fn renew_token(&self) -> Result<(), AuthError> {
        let token = self.resolve_token().await?;
        let url = format!("{}/v1/auth/token/renew-self", self.base_url());
        let res = self
            .client
            .post(&url)
            .header("X-Vault-Token", token.expose_secret())
            .send()
            .await
            .map_err(|e| AuthError::Network(format!("vault token renewal failed: {e}")))?;
        let status = res.status().as_u16();
        if status == 401 || status == 403 {
            return Err(AuthError::Config(format!(
                "vault token renewal denied (HTTP {status})"
            )));
        }
        if status >= 400 {
            return Err(AuthError::Protocol {
                broker: "vault".into(),
                detail: format!("vault token renewal failed (HTTP {status})"),
            });
        }
        let env: VaultAuthEnvelope = res.json().await.map_err(|_| AuthError::Protocol {
            broker: "vault".into(),
            detail: "invalid vault renew-self response".into(),
        })?;
        if let Some(auth) = env.auth {
            let now = Utc::now();
            let mut guard = self.session.lock().await;
            if !auth.client_token.is_empty() {
                guard.token = Some(SecretString::new(auth.client_token));
            }
            guard.expires_at = auth
                .lease_duration
                .filter(|d| *d > 0)
                .map(|secs| now + ChronoDuration::seconds(secs));
        }
        Ok(())
    }
}

#[async_trait]
impl CredentialStore for VaultCredentialStore {
    async fn load(&self, broker: BrokerName) -> Result<Option<BrokerCredentials>, AuthError> {
        let token = self.resolve_token().await?;
        let url = format!(
            "{}/v1/{}/data/{}/{}",
            self.base_url(),
            self.cfg.mount_path.trim_matches('/'),
            self.cfg.secret_prefix.trim_matches('/'),
            broker.as_str()
        );
        let res = self
            .client
            .get(&url)
            .header("X-Vault-Token", token.expose_secret())
            .send()
            .await
            .map_err(|e| AuthError::Network(format!("vault KV v2 request failed: {e}")))?;

        let status = res.status().as_u16();
        if status == 404 {
            return Ok(None);
        }
        if status == 401 || status == 403 {
            return Err(AuthError::Config(format!(
                "vault access denied for {} (HTTP {status})",
                broker.as_str()
            )));
        }
        if status >= 400 {
            return Err(AuthError::Protocol {
                broker: broker.as_str().into(),
                detail: format!("vault KV v2 read failed (HTTP {status})"),
            });
        }

        let env: VaultKv2Envelope = res.json().await.map_err(|_| AuthError::Protocol {
            broker: broker.as_str().into(),
            detail: "invalid vault KV v2 JSON envelope".into(),
        })?;
        let Some(fields) = env.data.and_then(|d| d.data) else {
            return Ok(None);
        };
        if fields.api_key.is_empty() {
            return Ok(None);
        }

        Ok(Some(BrokerCredentials {
            broker: broker.as_str().to_string(),
            api_key: fields.api_key,
            api_secret: SecretString::new(fields.api_secret),
            user_id: fields.user_id,
            password: SecretString::new(fields.password),
            totp_seed: SecretString::new(fields.totp_seed),
            tpin: SecretString::new(fields.tpin),
            redirect_uri: fields.redirect_uri,
        }))
    }

    async fn save(&self, _creds: &BrokerCredentials) -> Result<(), AuthError> {
        Err(AuthError::Config(
            "vault credential store is read-only; provision secrets via Vault policy".into(),
        ))
    }

    async fn delete(&self, _broker: BrokerName) -> Result<(), AuthError> {
        Err(AuthError::Config(
            "vault credential store is read-only; revoke secrets via Vault policy".into(),
        ))
    }
}
