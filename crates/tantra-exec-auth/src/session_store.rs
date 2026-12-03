//! Durable session-token persistence port plus memory and encrypted-file
//! backends (ChaCha20-Poly1305 from RustCrypto).

use std::collections::HashMap;
use std::path::PathBuf;

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tantra_core::SecretString;
use tokio::sync::Mutex;
use zeroize::{Zeroize, Zeroizing};

use crate::credentials::BrokerName;
use crate::error::AuthError;
use crate::tokens::SessionTokens;

const NONCE_LEN: usize = 12;

/// Persistence port for broker session tokens.
#[async_trait::async_trait]
pub trait SessionStore: Send + Sync {
    /// Load persisted tokens; `Ok(None)` when none stored.
    async fn load(&self, broker: BrokerName) -> Result<Option<SessionTokens>, AuthError>;
    /// Persist tokens (overwrites).
    async fn save(&self, broker: BrokerName, tokens: &SessionTokens) -> Result<(), AuthError>;
    /// Remove persisted tokens (missing is ok).
    async fn clear(&self, broker: BrokerName) -> Result<(), AuthError>;
}

/// In-process session store.
#[derive(Debug, Default)]
pub struct MemorySessionStore {
    entries: Mutex<HashMap<String, SessionTokens>>,
}

impl MemorySessionStore {
    /// Empty store.
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait::async_trait]
impl SessionStore for MemorySessionStore {
    async fn load(&self, broker: BrokerName) -> Result<Option<SessionTokens>, AuthError> {
        Ok(self.entries.lock().await.get(broker.as_str()).cloned())
    }

    async fn save(&self, broker: BrokerName, tokens: &SessionTokens) -> Result<(), AuthError> {
        self.entries
            .lock()
            .await
            .insert(broker.as_str().to_string(), tokens.clone());
        Ok(())
    }

    async fn clear(&self, broker: BrokerName) -> Result<(), AuthError> {
        self.entries.lock().await.remove(broker.as_str());
        Ok(())
    }
}

/// 256-bit symmetric key for [`EncryptedFileSessionStore`]; zeroized on drop.
pub struct SessionKey(Zeroizing<[u8; 32]>);

impl std::fmt::Debug for SessionKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SessionKey([REDACTED])")
    }
}

impl SessionKey {
    /// Key from raw bytes.
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(Zeroizing::new(bytes))
    }

    /// Key from 64 hex characters.
    pub fn from_hex(hex: &str) -> Result<Self, AuthError> {
        let hex = hex.trim().as_bytes();
        if hex.len() != 64 {
            return Err(AuthError::Config(
                "session key must be 64 hex characters".into(),
            ));
        }
        let nibble = |c: u8| -> Result<u8, AuthError> {
            match c {
                b'0'..=b'9' => Ok(c - b'0'),
                b'a'..=b'f' => Ok(c - b'a' + 10),
                b'A'..=b'F' => Ok(c - b'A' + 10),
                _ => Err(AuthError::Config(
                    "session key contains a non-hex character".into(),
                )),
            }
        };
        let mut out = Zeroizing::new([0u8; 32]);
        for (i, pair) in hex.chunks_exact(2).enumerate() {
            out[i] = (nibble(pair[0])? << 4) | nibble(pair[1])?;
        }
        Ok(Self(out))
    }
}

#[derive(Serialize, Deserialize)]
struct Record {
    access_token: String,
    refresh_token: Option<String>,
    feed_token: Option<String>,
    issued_at: DateTime<Utc>,
    expires_at: DateTime<Utc>,
}

/// Session store writing `<dir>/<broker>.session`: 12-byte nonce followed by
/// ChaCha20-Poly1305 ciphertext of the JSON token record.
pub struct EncryptedFileSessionStore {
    dir: PathBuf,
    key: SessionKey,
}

impl std::fmt::Debug for EncryptedFileSessionStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedFileSessionStore")
            .field("dir", &self.dir)
            .finish_non_exhaustive()
    }
}

impl EncryptedFileSessionStore {
    /// Store under `dir` encrypted with `key`.
    pub fn new(dir: impl Into<PathBuf>, key: SessionKey) -> Self {
        Self {
            dir: dir.into(),
            key,
        }
    }

    fn path(&self, broker: BrokerName) -> PathBuf {
        self.dir.join(format!("{}.session", broker.as_str()))
    }

    fn cipher(&self) -> ChaCha20Poly1305 {
        ChaCha20Poly1305::new(&Key::from(*self.key.0))
    }
}

fn io_err(what: &str, e: &std::io::Error) -> AuthError {
    AuthError::Config(format!("session store {what}: {}", e.kind()))
}

#[async_trait::async_trait]
impl SessionStore for EncryptedFileSessionStore {
    async fn load(&self, broker: BrokerName) -> Result<Option<SessionTokens>, AuthError> {
        let bytes = match tokio::fs::read(self.path(broker)).await {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(io_err("read failed", &e)),
        };
        let auth_fail = || AuthError::Crypto("session file failed authentication".into());
        if bytes.len() <= NONCE_LEN {
            return Err(auth_fail());
        }
        let (nonce, ct) = bytes.split_at(NONCE_LEN);
        let nonce: [u8; NONCE_LEN] = nonce.try_into().map_err(|_| auth_fail())?;
        let plain = Zeroizing::new(
            self.cipher()
                .decrypt(
                    &Nonce::from(nonce),
                    Payload {
                        msg: ct,
                        aad: broker.as_str().as_bytes(),
                    },
                )
                .map_err(|_| auth_fail())?,
        );
        let rec: Record = serde_json::from_slice(&plain)
            .map_err(|_| AuthError::Crypto("session file has invalid contents".into()))?;
        Ok(Some(SessionTokens {
            access_token: SecretString::new(rec.access_token),
            refresh_token: rec.refresh_token.map(SecretString::new),
            feed_token: rec.feed_token.map(SecretString::new),
            issued_at: rec.issued_at,
            expires_at: rec.expires_at,
        }))
    }

    async fn save(&self, broker: BrokerName, tokens: &SessionTokens) -> Result<(), AuthError> {
        let mut rec = Record {
            access_token: tokens.access_token.expose_secret().to_string(),
            refresh_token: tokens
                .refresh_token
                .as_ref()
                .map(|t| t.expose_secret().to_string()),
            feed_token: tokens
                .feed_token
                .as_ref()
                .map(|t| t.expose_secret().to_string()),
            issued_at: tokens.issued_at,
            expires_at: tokens.expires_at,
        };
        let plain = Zeroizing::new(
            serde_json::to_vec(&rec)
                .map_err(|_| AuthError::Crypto("session serialize failed".into()))?,
        );
        rec.access_token.zeroize();
        rec.refresh_token.zeroize();
        rec.feed_token.zeroize();
        let mut nonce = [0u8; NONCE_LEN];
        getrandom::fill(&mut nonce)
            .map_err(|_| AuthError::Crypto("random nonce generation failed".into()))?;
        let ct = self
            .cipher()
            .encrypt(
                &Nonce::from(nonce),
                Payload {
                    msg: plain.as_slice(),
                    // Bind the ciphertext to its broker so files cannot be swapped.
                    aad: broker.as_str().as_bytes(),
                },
            )
            .map_err(|_| AuthError::Crypto("session encryption failed".into()))?;
        let mut out = Vec::with_capacity(NONCE_LEN + ct.len());
        out.extend_from_slice(&nonce);
        out.extend_from_slice(&ct);

        tokio::fs::create_dir_all(&self.dir)
            .await
            .map_err(|e| io_err("create dir failed", &e))?;
        let path = self.path(broker);
        // Unique tmp name so concurrent saves for one broker never interleave writes.
        let tmp = path.with_extension(format!("session.{}.tmp", uuid::Uuid::new_v4().simple()));
        let mut options = tokio::fs::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        options.mode(0o600);
        let mut file = options
            .open(&tmp)
            .await
            .map_err(|e| io_err("open failed", &e))?;
        #[cfg(unix)]
        {
            // `mode` only applies on create; tighten a pre-existing tmp file too.
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(std::fs::Permissions::from_mode(0o600))
                .await
                .map_err(|e| io_err("chmod failed", &e))?;
        }
        tokio::io::AsyncWriteExt::write_all(&mut file, &out)
            .await
            .map_err(|e| io_err("write failed", &e))?;
        file.sync_all()
            .await
            .map_err(|e| io_err("sync failed", &e))?;
        drop(file);
        tokio::fs::rename(&tmp, &path)
            .await
            .map_err(|e| io_err("rename failed", &e))
    }

    async fn clear(&self, broker: BrokerName) -> Result<(), AuthError> {
        match tokio::fs::remove_file(self.path(broker)).await {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(io_err("remove failed", &e)),
        }
    }
}
