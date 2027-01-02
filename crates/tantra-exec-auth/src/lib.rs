//! # व्यापार・प्रमाण tantra-exec-auth
//!
//! Headless authentication for the व्यापार (tantra-exec) execution subsystem:
//! RFC 6238 TOTP, secure credential management, automated
//! broker session login, token caching with 08:30 IST pre-market refresh, and
//! CDSL eDIS demat-delivery pre-authorization.
//!
//! # Module map
//! - [`totp`] — RFC 6238 TOTP over Base32 seeds (SHA-1 / SHA-256)
//! - [`crypto`] — SHA-1/SHA-256/HMAC/Base32/Base64/hex over audited crates
//! - [`credentials`] — [`BrokerCredentials`] + env/file/memory/keyring/vault stores
//! - [`session_store`] — [`SessionStore`] port (memory + encrypted file)
//! - [`login`] — headless login flows (Zerodha, Upstox, Angel One)
//! - [`tokens`] — [`SessionTokens`], [`TokenProvider`], cache, IST scheduler
//! - [`edis`] — CDSL TPIN batch pre-authorization

pub mod credentials;
pub mod crypto;
pub mod edis;
pub mod egress;
pub mod error;
pub mod gateway;
pub mod login;
pub mod network_identity;
pub mod session_store;
pub mod tokens;
pub mod totp;
#[cfg(feature = "vault")]
pub mod vault;

pub use credentials::{
    BrokerCredentials, BrokerName, CredentialStore, EnvCredentialStore, FileCredentialStore,
    MemoryCredentialStore,
};
pub use edis::{CdslGateway, EdisEntry, EdisOutcome, EdisPreAuthorizer, EdisRequest, EdisStatus};
pub use egress::{
    HttpEgressCheck, build_http_client, build_http1_client, verify_egress_ip, verify_live_egress,
};
pub use error::AuthError;
pub use gateway::{GatewayState, SessionGateway};
pub use login::{
    AngelOneLoginConfig, AngelOneSmartLogin, AuthHttpClient, AuthHttpRequest, HttpReply, LoginFlow,
    ReqwestAuthHttpClient, UpstoxLoginConfig, UpstoxOauthLogin, ZerodhaHeadlessLogin,
    ZerodhaLoginConfig, extract_code_from_redirect,
};
pub use network_identity::{AngelOneNetworkIdentity, NetworkIdentityError};
pub use session_store::{EncryptedFileSessionStore, MemorySessionStore, SessionKey, SessionStore};
pub use tokens::{
    DailyRefreshScheduler, IST_OFFSET_SECS, SessionManager, SessionTokenProvider, SessionTokens,
    StaticTokenProvider, TokenCache, TokenProvider, next_ist_run,
};
pub use totp::{Totp, TotpAlgorithm, TotpConfig, base32_decode, base32_encode};

#[cfg(feature = "keyring")]
pub use credentials::KeyringCredentialStore;

#[cfg(feature = "vault")]
pub use vault::{VaultAuth, VaultConfig, VaultCredentialStore};
