//! Cryptographic helpers for the headless login flows.
//!
//! Thin wrappers over audited crates (`sha1`, `sha2`, `hmac`, `data-encoding`).
//! Nothing here is hand-rolled; the public names are kept for callers.
//! Golden vectors live in `tests/crypto_tests.rs`.

use data_encoding::{BASE64, HEXLOWER, HEXUPPER};
use hmac::{Hmac, KeyInit, Mac};
use sha1::{Digest, Sha1};
use sha2::Sha256;

use crate::error::AuthError;

/// Lowercase hex encoding (the common wire form for digests).
pub fn hex_encode(bytes: &[u8]) -> String {
    HEXLOWER.encode(bytes)
}

/// Uppercase hex encoding.
pub fn hex_encode_upper(bytes: &[u8]) -> String {
    HEXUPPER.encode(bytes)
}

/// Standard Base64 encoding (with `=` padding).
pub fn base64_encode(data: &[u8]) -> String {
    BASE64.encode(data)
}

/// SHA-256 digest of `data` (32 bytes).
pub fn sha256(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

/// SHA-256 rendered as lowercase hex.
pub fn sha256_hex(data: &[u8]) -> String {
    hex_encode(&sha256(data))
}

/// SHA-1 digest of `data` (20 bytes).
pub fn sha1(data: &[u8]) -> [u8; 20] {
    Sha1::digest(data).into()
}

/// HMAC-SHA256 of `message` under `key` (any key length is valid for HMAC).
pub fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(key)
        .unwrap_or_else(|_| unreachable!("HMAC accepts keys of any length"));
    mac.update(message);
    mac.finalize().into_bytes().into()
}

/// HMAC-SHA1 of `message` under `key` (any key length is valid for HMAC).
pub fn hmac_sha1(key: &[u8], message: &[u8]) -> [u8; 20] {
    let mut mac = <Hmac<Sha1> as KeyInit>::new_from_slice(key)
        .unwrap_or_else(|_| unreachable!("HMAC accepts keys of any length"));
    mac.update(message);
    mac.finalize().into_bytes().into()
}

/// HMAC-SHA256 as a `Vec`.
pub fn hmac_sha256_vec(key: &[u8], message: &[u8]) -> Vec<u8> {
    hmac_sha256(key, message).to_vec()
}

/// HMAC-SHA1 as a `Vec`.
pub fn hmac_sha1_vec(key: &[u8], message: &[u8]) -> Vec<u8> {
    hmac_sha1(key, message).to_vec()
}

/// SHA-1 digest as bytes (byte-slice API parity).
pub fn sha1_vec(data: &[u8]) -> Vec<u8> {
    sha1(data).to_vec()
}

/// SHA-256 digest as bytes (byte-slice API parity).
pub fn sha256_vec(data: &[u8]) -> Vec<u8> {
    sha256(data).to_vec()
}

/// Constant-time equality of two byte strings (length mismatch is `false`).
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    use subtle::ConstantTimeEq;
    a.ct_eq(b).into()
}

/// Angel One SmartAPI password digest: SHA-256 of the password (Base64).
pub fn angelone_password_b64(password: &str) -> Result<String, AuthError> {
    Ok(base64_encode(&sha256(password.as_bytes())))
}

/// Zerodha login checksum: SHA-256 hex of api_key + request_token + api_secret.
pub fn zerodha_checksum(api_key: &str, request_token: &str, api_secret: &str) -> String {
    let mut joined = String::with_capacity(api_key.len() + request_token.len() + api_secret.len());
    joined.push_str(api_key);
    joined.push_str(request_token);
    joined.push_str(api_secret);
    sha256_hex(joined.as_bytes())
}
