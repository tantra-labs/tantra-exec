//! Tamper-evident SHA-256 hash chain (plan §3.6, gap 0009).
//!
//! Version 1 (`chain_version = 1`):
//! ```text
//! H_n = SHA-256(H_{n-1} | Timestamp | ClientOrdId | Payload)
//! ```
//!
//! Version 2 (`chain_version = 2`):
//! ```text
//! H_n = SHA-256("v2" | H_{n-1} | seq | captured_at | client_order_id |
//!               exchange_order_id | algo_id | client_account_id | client_pan |
//!               side | product | order_type | quantity | price | event |
//!               system_meta | raw_payload)
//! ```
//!
//! Every field is escaped (`\` → `\\`, `|` → `\|`) before joining, so no
//! rebalancing of delimiters across field boundaries can produce two distinct
//! tuples with the same digest input. The chain root is [`genesis`].

use sha2::{Digest, Sha256};

/// Legacy hash-chain schema version binding `(prev_hash, timestamp, client_order_id, payload)`.
pub const CHAIN_VERSION_V1: u8 = 1;

/// Full-record hash-chain schema version binding every compliance field and `seq`.
pub const CHAIN_VERSION_V2: u8 = 2;

/// Well-known ASCII seed hashed to produce the chain root.
pub const GENESIS_SEED: &str = "tantra-audit-genesis-v1";

/// SHA-256 of `input`, hex-encoded.
#[must_use]
pub fn hash_hex(input: &str) -> String {
    hex::encode(Sha256::digest(input.as_bytes()))
}

/// The fixed chain root every journal starts from.
#[must_use]
pub fn genesis() -> String {
    hash_hex(GENESIS_SEED)
}

/// Deterministic SHA-256 tokenization of a client PAN/Demat identifier so WAL
/// and Parquet artifacts never store plaintext PII PAN strings.
#[must_use]
pub fn tokenize_pan(raw_pan: &str) -> String {
    let trimmed = raw_pan.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if let Some(hex_part) = trimmed.strip_prefix("pan:")
        && hex_part.len() == 64
        && hex_part
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return trimmed.to_owned();
    }
    format!("pan:{}", hash_hex(&format!("tantra-pan-v1|{trimmed}")))
}

/// One v1 entry's digest input plus its stored digest — retained for verifying
/// legacy chains.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChainLink {
    /// Digest carried over from the previous entry (`H_{n-1}`).
    pub prev_hash: String,
    /// Capture timestamp, RFC 3339 with microsecond precision.
    pub timestamp: String,
    /// Client order identifier text as it appeared in the entry.
    pub client_order_id: String,
    /// Raw wire payload bound into the digest.
    pub payload: String,
    /// The stored digest under test.
    pub hash: String,
}

/// Version-aware chain verification view covering both v1 and v2 records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChainEntry {
    /// Chain hashing version (`1` or `2`).
    pub version: u8,
    /// Monotonic 1-based journal sequence number.
    pub seq: u64,
    /// Digest carried over from the preceding entry.
    pub prev_hash: String,
    /// Stored digest under verification.
    pub hash: String,
    /// v1 timestamp text.
    pub v1_timestamp: String,
    /// v1 client order id text.
    pub v1_client_order_id: String,
    /// v1 raw payload text.
    pub v1_payload: String,
    /// Canonical ordered field texts bound by v2 chains.
    pub v2_fields: Vec<String>,
}

/// Where and why chain verification failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChainBreak {
    /// The first entry does not anchor to the fixed genesis digest.
    GenesisMismatch {
        /// Position of the offending entry (1-based sequence).
        seq: u64,
        /// Digest expected (`genesis()`).
        expected: String,
        /// Digest actually stored.
        actual: String,
    },
    /// Sequential continuity failed between consecutive entries.
    SequenceGap {
        /// Sequence number expected.
        expected: u64,
        /// Sequence number observed.
        actual: u64,
    },
    /// Preceding-link pointer does not match the prior record's digest.
    PrevHashMismatch {
        /// Sequence number of the offending entry.
        seq: u64,
        /// Digest of the preceding entry.
        expected: String,
        /// `prev_hash` stored on this entry.
        actual: String,
    },
    /// Unknown `chain_version` encountered on disk.
    UnsupportedVersion {
        /// Sequence number of the offending entry.
        seq: u64,
        /// Unsupported version byte.
        version: u8,
    },
    /// A recomputed digest differs from the stored one: the bytes changed
    /// after the entry was sealed.
    BrokenLink {
        /// Position of the offending entry (1-based sequence).
        seq: u64,
        /// Digest recomputed from the entry's canonical inputs.
        expected: String,
        /// Digest actually stored.
        actual: String,
    },
}

/// Recompute the v1 digest for one entry.
///
/// Fields are escaped (`\` → `\\`, `|` → `\|`) so the four-field join is
/// injective: no two distinct `(prev, timestamp, id, payload)` tuples can
/// map to the same digest input.
#[must_use]
pub fn chain_hash(
    prev_hash: &str,
    timestamp: &str,
    client_order_id: &str,
    payload: &str,
) -> String {
    hash_hex(&format!(
        "{}|{}|{}|{}",
        escape_field(prev_hash),
        escape_field(timestamp),
        escape_field(client_order_id),
        escape_field(payload)
    ))
}

/// Recompute the v2 digest over `"v2"`, `prev_hash`, and all canonical record
/// fields (`escaped` with `\` → `\\`, `|` → `\|`).
#[must_use]
pub fn chain_hash_v2(prev_hash: &str, fields: &[&str]) -> String {
    let mut framed = String::from("v2|");
    framed.push_str(&escape_field(prev_hash));
    for field in fields {
        framed.push('|');
        framed.push_str(&escape_field(field));
    }
    hash_hex(&framed)
}

/// Backslash-pipe escaping keeping the framed digest input injective.
fn escape_field(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for character in value.chars() {
        match character {
            '\\' => escaped.push_str("\\\\"),
            '|' => escaped.push_str("\\|"),
            other => escaped.push(other),
        }
    }
    escaped
}

impl std::fmt::Display for ChainBreak {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::GenesisMismatch {
                seq,
                expected,
                actual,
            } => write!(
                formatter,
                "genesis anchor mismatch at sequence {seq}: expected {expected}, found {actual}"
            ),
            Self::SequenceGap { expected, actual } => write!(
                formatter,
                "sequence gap at position {expected}: found seq {actual}"
            ),
            Self::PrevHashMismatch {
                seq,
                expected,
                actual,
            } => write!(
                formatter,
                "prev_hash continuity mismatch at sequence {seq}: expected {expected}, found {actual}"
            ),
            Self::UnsupportedVersion { seq, version } => write!(
                formatter,
                "unsupported chain_version {version} at sequence {seq}"
            ),
            Self::BrokenLink {
                seq,
                expected,
                actual,
            } => write!(
                formatter,
                "hash mismatch at sequence {seq}: expected {expected}, found {actual}"
            ),
        }
    }
}

/// Verify a full v1 chain slice (in journal order). Empty slices are valid.
///
/// # Errors
/// Returns the first [`ChainBreak`] encountered, tagged with the 1-based
/// sequence number of the offending entry.
pub fn verify_chain(links: &[ChainLink]) -> Result<(), ChainBreak> {
    let root = genesis();
    for (index, link) in links.iter().enumerate() {
        let seq = index as u64 + 1;
        if index == 0 && link.prev_hash != root {
            return Err(ChainBreak::GenesisMismatch {
                seq,
                expected: root,
                actual: link.prev_hash.clone(),
            });
        }
        if index > 0 && link.prev_hash != links[index - 1].hash {
            return Err(ChainBreak::PrevHashMismatch {
                seq,
                expected: links[index - 1].hash.clone(),
                actual: link.prev_hash.clone(),
            });
        }
        let recomputed = chain_hash(
            &link.prev_hash,
            &link.timestamp,
            &link.client_order_id,
            &link.payload,
        );
        if recomputed != link.hash {
            return Err(ChainBreak::BrokenLink {
                seq,
                expected: recomputed,
                actual: link.hash.clone(),
            });
        }
    }
    Ok(())
}

/// Verify a full versioned journal slice starting from sequence `1` and `genesis()`.
pub fn verify_entries(entries: &[ChainEntry]) -> Result<(), ChainBreak> {
    verify_segment_entries(entries, true)
}

/// Verify one segment's [`ChainEntry`] slice. When `require_genesis` is
/// `true` (first or sole segment), requires `seq == 1` and `prev_hash == genesis()`.
pub fn verify_segment_entries(
    entries: &[ChainEntry],
    require_genesis: bool,
) -> Result<(), ChainBreak> {
    let Some(first) = entries.first() else {
        return Ok(());
    };
    if require_genesis {
        if first.seq != 1 {
            return Err(ChainBreak::SequenceGap {
                expected: 1,
                actual: first.seq,
            });
        }
        let root = genesis();
        if first.prev_hash != root {
            return Err(ChainBreak::GenesisMismatch {
                seq: first.seq,
                expected: root,
                actual: first.prev_hash.clone(),
            });
        }
    }

    for (index, entry) in entries.iter().enumerate() {
        if index > 0 {
            let prev = &entries[index - 1];
            let expected_seq = prev.seq + 1;
            if entry.seq != expected_seq {
                return Err(ChainBreak::SequenceGap {
                    expected: expected_seq,
                    actual: entry.seq,
                });
            }
            if entry.prev_hash != prev.hash {
                return Err(ChainBreak::PrevHashMismatch {
                    seq: entry.seq,
                    expected: prev.hash.clone(),
                    actual: entry.prev_hash.clone(),
                });
            }
        }
        let recomputed = match entry.version {
            CHAIN_VERSION_V1 => chain_hash(
                &entry.prev_hash,
                &entry.v1_timestamp,
                &entry.v1_client_order_id,
                &entry.v1_payload,
            ),
            CHAIN_VERSION_V2 => {
                let refs: Vec<&str> = entry.v2_fields.iter().map(String::as_str).collect();
                chain_hash_v2(&entry.prev_hash, &refs)
            }
            other => {
                return Err(ChainBreak::UnsupportedVersion {
                    seq: entry.seq,
                    version: other,
                });
            }
        };
        if recomputed != entry.hash {
            return Err(ChainBreak::BrokenLink {
                seq: entry.seq,
                expected: recomputed,
                actual: entry.hash.clone(),
            });
        }
    }
    Ok(())
}
