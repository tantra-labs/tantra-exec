//! `tantra-exec-audit` — hash-chained regulatory audit journal and SEBI
//! Annexure exporter (plan §3.6, M5, gap 0009).
//!
//! Module map:
//! - [`hash_chain`] — SHA-256 hash chain (`v1` legacy & `v2` full-record),
//!   version-aware chain verification, and PAN tokenization.
//! - [`entry`] — `AuditRecord`/`AuditSpec`/`SystemMeta` compliance schema.
//! - [`journal`] — exclusive-locked, tail-repaired, fsynced append-only JSONL
//!   segment WAL + [`AsyncAuditWriter`] group-commit facade + Parquet compaction
//!   with SEBI 8-year sealed manifests.
//! - [`system_info`] — best-effort capture-host identity (IP/MAC/hostname).
//! - [`exporter`] — fixed-column SEBI Annexure CSV rendering.
//!
//! The `tantra-audit-export` binary ties verify → export → (optional)
//! Parquet compaction together for inspection workflows.

pub mod entry;
pub mod exporter;
pub mod hash_chain;
pub mod journal;
pub mod sink;
pub mod system_info;

pub use entry::{AuditEvent, AuditRecord, AuditSpec, SystemMeta, timestamp_rfc3339_us};
pub use exporter::{ANNEXURE_COLUMNS, escape_field, to_annexure_csv};
pub use hash_chain::{
    CHAIN_VERSION_V1, CHAIN_VERSION_V2, ChainBreak, ChainEntry, ChainLink, chain_hash,
    chain_hash_v2, genesis, hash_hex, tokenize_pan, verify_chain, verify_entries,
    verify_segment_entries,
};
pub use journal::{
    AsyncAuditWriter, AuditJournal, AuditWriter, CompactionManifest, DEFAULT_AUDIT_QUEUE_CAPACITY,
    DEFAULT_GROUP_COMMIT_BATCH, JournalError, RetentionPolicy, RetentionPruneReport,
    SEBI_RETENTION_DAYS, SEBI_RETENTION_YEARS, SEGMENT_ROTATION, manifest_path_for,
    verify_compaction_manifest,
};
pub use sink::{JournalAuditSink, map_audit_event};
