//! Append-only audit journal (plan §3.6, M5, gap 0009).
//!
//! # Durability & Integrity Design
//!
//! Each journal is a directory protected by an exclusive advisory lock file
//! (`.journal.lock` via `flock(LOCK_EX | LOCK_NB)`) containing append-only
//! JSONL WAL segments named `wal-{first_seq:010}.jsonl`, rotated every
//! [`SEGMENT_ROTATION`] entries:
//!
//! - On [`AuditJournal::open`], any incomplete/corrupt trailing line on the
//!   final segment (torn write from `kill -9` / power loss) is detected,
//!   logged, truncated to the last complete sealed record, and fsynced; only
//!   the final segment is read and hash-verified at startup (`O(segment_size)`),
//!   while [`AuditJournal::verify`] audits all segments end-to-end from
//!   [`genesis`].
//! - On new segment creation, the parent directory is fsynced alongside the
//!   segment file so rotated directory entries survive crash/reboot.
//! - [`AuditJournal::append`] and [`AuditJournal::append_batch`] tokenize
//!   `client_pan` via deterministic SHA-256 (`pan:<hex>`) before serialization
//!   and seal every field under hash-chain v2 (`chain_version = 2`).
//! - [`AsyncAuditWriter`] provides a non-blocking async facade backed by a
//!   bounded `tokio::sync::mpsc` channel and a dedicated OS worker thread with
//!   group-commit `sync_data()` batching.
//! - [`AuditJournal::compact_parquet`] produces an Apache Parquet snapshot plus
//!   a companion `.manifest.json` stamped with SHA-256 digest and SEBI 8-year
//!   retention horizon ([`SEBI_RETENTION_DAYS`]).
//!
//! # Zero-clock purity
//!
//! All write and retention timestamps (`captured_at`, `now`) are injected by
//! the caller.

use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use arrow::array::{ArrayRef, StringArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use parquet::arrow::ArrowWriter;
use rustix::fs::{FlockOperation, flock};
use rustix::io::Errno;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, oneshot};

use crate::entry::{AuditRecord, AuditSpec, SystemMeta};
use crate::hash_chain::{
    ChainEntry, genesis, hash_hex, tokenize_pan, verify_entries, verify_segment_entries,
};

/// WAL entries per segment before rotation (sealed segments keep replay
/// and chain verification memory-bounded).
pub const SEGMENT_ROTATION: usize = 10_000;

/// SEBI minimum regulatory audit retention window in years.
pub const SEBI_RETENTION_YEARS: u32 = 8;

/// SEBI 8-year retention window in days (8 * 365 + 2 leap days).
pub const SEBI_RETENTION_DAYS: i64 = 2_922;

/// Default bounded channel capacity for [`AsyncAuditWriter`].
pub const DEFAULT_AUDIT_QUEUE_CAPACITY: usize = 1024;

/// Default maximum records sealed per group-commit `sync_data()` batch.
pub const DEFAULT_GROUP_COMMIT_BATCH: usize = 64;

/// Journal failure modes.
#[derive(Debug, thiserror::Error)]
pub enum JournalError {
    /// Segment/compaction-backed I/O failure.
    #[error("journal I/O: {0}")]
    Io(#[from] std::io::Error),
    /// JSON line (de)serialization failure.
    #[error("journal serialization: {0}")]
    Serde(#[from] serde_json::Error),
    /// Parquet compaction failure.
    #[error("parquet compaction: {0}")]
    Parquet(String),
    /// Hash-chain or sequence-integrity verification failure (tamper).
    #[error("journal tamper evidence failed: {0}")]
    Tamper(String),
    /// Exclusive advisory directory lock held by another open journal/process.
    #[error("journal directory already locked by another writer: {}", .0.display())]
    Locked(PathBuf),
    /// Async audit writer queue is saturated.
    #[error("async audit writer queue is full")]
    QueueFull,
    /// Async audit writer thread already exited.
    #[error("async audit writer has shut down")]
    WriterClosed,
    /// Attempted retention configuration violates SEBI minimums.
    #[error("SEBI retention policy violation: {0}")]
    RetentionViolation(String),
}

/// Retention policy governing compacted regulatory archives.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetentionPolicy {
    /// Number of days to retain sealed archives from the latest record timestamp.
    pub retention_days: i64,
}

impl RetentionPolicy {
    /// Canonical SEBI 8-year retention policy ([`SEBI_RETENTION_DAYS`]).
    #[must_use]
    pub fn sebi_eight_year() -> Self {
        Self {
            retention_days: SEBI_RETENTION_DAYS,
        }
    }

    /// Construct a custom retention policy, rejecting windows shorter than SEBI's
    /// mandatory 8-year floor.
    ///
    /// # Errors
    /// Returns [`JournalError::RetentionViolation`] when `retention_days < SEBI_RETENTION_DAYS`.
    pub fn with_minimum_sebi(retention_days: i64) -> Result<Self, JournalError> {
        if retention_days < SEBI_RETENTION_DAYS {
            return Err(JournalError::RetentionViolation(format!(
                "retention_days {retention_days} is below the SEBI 8-year minimum ({SEBI_RETENTION_DAYS} days)"
            )));
        }
        Ok(Self { retention_days })
    }
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self::sebi_eight_year()
    }
}

/// Sealed cryptographic manifest written alongside every Parquet compaction
/// snapshot (`<snapshot>.parquet.manifest.json`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactionManifest {
    /// Manifest format version.
    pub schema_version: u8,
    /// Minimum journal sequence included in the Parquet snapshot.
    pub min_seq: u64,
    /// Maximum journal sequence included in the Parquet snapshot.
    pub max_seq: u64,
    /// Total number of records written to the Parquet snapshot.
    pub record_count: usize,
    /// Genesis root of the journal.
    pub genesis_hash: String,
    /// Sealed digest of the final record included in the snapshot.
    pub chain_head_hash: String,
    /// Parquet file name (relative basename).
    pub parquet_file: String,
    /// SHA-256 hex digest of the Parquet file bytes.
    pub parquet_sha256: String,
    /// Timestamp of the first record included.
    pub earliest_captured_at: DateTime<Utc>,
    /// Timestamp of the last record included.
    pub latest_captured_at: DateTime<Utc>,
    /// Earliest instant when retention permits pruning this snapshot.
    pub retain_until: DateTime<Utc>,
    /// Retention duration in days applied to this snapshot.
    pub retention_days: i64,
}

/// Outcome of pruning expired compacted snapshots.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RetentionPruneReport {
    /// Parquet snapshot paths removed after exceeding `retain_until`.
    pub removed_snapshots: Vec<PathBuf>,
    /// Parquet snapshot paths retained under active retention.
    pub retained_snapshots: Vec<PathBuf>,
}

/// Journal head state under one lock: sequence, chain tip, open segment.
struct JournalState {
    seq: u64,
    prev_hash: String,
    segment: Option<SegmentWriter>,
}

struct SegmentWriter {
    file: BufWriter<File>,
    lines: usize,
}

/// Fsynced, hash-chained, append-only audit journal rooted at a directory.
pub struct AuditJournal {
    dir: PathBuf,
    meta: SystemMeta,
    rotation: usize,
    repaired_tail_bytes: u64,
    state: Mutex<JournalState>,
    #[allow(dead_code)]
    lock_file: File,
}

impl AuditJournal {
    /// Open (or create) a journal directory, acquiring an exclusive advisory
    /// directory lock, repairing any torn trailing JSONL line on the final
    /// segment, and verifying the final segment's hash-chain integrity.
    ///
    /// # Errors
    /// Returns [`JournalError::Locked`] if another handle holds `.journal.lock`,
    /// [`JournalError::Tamper`] if the final segment fails hash verification, or
    /// I/O/serialization failures on corrupted non-final lines.
    pub fn open(dir: impl Into<PathBuf>, meta: SystemMeta) -> Result<Self, JournalError> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)?;
        let lock_file = acquire_dir_lock(&dir)?;

        let segments = segment_paths(&dir)?;
        let mut seq = 0_u64;
        let mut prev_hash = genesis();
        let mut repaired_tail_bytes = 0_u64;

        if !segments.is_empty() {
            let last_idx = segments.len() - 1;
            let is_only_segment = segments.len() == 1;
            let (last_records, truncated) = repair_and_load_last_segment(&segments[last_idx])?;
            repaired_tail_bytes = truncated;

            let entries: Vec<ChainEntry> =
                last_records.iter().map(AuditRecord::chain_entry).collect();
            verify_segment_entries(&entries, is_only_segment)
                .map_err(|break_| JournalError::Tamper(break_.to_string()))?;

            if let Some(last) = last_records.last() {
                seq = last.seq;
                prev_hash = last.hash.clone();
            } else {
                // If the final segment was empty (or became empty after tail repair),
                // recover sequence/chain tip from the preceding non-empty segment.
                for prev_path in segments[..last_idx].iter().rev() {
                    if let Some(tip) = read_last_record_in_segment(prev_path)? {
                        seq = tip.seq;
                        prev_hash = tip.hash;
                        break;
                    }
                }
            }
        }

        Ok(Self {
            dir,
            meta,
            rotation: SEGMENT_ROTATION,
            repaired_tail_bytes,
            state: Mutex::new(JournalState {
                seq,
                prev_hash,
                segment: None,
            }),
            lock_file,
        })
    }

    /// Override the default [`SEGMENT_ROTATION`] (small rotation keeps
    /// files inspectable; large minimizes rotate overhead).
    #[must_use]
    pub fn with_segment_rotation(mut self, entries: usize) -> Self {
        self.rotation = entries.max(1);
        self
    }

    /// Number of trailing partial/corrupt bytes truncated during `open()`.
    #[must_use]
    pub fn repaired_tail_bytes(&self) -> u64 {
        self.repaired_tail_bytes
    }

    /// Directory backing the journal.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Current monotonic sequence head (0 for an empty journal).
    ///
    /// # Panics
    /// Only if the internal mutex was poisoned by another thread's panic.
    pub fn seq(&self) -> u64 {
        self.state.lock().unwrap().seq
    }

    /// Seal, tokenize PAN, fsync, and append one compliance event; returns the
    /// sealed record.
    ///
    /// # Errors
    /// I/O or serialization failures abort with the sequence head
    /// unchanged; the caller decides whether to retry the append.
    pub fn append(
        &self,
        captured_at: DateTime<Utc>,
        spec: AuditSpec,
    ) -> Result<AuditRecord, JournalError> {
        let mut records = self.append_batch(vec![(captured_at, spec)])?;
        Ok(records.remove(0))
    }

    /// Group-commit: seal and append a batch of events under one lock cycle and
    /// one `sync_data()` per touched segment.
    ///
    /// # Errors
    /// Returns any serialization or durability error before advancing head
    /// state (unless rotating mid-batch succeeded on an earlier closed segment).
    pub fn append_batch(
        &self,
        items: Vec<(DateTime<Utc>, AuditSpec)>,
    ) -> Result<Vec<AuditRecord>, JournalError> {
        if items.is_empty() {
            return Ok(Vec::new());
        }

        let mut state = self.state.lock().unwrap();
        let mut seq = state.seq;
        let mut prev_hash = state.prev_hash.clone();
        let mut out = Vec::with_capacity(items.len());
        let mut dirty_current_segment = false;

        for (captured_at, spec) in items {
            seq += 1;
            let record = AuditRecord {
                chain_version: crate::hash_chain::CHAIN_VERSION_V2,
                seq,
                captured_at,
                client_order_id: spec.client_order_id,
                exchange_order_id: spec.exchange_order_id,
                algo_id: spec.algo_id,
                client_account_id: spec.client_account_id,
                client_pan: tokenize_pan(&spec.client_pan),
                side: spec.side,
                product: spec.product,
                order_type: spec.order_type,
                quantity: spec.quantity,
                price: spec.price,
                event: spec.event,
                system: self.meta.clone(),
                raw_payload: spec.raw_payload,
                prev_hash: String::new(),
                hash: String::new(),
            }
            .finalize(prev_hash.clone());

            let sealed = serde_json::to_string(&record)?;
            let rotate = state
                .segment
                .as_ref()
                .is_none_or(|open_segment| open_segment.lines >= self.rotation);
            if rotate {
                if dirty_current_segment && let Some(prev_seg) = state.segment.as_mut() {
                    prev_seg.file.flush()?;
                    prev_seg.file.get_ref().sync_data()?;
                }
                let path = self.dir.join(segment_name(seq));
                let file = OpenOptions::new()
                    .create_new(true)
                    .append(true)
                    .open(&path)?;
                file.sync_data()?;
                sync_dir(&self.dir)?;
                state.segment = Some(SegmentWriter {
                    file: BufWriter::new(file),
                    lines: 0,
                });
            }

            {
                let segment = state
                    .segment
                    .as_mut()
                    .expect("rotation guarantees a segment");
                let file = &mut segment.file;
                file.write_all(sealed.as_bytes())?;
                file.write_all(b"\n")?;
                segment.lines += 1;
                dirty_current_segment = true;
            }

            prev_hash = record.hash.clone();
            out.push(record);
        }

        if dirty_current_segment && let Some(segment) = state.segment.as_mut() {
            segment.file.flush()?;
            segment.file.get_ref().sync_data()?;
        }

        state.seq = seq;
        state.prev_hash = prev_hash;
        Ok(out)
    }

    /// Replay every sealed record from disk, in segment order.
    ///
    /// # Errors
    /// I/O or corruption on segment replay.
    pub fn records(&self) -> Result<Vec<AuditRecord>, JournalError> {
        let mut out = Vec::new();
        for segment in segment_paths(&self.dir)? {
            for line in BufReader::new(File::open(&segment)?).lines() {
                let line = line?;
                if line.trim().is_empty() {
                    continue;
                }
                out.push(serde_json::from_str(&line)?);
            }
        }
        Ok(out)
    }

    /// Full tamper-evidence audit: sequential numbering, continuity (`prev_hash`),
    /// v1/v2 digests, and genesis anchor across every segment on disk.
    ///
    /// # Errors
    /// [`JournalError::Tamper`] naming the offending sequence on any break.
    pub fn verify(&self) -> Result<(), JournalError> {
        let records = self.records()?;
        let entries: Vec<ChainEntry> = records.iter().map(AuditRecord::chain_entry).collect();
        verify_entries(&entries).map_err(|break_| JournalError::Tamper(break_.to_string()))
    }

    /// Compact the whole journal into an Apache Parquet snapshot and write its
    /// companion sealed `.manifest.json` under the SEBI 8-year retention policy.
    ///
    /// `output = None` writes `audit-{head_seq:010}.parquet` beside the
    /// WAL segments.
    ///
    /// # Errors
    /// Empty journals, replay I/O, or Parquet encoding failures.
    pub fn compact_parquet(&self, output: Option<&Path>) -> Result<PathBuf, JournalError> {
        let (target, _manifest) =
            self.compact_parquet_with_policy(output, &RetentionPolicy::sebi_eight_year())?;
        Ok(target)
    }

    /// Compact the journal into an Apache Parquet snapshot + companion
    /// `.manifest.json` stamped with the provided [`RetentionPolicy`].
    ///
    /// # Errors
    /// Rejects retention windows shorter than SEBI's 8-year minimum, empty
    /// journals, replay I/O failures, or Parquet encoding errors.
    pub fn compact_parquet_with_policy(
        &self,
        output: Option<&Path>,
        policy: &RetentionPolicy,
    ) -> Result<(PathBuf, CompactionManifest), JournalError> {
        if policy.retention_days < SEBI_RETENTION_DAYS {
            return Err(JournalError::RetentionViolation(format!(
                "retention_days {} is below the SEBI 8-year minimum ({SEBI_RETENTION_DAYS} days)",
                policy.retention_days
            )));
        }

        let records = self.records()?;
        let first = records
            .first()
            .ok_or_else(|| JournalError::Parquet("nothing to compact: journal is empty".into()))?;
        let last = records
            .last()
            .ok_or_else(|| JournalError::Parquet("nothing to compact: journal is empty".into()))?;
        let target = output
            .map(Path::to_path_buf)
            .unwrap_or_else(|| self.dir.join(format!("audit-{:010}.parquet", last.seq)));

        let captured_texts: Vec<String> =
            records.iter().map(AuditRecord::captured_at_text).collect();
        let client_id_texts: Vec<String> = records
            .iter()
            .map(AuditRecord::client_order_id_text)
            .collect();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(UInt64Array::from(
                records
                    .iter()
                    .map(|record| Some(record.seq))
                    .collect::<Vec<_>>(),
            )),
            string_column(
                captured_texts
                    .iter()
                    .map(String::as_str)
                    .map(Some)
                    .collect(),
            ),
            string_column(
                client_id_texts
                    .iter()
                    .map(String::as_str)
                    .map(Some)
                    .collect(),
            ),
            string_column(
                records
                    .iter()
                    .map(|r| r.exchange_order_id.as_deref())
                    .collect(),
            ),
            string_column(records.iter().map(|r| Some(r.algo_id.as_str())).collect()),
            string_column(
                records
                    .iter()
                    .map(|r| Some(r.client_account_id.as_str()))
                    .collect(),
            ),
            string_column(
                records
                    .iter()
                    .map(|r| Some(r.client_pan.as_str()))
                    .collect(),
            ),
            string_column(records.iter().map(|r| Some(r.side.as_str())).collect()),
            string_column(records.iter().map(|r| Some(r.product.as_str())).collect()),
            string_column(
                records
                    .iter()
                    .map(|r| Some(r.order_type.as_str()))
                    .collect(),
            ),
            string_column(records.iter().map(|r| Some(r.quantity.as_str())).collect()),
            string_column(records.iter().map(|r| Some(r.price.as_str())).collect()),
            string_column(records.iter().map(|r| Some(r.event.as_label())).collect()),
            string_column(
                system_column(&records)
                    .iter()
                    .map(String::as_str)
                    .map(Some)
                    .collect(),
            ),
            string_column(
                records
                    .iter()
                    .map(|r| Some(r.raw_payload.as_str()))
                    .collect(),
            ),
            string_column(records.iter().map(|r| Some(r.prev_hash.as_str())).collect()),
            string_column(records.iter().map(|r| Some(r.hash.as_str())).collect()),
        ];

        let schema = Arc::new(parquet_schema());
        let batch = RecordBatch::try_new(schema.clone(), columns)
            .map_err(|error| JournalError::Parquet(error.to_string()))?;
        let file = File::create(&target)?;
        let mut writer = ArrowWriter::try_new(file, schema, None)
            .map_err(|error| JournalError::Parquet(error.to_string()))?;
        writer
            .write(&batch)
            .map_err(|error| JournalError::Parquet(error.to_string()))?;
        let out_file = writer
            .into_inner()
            .map_err(|error| JournalError::Parquet(error.to_string()))?;
        out_file.sync_all()?;

        let parquet_sha256 = sha256_file(&target)?;
        let parquet_file = target
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| target.display().to_string());
        let manifest = CompactionManifest {
            schema_version: 1,
            min_seq: first.seq,
            max_seq: last.seq,
            record_count: records.len(),
            genesis_hash: genesis(),
            chain_head_hash: last.hash.clone(),
            parquet_file,
            parquet_sha256,
            earliest_captured_at: first.captured_at,
            latest_captured_at: last.captured_at,
            retain_until: last.captured_at + ChronoDuration::days(policy.retention_days),
            retention_days: policy.retention_days,
        };

        let manifest_path = manifest_path_for(&target);
        let mut mf = File::create(&manifest_path)?;
        serde_json::to_writer_pretty(&mut mf, &manifest)?;
        mf.write_all(b"\n")?;
        mf.sync_all()?;
        if let Some(parent) = target.parent()
            && !parent.as_os_str().is_empty()
        {
            sync_dir(parent)?;
        }

        Ok((target, manifest))
    }

    /// Enforce retention against compacted snapshots inside this journal
    /// directory. Snapshots whose `retain_until > now` are kept untouched.
    ///
    /// # Errors
    /// Refuses any policy below the SEBI 8-year minimum ([`SEBI_RETENTION_DAYS`]),
    /// and propagates I/O or manifest verification failures.
    pub fn prune_expired_compactions(
        &self,
        now: DateTime<Utc>,
        policy: &RetentionPolicy,
    ) -> Result<RetentionPruneReport, JournalError> {
        if policy.retention_days < SEBI_RETENTION_DAYS {
            return Err(JournalError::RetentionViolation(format!(
                "retention_days {0} is below the SEBI 8-year minimum ({SEBI_RETENTION_DAYS} days)",
                policy.retention_days
            )));
        }

        let mut report = RetentionPruneReport::default();
        let mut manifest_paths: Vec<PathBuf> = std::fs::read_dir(&self.dir)?
            .flatten()
            .map(|entry| entry.path())
            .filter(|path| {
                path.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|name| name.ends_with(".parquet.manifest.json"))
            })
            .collect();
        manifest_paths.sort();

        for manifest_path in manifest_paths {
            let manifest: CompactionManifest =
                serde_json::from_reader(File::open(&manifest_path)?)?;
            let parquet_path = manifest_path
                .to_str()
                .and_then(|s| s.strip_suffix(".manifest.json"))
                .map(PathBuf::from)
                .ok_or_else(|| {
                    JournalError::Parquet(format!(
                        "malformed manifest path: {}",
                        manifest_path.display()
                    ))
                })?;
            let effective_retain_until = manifest.latest_captured_at
                + ChronoDuration::days(manifest.retention_days.max(policy.retention_days));
            if now >= effective_retain_until {
                if parquet_path.exists() {
                    std::fs::remove_file(&parquet_path)?;
                }
                std::fs::remove_file(&manifest_path)?;
                report.removed_snapshots.push(parquet_path);
            } else {
                report.retained_snapshots.push(parquet_path);
            }
        }

        Ok(report)
    }
}

/// Companion manifest path for a compacted Parquet snapshot.
#[must_use]
pub fn manifest_path_for(parquet_path: &Path) -> PathBuf {
    let mut os = parquet_path.as_os_str().to_os_string();
    os.push(".manifest.json");
    PathBuf::from(os)
}

/// Verify a Parquet snapshot against its sealed companion `.manifest.json`.
///
/// # Errors
/// Returns [`JournalError::Tamper`] when the file digest does not match
/// `manifest.parquet_sha256`.
pub fn verify_compaction_manifest(
    manifest_path: &Path,
    parquet_path: &Path,
) -> Result<CompactionManifest, JournalError> {
    let manifest: CompactionManifest = serde_json::from_reader(File::open(manifest_path)?)?;
    let actual_sha256 = sha256_file(parquet_path)?;
    if actual_sha256 != manifest.parquet_sha256 {
        return Err(JournalError::Tamper(format!(
            "compaction manifest digest mismatch for {}: expected {}, found {actual_sha256}",
            parquet_path.display(),
            manifest.parquet_sha256
        )));
    }
    Ok(manifest)
}

enum WriterCommand {
    Append {
        captured_at: DateTime<Utc>,
        spec: Box<AuditSpec>,
        reply: oneshot::Sender<Result<AuditRecord, String>>,
    },
    Flush {
        reply: oneshot::Sender<Result<(), String>>,
    },
}

/// Non-blocking async facade over [`AuditJournal`] using a bounded `mpsc`
/// queue and a dedicated OS worker thread with group-commit `sync_data()`.
pub struct AsyncAuditWriter {
    tx: Option<mpsc::Sender<WriterCommand>>,
    worker: Option<JoinHandle<AuditJournal>>,
}

/// Canonical alias matching gap 0009 naming.
pub type AuditWriter = AsyncAuditWriter;

impl AsyncAuditWriter {
    /// Spawn a dedicated background writer thread with default bounded capacity
    /// ([`DEFAULT_AUDIT_QUEUE_CAPACITY`]) and group-commit batch size
    /// ([`DEFAULT_GROUP_COMMIT_BATCH`]).
    #[must_use]
    pub fn spawn(journal: AuditJournal) -> Self {
        Self::spawn_with_config(
            journal,
            DEFAULT_AUDIT_QUEUE_CAPACITY,
            DEFAULT_GROUP_COMMIT_BATCH,
        )
    }

    /// Spawn a dedicated background writer thread with explicit bounded queue
    /// capacity and maximum group-commit batch size.
    ///
    /// # Panics
    /// Panics if the OS refuses thread creation.
    #[must_use]
    pub fn spawn_with_config(
        journal: AuditJournal,
        queue_capacity: usize,
        max_batch_size: usize,
    ) -> Self {
        let cap = queue_capacity.max(1);
        let batch_cap = max_batch_size.max(1);
        let (tx, mut rx) = mpsc::channel::<WriterCommand>(cap);
        let worker = std::thread::Builder::new()
            .name("tantra-audit-writer".to_owned())
            .spawn(move || {
                while let Some(first) = rx.blocking_recv() {
                    let mut commands = Vec::with_capacity(batch_cap);
                    commands.push(first);
                    while commands.len() < batch_cap {
                        match rx.try_recv() {
                            Ok(cmd) => commands.push(cmd),
                            Err(_) => break,
                        }
                    }

                    let mut append_items = Vec::new();
                    let mut append_replies = Vec::new();
                    let mut flush_replies = Vec::new();

                    for cmd in commands {
                        match cmd {
                            WriterCommand::Append {
                                captured_at,
                                spec,
                                reply,
                            } => {
                                append_items.push((captured_at, *spec));
                                append_replies.push(reply);
                            }
                            WriterCommand::Flush { reply } => {
                                flush_replies.push(reply);
                            }
                        }
                    }

                    let batch_result = if append_items.is_empty() {
                        Ok(Vec::new())
                    } else {
                        journal.append_batch(append_items)
                    };

                    match batch_result {
                        Ok(records) => {
                            for (reply, record) in append_replies.into_iter().zip(records) {
                                let _ = reply.send(Ok(record));
                            }
                            for reply in flush_replies {
                                let _ = reply.send(Ok(()));
                            }
                        }
                        Err(err) => {
                            let msg = err.to_string();
                            for reply in append_replies {
                                let _ = reply.send(Err(msg.clone()));
                            }
                            for reply in flush_replies {
                                let _ = reply.send(Err(msg.clone()));
                            }
                        }
                    }
                }
                journal
            })
            .expect("spawn audit writer OS thread");

        Self {
            tx: Some(tx),
            worker: Some(worker),
        }
    }

    /// Submit one audit event to the bounded queue and await its sealed &
    /// fsynced [`AuditRecord`] without blocking any Tokio worker thread.
    ///
    /// # Errors
    /// Returns [`JournalError::WriterClosed`] if shut down, or the underlying
    /// journal error surfaced from the writer thread.
    pub async fn record(
        &self,
        captured_at: DateTime<Utc>,
        spec: AuditSpec,
    ) -> Result<AuditRecord, JournalError> {
        let rx = self.enqueue_record_async(captured_at, spec).await?;
        match rx.await {
            Ok(Ok(record)) => Ok(record),
            Ok(Err(msg)) => Err(JournalError::Io(std::io::Error::other(msg))),
            Err(_) => Err(JournalError::WriterClosed),
        }
    }

    /// Non-blocking enqueue attempt that returns [`JournalError::QueueFull`]
    /// immediately when the bounded channel is saturated.
    ///
    /// # Errors
    /// Returns [`JournalError::QueueFull`] or [`JournalError::WriterClosed`].
    pub fn try_enqueue_record(
        &self,
        captured_at: DateTime<Utc>,
        spec: AuditSpec,
    ) -> Result<oneshot::Receiver<Result<AuditRecord, String>>, JournalError> {
        let tx = self.tx.as_ref().ok_or(JournalError::WriterClosed)?;
        let (reply_tx, reply_rx) = oneshot::channel();
        tx.try_send(WriterCommand::Append {
            captured_at,
            spec: Box::new(spec),
            reply: reply_tx,
        })
        .map_err(|err| match err {
            mpsc::error::TrySendError::Full(_) => JournalError::QueueFull,
            mpsc::error::TrySendError::Closed(_) => JournalError::WriterClosed,
        })?;
        Ok(reply_rx)
    }

    async fn enqueue_record_async(
        &self,
        captured_at: DateTime<Utc>,
        spec: AuditSpec,
    ) -> Result<oneshot::Receiver<Result<AuditRecord, String>>, JournalError> {
        let tx = self.tx.as_ref().ok_or(JournalError::WriterClosed)?;
        let (reply_tx, reply_rx) = oneshot::channel();
        tx.send(WriterCommand::Append {
            captured_at,
            spec: Box::new(spec),
            reply: reply_tx,
        })
        .await
        .map_err(|_| JournalError::WriterClosed)?;
        Ok(reply_rx)
    }

    /// Barrier ensuring all previously queued records have been sealed and
    /// `sync_data()`d on disk.
    ///
    /// # Errors
    /// Returns [`JournalError::WriterClosed`] or any I/O error from the writer thread.
    pub async fn flush(&self) -> Result<(), JournalError> {
        let tx = self.tx.as_ref().ok_or(JournalError::WriterClosed)?;
        let (reply_tx, reply_rx) = oneshot::channel();
        tx.send(WriterCommand::Flush { reply: reply_tx })
            .await
            .map_err(|_| JournalError::WriterClosed)?;
        match reply_rx.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(msg)) => Err(JournalError::Io(std::io::Error::other(msg))),
            Err(_) => Err(JournalError::WriterClosed),
        }
    }

    /// Close the queue, drain all queued records on the background thread, and
    /// return the underlying [`AuditJournal`] once the thread finishes cleanly.
    ///
    /// # Errors
    /// Returns [`JournalError::WriterClosed`] if the writer thread panicked.
    pub async fn shutdown(mut self) -> Result<AuditJournal, JournalError> {
        drop(self.tx.take());
        let handle = self.worker.take().ok_or(JournalError::WriterClosed)?;
        tokio::task::spawn_blocking(move || handle.join())
            .await
            .map_err(|_| JournalError::WriterClosed)?
            .map_err(|_| JournalError::WriterClosed)
    }
}

impl Drop for AsyncAuditWriter {
    fn drop(&mut self) {
        drop(self.tx.take());
        if let Some(handle) = self.worker.take() {
            let _ = handle.join();
        }
    }
}

fn acquire_dir_lock(dir: &Path) -> Result<File, JournalError> {
    let lock_path = dir.join(".journal.lock");
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&lock_path)?;
    match flock(&file, FlockOperation::NonBlockingLockExclusive) {
        Ok(()) => Ok(file),
        Err(errno) if errno == Errno::WOULDBLOCK || errno == Errno::AGAIN => {
            Err(JournalError::Locked(dir.to_path_buf()))
        }
        Err(errno) => Err(JournalError::Io(std::io::Error::from(errno))),
    }
}

fn sync_dir(dir: &Path) -> Result<(), JournalError> {
    let dir_file = File::open(dir)?;
    match dir_file.sync_all() {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::InvalidInput => Ok(()),
        Err(err) => Err(JournalError::Io(err)),
    }
}

fn sha256_file(path: &Path) -> Result<String, JournalError> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0_u8; 8192];
    loop {
        let read = file.read(&mut buf)?;
        if read == 0 {
            break;
        }
        hasher.update(&buf[..read]);
    }
    Ok(hex::encode(hasher.finalize()))
}

/// Load the last segment, truncating a single incomplete/corrupt trailing line
/// (crash-torn tail) and returning `(records, truncated_bytes)`.
fn repair_and_load_last_segment(path: &Path) -> Result<(Vec<AuditRecord>, u64), JournalError> {
    let bytes = std::fs::read(path)?;
    if bytes.is_empty() {
        return Ok((Vec::new(), 0));
    }

    let chunks: Vec<&[u8]> = bytes.split_inclusive(|&b| b == b'\n').collect();
    let total_chunks = chunks.len();
    let mut records = Vec::new();
    let mut valid_end = 0_usize;
    let mut truncated = 0_u64;

    for (idx, chunk) in chunks.into_iter().enumerate() {
        let is_final = idx + 1 == total_chunks;
        let line_str = match std::str::from_utf8(chunk) {
            Ok(s) => s,
            Err(err) if is_final => {
                truncated = (bytes.len() - valid_end) as u64;
                tracing::warn!(
                    segment = %path.display(),
                    truncated_bytes = truncated,
                    %err,
                    "audit WAL torn UTF-8 tail truncated during open"
                );
                truncate_segment_file(path, valid_end as u64)?;
                break;
            }
            Err(err) => {
                return Err(JournalError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("invalid UTF-8 inside sealed WAL segment: {err}"),
                )));
            }
        };

        let trimmed = line_str.trim();
        if trimmed.is_empty() {
            valid_end += chunk.len();
            continue;
        }

        match serde_json::from_str::<AuditRecord>(trimmed) {
            Ok(record) => {
                records.push(record);
                valid_end += chunk.len();
            }
            Err(err) if is_final => {
                truncated = (bytes.len() - valid_end) as u64;
                tracing::warn!(
                    segment = %path.display(),
                    truncated_bytes = truncated,
                    %err,
                    "audit WAL torn trailing record truncated during open"
                );
                truncate_segment_file(path, valid_end as u64)?;
                break;
            }
            Err(err) => return Err(JournalError::Serde(err)),
        }
    }

    Ok((records, truncated))
}

fn truncate_segment_file(path: &Path, len: u64) -> Result<(), JournalError> {
    let file = OpenOptions::new().write(true).open(path)?;
    file.set_len(len)?;
    file.sync_data()?;
    Ok(())
}

fn read_last_record_in_segment(path: &Path) -> Result<Option<AuditRecord>, JournalError> {
    let mut last = None;
    for line in BufReader::new(File::open(path)?).lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        last = Some(serde_json::from_str::<AuditRecord>(&line)?);
    }
    Ok(last)
}

/// Nullable UTF-8 compaction column from pinned record fields.
fn string_column(values: Vec<Option<&str>>) -> ArrayRef {
    Arc::new(StringArray::from(values))
}

/// System identities serialized as JSON strings (one per record).
fn system_column(records: &[AuditRecord]) -> Vec<String> {
    records
        .iter()
        .map(|record| serde_json::to_string(&record.system).unwrap_or_else(|_| "{}".into()))
        .collect()
}

fn segment_name(first_seq: u64) -> String {
    format!("wal-{first_seq:010}.jsonl")
}

/// Sorted `wal-*.jsonl` segment paths (file-name order = journal order).
fn segment_paths(dir: &Path) -> Result<Vec<PathBuf>, JournalError> {
    let mut segments: Vec<PathBuf> = std::fs::read_dir(dir)?
        .flatten()
        .filter(|entry| {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            name.starts_with("wal-") && name.ends_with(".jsonl")
        })
        .map(|entry| entry.path())
        .collect();
    segments.sort();
    Ok(segments)
}

/// The compaction column layout (plan §3.6 fields, one flat table).
fn parquet_schema() -> Schema {
    let utf8 = |name: &str| Field::new(name, DataType::Utf8, true);
    Schema::new(vec![
        Field::new("seq", DataType::UInt64, true),
        utf8("captured_at"),
        utf8("client_order_id"),
        utf8("exchange_order_id"),
        utf8("algo_id"),
        utf8("client_account_id"),
        utf8("client_pan"),
        utf8("side"),
        utf8("product"),
        utf8("order_type"),
        utf8("quantity"),
        utf8("price"),
        utf8("event"),
        utf8("system_meta"),
        utf8("raw_payload"),
        utf8("prev_hash"),
        utf8("hash"),
    ])
}

/// Exposed for tests/manifest checks so callers can recompute expected digest.
#[must_use]
pub fn hash_bytes_hex(bytes: &[u8]) -> String {
    hash_hex(&String::from_utf8_lossy(bytes))
}
