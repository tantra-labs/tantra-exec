//! M5 & gap 0009 journal tests: fsynced appends, restart continuity,
//! tamper evidence across every field, torn-tail crash recovery, advisory
//! directory locking, async group-commit writer, PAN tokenization, Parquet
//! compaction + sealed manifest + 8-year SEBI retention.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;

use arrow::array::StringArray;
use chrono::{DateTime, Duration as ChronoDuration, TimeZone, Utc};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use uuid::Uuid;

use tantra_exec_audit::{
    AsyncAuditWriter, AuditEvent, AuditJournal, AuditSpec, JournalError, RetentionPolicy,
    SEBI_RETENTION_DAYS, SystemMeta, genesis, manifest_path_for, tokenize_pan,
    verify_compaction_manifest,
};

fn tmp_root() -> PathBuf {
    std::env::temp_dir().join(format!("tantra-audit-test-{}", Uuid::new_v4().simple()))
}

fn spec(client_order_id: Uuid, payload: &str, exchange: Option<&str>) -> AuditSpec {
    AuditSpec {
        client_order_id,
        exchange_order_id: exchange.map(str::to_owned),
        algo_id: "ALGO-SEBI-0001".into(),
        client_account_id: "ACCT-1001".into(),
        client_pan: "AAAPA1234F".into(),
        side: "BUY".into(),
        product: "MIS".into(),
        order_type: "LIMIT".into(),
        quantity: "10".into(),
        price: "500.50".into(),
        event: AuditEvent::Placed,
        raw_payload: payload.into(),
    }
}

fn at(micros: i64) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap() + ChronoDuration::microseconds(micros)
}

fn meta() -> SystemMeta {
    SystemMeta::new(
        Some("203.0.113.9".into()),
        Some("10.0.0.9".into()),
        Some("aa:bb:cc:dd:ee:ff".into()),
        Some(9090),
        Some("tantra-host".into()),
    )
}

fn wal_segments(dir: &std::path::Path) -> Vec<PathBuf> {
    let mut paths: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap()
        .flatten()
        .filter(|entry| {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            name.starts_with("wal-") && name.ends_with(".jsonl")
        })
        .map(|entry| entry.path())
        .collect();
    paths.sort();
    paths
}

#[test]
fn append_seals_chain_tokenizes_pan_and_reopen_continues() {
    let dir = tmp_root();
    let journal = AuditJournal::open(&dir, meta()).unwrap();
    assert_eq!(journal.seq(), 0, "fresh journal starts at genesis");

    let first_id = Uuid::new_v4();
    let first = journal
        .append(at(1_000), spec(first_id, "place-req-body", Some("EXO-100")))
        .unwrap();
    assert_eq!(first.seq, 1);
    assert_eq!(first.chain_version, 2);
    assert_eq!(first.prev_hash, genesis(), "entry 1 anchors at genesis");
    assert_eq!(first.hash.len(), 64);
    assert_eq!(first.client_pan, tokenize_pan("AAAPA1234F"));
    assert!(!first.client_pan.contains("AAAPA1234F"));
    assert_eq!(first.system.local_ip(), Some("10.0.0.9"));
    assert_eq!(first.system.port(), Some(9090));

    let second = journal
        .append(at(2_000), spec(Uuid::new_v4(), "modify-req-body", None))
        .unwrap();
    assert_eq!(second.seq, 2);
    assert_eq!(
        second.prev_hash, first.hash,
        "chain links to the sealed tip"
    );
    assert_eq!(journal.records().unwrap().len(), 2);

    // Prove plaintext PAN never landed on disk.
    for seg in wal_segments(&dir) {
        let on_disk = fs::read_to_string(seg).unwrap();
        assert!(!on_disk.contains("AAAPA1234F"));
    }

    drop(journal);

    // Reopen replays segments and the sequence/chain head persists.
    let reopened = AuditJournal::open(&dir, meta()).unwrap();
    assert_eq!(reopened.seq(), 2);
    let third = reopened
        .append(at(3_000), spec(Uuid::new_v4(), "cancel-req-body", None))
        .unwrap();
    assert_eq!(third.seq, 3, "reopened journal continues numbering");
    assert_eq!(
        third.prev_hash, second.hash,
        "reopened journal continues the chain"
    );
    reopened.verify().expect("reopened journal tamper-evident");
}

#[test]
fn concurrent_open_is_refused_by_exclusive_lock() {
    let dir = tmp_root();
    let first = AuditJournal::open(&dir, meta()).unwrap();
    match AuditJournal::open(&dir, meta()) {
        Err(JournalError::Locked(locked_dir)) => assert_eq!(locked_dir, dir),
        Ok(_) => panic!("second open must fail with Locked"),
        Err(other) => panic!("expected Locked, got {other:?}"),
    }
    drop(first);

    // Lock is released once the first handle drops.
    let second = AuditJournal::open(&dir, meta()).unwrap();
    assert_eq!(second.seq(), 0);
}

#[test]
fn tampered_segment_fails_verification_including_order_fields() {
    let dir = tmp_root();
    let journal = AuditJournal::open(&dir, meta()).unwrap();
    journal
        .append(at(1), spec(Uuid::new_v4(), "place-req-body", None))
        .unwrap();
    journal
        .append(at(2), spec(Uuid::new_v4(), "second-body", None))
        .unwrap();
    drop(journal);

    // Rewrite quantity (previously unhashed in v1!) inside the segment.
    let segments = wal_segments(&dir);
    assert!(!segments.is_empty(), "fixture must journal a segment");
    for segment in &segments {
        let text = fs::read_to_string(segment).unwrap();
        fs::write(
            segment,
            text.replacen("\"quantity\":\"10\"", "\"quantity\":\"999\"", 1),
        )
        .unwrap();
    }

    match AuditJournal::open(&dir, meta()) {
        Err(JournalError::Tamper(message)) => {
            assert!(
                message.contains("sequence 1"),
                "first break reported: {message}"
            );
        }
        Ok(forged) => match forged.verify() {
            Err(JournalError::Tamper(message)) => assert!(message.contains("sequence 1")),
            other => panic!("expected Tamper evidence, got {other:?}"),
        },
        Err(other) => panic!("expected Tamper evidence, got {other:?}"),
    }
}

#[test]
fn earlier_segment_tamper_is_caught_by_verify() {
    let dir = tmp_root();
    let journal = AuditJournal::open(&dir, meta())
        .unwrap()
        .with_segment_rotation(2);
    for tick in 0..4 {
        journal
            .append(at(tick as i64), spec(Uuid::new_v4(), "body", None))
            .unwrap();
    }
    drop(journal);

    // Tamper only segment 1 (`wal-0000000001.jsonl`); `open()` verifies last
    // segment cleanly (O(segment_size)), and `verify()` catches segment 1.
    let segments = wal_segments(&dir);
    assert_eq!(segments.len(), 2);
    let seg1_text = fs::read_to_string(&segments[0]).unwrap();
    fs::write(
        &segments[0],
        seg1_text.replace("\"price\":\"500.50\"", "\"price\":\"1.00\""),
    )
    .unwrap();

    let reopened = AuditJournal::open(&dir, meta()).expect("last segment intact");
    assert!(matches!(reopened.verify(), Err(JournalError::Tamper(_))));
}

#[test]
fn torn_tail_from_simulated_crash_is_truncated_on_open() {
    let dir = tmp_root();
    let journal = AuditJournal::open(&dir, meta()).unwrap();
    let first = journal
        .append(at(10), spec(Uuid::new_v4(), "ok-1", Some("EX-1")))
        .unwrap();
    let second = journal
        .append(at(20), spec(Uuid::new_v4(), "ok-2", Some("EX-2")))
        .unwrap();
    drop(journal);

    // Simulate power loss leaving a partial/unterminated JSON line at EOF.
    let seg = wal_segments(&dir).pop().unwrap();
    let mut f = OpenOptions::new().append(true).open(&seg).unwrap();
    let garbage = b"{\"chain_version\":2,\"seq\":3,\"captured_at\":\"2026-01-01T";
    f.write_all(garbage).unwrap();
    f.sync_data().unwrap();
    drop(f);

    let recovered = AuditJournal::open(&dir, meta()).expect("torn tail repaired on open");
    assert_eq!(recovered.repaired_tail_bytes(), garbage.len() as u64);
    assert_eq!(recovered.seq(), 2);
    assert_eq!(recovered.records().unwrap().len(), 2);

    let third = recovered
        .append(at(30), spec(Uuid::new_v4(), "ok-3", Some("EX-3")))
        .unwrap();
    assert_eq!(third.seq, 3);
    assert_eq!(third.prev_hash, second.hash);
    assert_eq!(first.seq, 1);
    recovered.verify().expect("repaired journal verifies");
}

#[tokio::test]
async fn async_audit_writer_batches_and_applies_backpressure() {
    let dir = tmp_root();
    let journal = AuditJournal::open(&dir, meta()).unwrap();
    let writer = AsyncAuditWriter::spawn_with_config(journal, 8, 4);

    let mut receivers = Vec::new();
    for i in 0..6 {
        let mut s = spec(Uuid::new_v4(), &format!("async-{i}"), None);
        s.client_pan = "BBBPB5678G".into();
        receivers.push(writer.try_enqueue_record(at(i as i64 * 10), s).unwrap());
    }
    for (idx, rx) in receivers.into_iter().enumerate() {
        let rec = rx.await.unwrap().unwrap();
        assert_eq!(rec.seq, (idx + 1) as u64);
        assert_eq!(rec.client_pan, tokenize_pan("BBBPB5678G"));
    }

    let seventh = writer
        .record(at(60), spec(Uuid::new_v4(), "async-6", None))
        .await
        .unwrap();
    assert_eq!(seventh.seq, 7);
    writer.flush().await.unwrap();

    let journal = writer.shutdown().await.unwrap();
    assert_eq!(journal.seq(), 7);
    journal
        .verify()
        .expect("async group-committed journal verifies");
}

#[test]
fn segments_rotate_and_replay_in_order() {
    let dir = tmp_root();
    let journal = AuditJournal::open(&dir, meta())
        .unwrap()
        .with_segment_rotation(2);
    for tick in 0..5 {
        journal
            .append(at(tick as i64), spec(Uuid::new_v4(), "payload", None))
            .unwrap();
    }
    assert_eq!(
        wal_segments(&dir).len(),
        3,
        "5 records at rotation 2 → 3 segments"
    );
    assert_eq!(
        journal.records().unwrap().len(),
        5,
        "replay preserves order"
    );
    journal
        .verify()
        .expect("rotated journal verifies end-to-end");
}

#[test]
fn compaction_writes_parquet_sealed_manifest_and_enforces_sebi_retention() {
    let dir = tmp_root();
    let journal = AuditJournal::open(&dir, meta()).unwrap();
    let first_id = Uuid::new_v4();
    journal
        .append(at(10), spec(first_id, "place-req-body", Some("EXO-100")))
        .unwrap();
    journal
        .append(at(20), spec(Uuid::new_v4(), "modify-req-body", None))
        .unwrap();

    let snapshot = journal.compact_parquet(None).unwrap();
    assert_eq!(
        snapshot.file_name().unwrap().to_string_lossy(),
        "audit-0000000002.parquet",
        "default name is the head seq"
    );

    // Manifest verifies cleanly against the Parquet snapshot.
    let manifest_path = manifest_path_for(&snapshot);
    let manifest = verify_compaction_manifest(&manifest_path, &snapshot).unwrap();
    assert_eq!(manifest.min_seq, 1);
    assert_eq!(manifest.max_seq, 2);
    assert_eq!(manifest.record_count, 2);
    assert_eq!(manifest.retention_days, SEBI_RETENTION_DAYS);

    // Read the snapshot back through the plain arrow reader path (and confirm tokenized PAN).
    let file = fs::File::open(&snapshot).unwrap();
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    assert_eq!(builder.schema().fields().len(), 17, "flat §3.6 column set");
    let reader = builder.build().unwrap();
    let mut rows = 0;
    let mut first_client_id = String::new();
    let mut first_pan = String::new();
    for batch in reader {
        let batch = batch.unwrap();
        rows += batch.num_rows();
        let ids = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let pans = batch
            .column(6)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        first_client_id = ids.value(0).to_owned();
        first_pan = pans.value(0).to_owned();
    }
    assert_eq!(rows, 2);
    assert_eq!(first_client_id, first_id.to_string());
    assert_eq!(first_pan, tokenize_pan("AAAPA1234F"));

    // Retention shorter than 8 years is refused.
    assert!(matches!(
        RetentionPolicy::with_minimum_sebi(365),
        Err(JournalError::RetentionViolation(_))
    ));
    let sebi = RetentionPolicy::sebi_eight_year();

    // Within 8 years: nothing pruned.
    let within_window = journal
        .prune_expired_compactions(at(20) + ChronoDuration::days(365), &sebi)
        .unwrap();
    assert!(within_window.removed_snapshots.is_empty());
    assert!(snapshot.exists());

    // After 8 years: expired archive pruned cleanly.
    let past_window = journal
        .prune_expired_compactions(
            at(20) + ChronoDuration::days(SEBI_RETENTION_DAYS + 1),
            &sebi,
        )
        .unwrap();
    assert_eq!(past_window.removed_snapshots, vec![snapshot.clone()]);
    assert!(!snapshot.exists());
    assert!(!manifest_path.exists());

    // An explicit output path is honored.
    let custom = dir.join("custom-snapshot.parquet");
    let written = journal.compact_parquet(Some(&custom)).unwrap();
    assert_eq!(written, custom);
    assert!(custom.exists());
    assert!(manifest_path_for(&custom).exists());
}

#[test]
fn compaction_refuses_an_empty_journal() {
    let dir = tmp_root();
    let journal = AuditJournal::open(&dir, meta()).unwrap();
    match journal.compact_parquet(None) {
        Err(JournalError::Parquet(message)) => {
            assert!(message.contains("nothing to compact"), "{message}")
        }
        other => panic!("expected Parquet(nothing to compact), got {other:?}"),
    }
}
