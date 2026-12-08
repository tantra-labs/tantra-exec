//! M5 & gap 0009 hash-chain tests: genesis anchor, golden v1/v2 vectors,
//! PAN tokenization, chain linking, and field-tamper proptests.

use chrono::{TimeZone, Utc};
use proptest::prelude::*;
use uuid::Uuid;

use tantra_exec_audit::{
    AuditEvent, AuditRecord, CHAIN_VERSION_V1, CHAIN_VERSION_V2, ChainBreak, ChainLink, SystemMeta,
    chain_hash, chain_hash_v2, genesis, hash_hex, tokenize_pan, verify_chain, verify_entries,
};

fn sealed_link(prev: &str, timestamp: &str, id: &str, payload: &str) -> ChainLink {
    ChainLink {
        prev_hash: prev.to_owned(),
        timestamp: timestamp.to_owned(),
        client_order_id: id.to_owned(),
        payload: payload.to_owned(),
        hash: chain_hash(prev, timestamp, id, payload),
    }
}

fn sample_v2_record(seq: u64, prev: String) -> AuditRecord {
    AuditRecord {
        chain_version: CHAIN_VERSION_V2,
        seq,
        captured_at: Utc.with_ymd_and_hms(2026, 2, 1, 9, 15, 0).unwrap(),
        client_order_id: Uuid::from_u128(0x1111_2222_3333_4444_5555_6666_7777_8888 + seq as u128),
        exchange_order_id: Some(format!("EX-{seq}")),
        algo_id: "ALGO-001".into(),
        client_account_id: "ACCT-42".into(),
        client_pan: tokenize_pan("AAAPA1234F"),
        side: "BUY".into(),
        product: "NRML".into(),
        order_type: "LIMIT".into(),
        quantity: "50".into(),
        price: "250.25".into(),
        event: AuditEvent::Placed,
        system: SystemMeta::new(
            Some("198.51.100.1".into()),
            Some("10.1.0.2".into()),
            Some("aa:bb:cc:dd:ee:01".into()),
            Some(8443),
            Some("exec-node-1".into()),
        ),
        raw_payload: "{\"ok\":true}".into(),
        prev_hash: String::new(),
        hash: String::new(),
    }
    .finalize(prev)
}

#[test]
fn genesis_is_deterministic_hex_root() {
    assert_eq!(
        genesis(),
        genesis(),
        "chain root must be a fixed well-known value"
    );
    let root = genesis();
    assert_eq!(root.len(), 64, "SHA-256 renders as 64 hex chars");
    assert!(root.bytes().all(|byte| byte.is_ascii_hexdigit()));
    assert_ne!(
        genesis(),
        hash_hex("tantra-audit-genesis-v2"),
        "seed matters"
    );
}

#[test]
fn golden_chain_vectors_v1_and_v2() {
    let genesis_hash = genesis();
    let expected_gen = hash_hex("tantra-audit-genesis-v1");
    assert_eq!(genesis_hash, expected_gen);

    // Golden v1 vector (backwards-compatible 4-field formula).
    let v1 = chain_hash(
        &genesis_hash,
        "2026-01-01T00:00:00.000001Z",
        "00000000-0000-0000-0000-000000000001",
        "payload-v1",
    );
    assert_eq!(
        v1,
        hash_hex(&format!(
            "{expected_gen}|2026-01-01T00:00:00.000001Z|00000000-0000-0000-0000-000000000001|payload-v1"
        ))
    );

    // Legacy JSON line without `chain_version` deserializes as v1 and verifies.
    let v1_json = serde_json::json!({
        "seq": 1,
        "captured_at": "2026-01-01T00:00:00.000001Z",
        "client_order_id": "00000000-0000-0000-0000-000000000001",
        "exchange_order_id": null,
        "algo_id": "ALGO-1",
        "client_account_id": "ACCT-1",
        "client_pan": "pan:deadbeef",
        "side": "BUY",
        "product": "CNC",
        "order_type": "LIMIT",
        "quantity": "1",
        "price": "100.00",
        "event": "placed",
        "system": {},
        "raw_payload": "payload-v1",
        "prev_hash": genesis_hash,
        "hash": v1,
    })
    .to_string();
    let legacy: AuditRecord = serde_json::from_str(&v1_json).unwrap();
    assert_eq!(legacy.chain_version, CHAIN_VERSION_V1);

    // Golden v2 vector binding all record fields + mixed v1->v2 chain verification.
    let rec2 = sample_v2_record(2, legacy.hash.clone());
    assert_eq!(rec2.chain_version, CHAIN_VERSION_V2);
    let expected_v2 = chain_hash_v2(
        &legacy.hash,
        &[
            "2",
            "2026-02-01T09:15:00.000000Z",
            "11112222-3333-4444-5555-66667777888a",
            "1:EX-2",
            "ALGO-001",
            "ACCT-42",
            &tokenize_pan("AAAPA1234F"),
            "BUY",
            "NRML",
            "LIMIT",
            "50",
            "250.25",
            "placed",
            "1:198.51.100.1",
            "1:10.1.0.2",
            "1:aa:bb:cc:dd:ee:01",
            "1:8443",
            "1:exec-node-1",
            "{\"ok\":true}",
        ],
    );
    assert_eq!(rec2.hash, expected_v2);
    verify_entries(&[legacy.chain_entry(), rec2.chain_entry()])
        .expect("mixed v1 -> v2 chain must verify");
}

#[test]
fn pan_tokenization_is_deterministic_idempotent_and_non_plaintext() {
    let tok = tokenize_pan("AAAPA1234F");
    assert!(tok.starts_with("pan:"));
    assert_eq!(tok.len(), 68);
    assert!(!tok.contains("AAAPA1234F"));
    assert_eq!(tok, tokenize_pan(" AAAPA1234F "));
    assert_eq!(
        tok,
        tokenize_pan(&tok),
        "already-tokenized PAN is idempotent"
    );
    assert_eq!(tokenize_pan(""), "");
}

#[test]
fn chain_hash_is_deterministic_and_field_sensitive() {
    let first = chain_hash(&genesis(), "ts-1", "client-1", "raw");
    assert_eq!(first, chain_hash(&genesis(), "ts-1", "client-1", "raw"));
    assert_ne!(
        first,
        chain_hash(&genesis(), "ts-1", "client-1", "RAW"),
        "payload order"
    );
    assert_ne!(
        first,
        chain_hash(&genesis(), "ts-2", "client-1", "raw"),
        "timestamp order"
    );
    assert_ne!(
        first,
        chain_hash(&genesis(), "ts-1", "client-2", "raw"),
        "order id order"
    );
    assert_ne!(
        chain_hash(&genesis(), "x|y", "z", "p"),
        chain_hash(&genesis(), "x", "y|z", "p")
    );
}

#[test]
fn sealed_chain_passes_verification() {
    let link1 = sealed_link(
        &genesis(),
        "2026-01-01T00:00:00.000001Z",
        "id-1",
        "payload-1",
    );
    let link2 = sealed_link(
        &link1.hash,
        "2026-01-01T00:00:00.000002Z",
        "id-2",
        "payload-2",
    );
    let link3 = sealed_link(
        &link2.hash,
        "2026-01-01T00:00:00.000003Z",
        "id-3",
        "payload-3",
    );
    assert_ne!(link3.hash, link2.hash, "every entry links forward");
    verify_chain(&[link1, link2, link3]).expect("sealed chain must verify");
    verify_chain(&[]).expect("empty chain is trivially valid");
}

#[test]
fn tampered_payload_breaks_the_chain_at_the_right_seq() {
    let link1 = sealed_link(&genesis(), "t1", "id-1", "payload-1");
    let link2 = sealed_link(&link1.hash, "t2", "id-2", "payload-2");
    let mut forged = link2.clone();
    forged.payload = "payload-2-TAMPERED".into();
    match verify_chain(&[link1, forged]) {
        Err(ChainBreak::BrokenLink { seq, .. }) => assert_eq!(seq, 2, "first break reported"),
        other => panic!("expected BrokenLink, got {other:?}"),
    }
}

#[test]
fn forged_genesis_anchor_is_flagged() {
    let mut link = sealed_link(&genesis(), "t1", "id-1", "payload-1");
    link.prev_hash = hash_hex("forged-root");
    match verify_chain(&[link]) {
        Err(ChainBreak::GenesisMismatch { seq, .. }) => assert_eq!(seq, 1),
        other => panic!("expected GenesisMismatch, got {other:?}"),
    }
}

proptest! {
    #[test]
    fn tampering_any_record_field_fails_v2_verification(
        field_idx in 0_usize..17,
        suffix in "[A-Za-z0-9_|\\\\]{1,12}",
    ) {
        let base = sample_v2_record(1, genesis());
        let mut tampered = base.clone();
        match field_idx {
            0 => tampered.seq = 999,
            1 => tampered.captured_at += chrono::Duration::microseconds(1),
            2 => tampered.client_order_id = Uuid::from_u128(base.client_order_id.as_u128().wrapping_add(1)),
            3 => tampered.exchange_order_id = Some(format!("TAMPER-{suffix}")),
            4 => tampered.algo_id.push_str(&suffix),
            5 => tampered.client_account_id.push_str(&suffix),
            6 => tampered.client_pan.push_str(&suffix),
            7 => tampered.side = "SELL".into(),
            8 => tampered.product = "MIS".into(),
            9 => tampered.order_type = "MARKET".into(),
            10 => tampered.quantity.push_str(&suffix),
            11 => tampered.price.push_str(&suffix),
            12 => tampered.event = AuditEvent::Cancelled,
            13 => tampered.system = SystemMeta::new(Some(format!("192.0.2.{suffix}")), None, None, None, None),
            14 => tampered.raw_payload.push_str(&suffix),
            15 => tampered.prev_hash = hash_hex(&suffix),
            16 => tampered.hash = hash_hex(&format!("forged-{suffix}")),
            _ => unreachable!(),
        }

        let res = verify_entries(&[tampered.chain_entry()]);
        prop_assert!(res.is_err(), "tampering field {field_idx} must break verification");
    }
}
