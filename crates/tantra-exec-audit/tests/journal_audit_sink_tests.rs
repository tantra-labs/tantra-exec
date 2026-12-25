use std::path::PathBuf;
use std::sync::Arc;

use chrono::{DateTime, TimeZone, Utc};
use serde_json::{Value, json};
use tantra_exec_audit::{
    AsyncAuditWriter, AuditEvent as JournalEvent, AuditJournal, JournalAuditSink, SystemMeta,
    map_audit_event,
};
use tantra_exec_core::audit::{AuditEvent as CoreAuditEvent, AuditSink, RiskBreachEvent};
use tantra_exec_core::{
    Exchange, FillReport, InstrumentId, OrderAck, OrderRequest, OrderSide, OrderStatus, OrderType,
    Price, Product, Quantity, TimeInForce,
};
use uuid::Uuid;

struct TempJournalDir {
    path: PathBuf,
}

impl TempJournalDir {
    fn new(prefix: &str) -> Self {
        let path = std::env::temp_dir().join(format!("{prefix}-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&path).expect("create temp journal dir");
        Self { path }
    }
}

impl Drop for TempJournalDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn sample_instrument() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "INFY").expect("valid instrument")
}

fn sample_price(text: &str) -> Price {
    Price::from_rupees(text).expect("valid decimal price")
}

fn sample_qty(n: u64) -> Quantity {
    Quantity::from_u64(n)
}

fn sample_order_request() -> OrderRequest {
    serde_json::from_value(json!({
        "client_order_id": Uuid::from_u128(101),
        "correlation_id": Uuid::from_u128(202),
        "algo_id": "ALGO_MOMENTUM_01",
        "client_id": "ACCT_ZERODHA_77",
        "instrument": sample_instrument(),
        "side": OrderSide::Buy,
        "order_type": OrderType::Limit(sample_price("1520.50")),
        "quantity": sample_qty(25),
        "product": Product::Intraday,
        "tif": TimeInForce::Day,
        "tag": "leg-entry",
    }))
    .expect("deserialize sample OrderRequest")
}

fn sample_order_ack(ts: DateTime<Utc>) -> OrderAck {
    serde_json::from_value(json!({
        "client_order_id": Uuid::from_u128(101),
        "correlation_id": Uuid::from_u128(202),
        "order_id": "BRK-7001",
        "exchange_order_id": "NSE-990011",
        "status": OrderStatus::Filled,
        "client_id": "ACCT_ZERODHA_77",
        "timestamp": ts,
    }))
    .expect("deserialize sample OrderAck")
}

fn sample_fill_report(ts: DateTime<Utc>) -> FillReport {
    serde_json::from_value(json!({
        "fill_id": "FILL-8801",
        "order_id": "BRK-7001",
        "client_order_id": Uuid::from_u128(101),
        "correlation_id": Uuid::from_u128(202),
        "algo_id": "ALGO_MOMENTUM_01",
        "client_id": "ACCT_ZERODHA_77",
        "account_id": "ACCT_ZERODHA_77",
        "instrument": sample_instrument(),
        "side": OrderSide::Buy,
        "product": Product::Intraday,
        "quantity": sample_qty(25),
        "price": sample_price("1520.25"),
        "fee": {
            "amount": "0",
            "currency": "Inr"
        },
        "timestamp": ts,
    }))
    .expect("deserialize sample FillReport")
}

fn build_all_eight_events() -> Vec<CoreAuditEvent> {
    let t1 = Utc.with_ymd_and_hms(2026, 5, 4, 9, 15, 10).unwrap();
    let t2 = Utc.with_ymd_and_hms(2026, 5, 4, 9, 15, 11).unwrap();
    let t3 = Utc.with_ymd_and_hms(2026, 5, 4, 9, 15, 12).unwrap();
    let t4 = Utc.with_ymd_and_hms(2026, 5, 4, 9, 15, 13).unwrap();
    let t5 = Utc.with_ymd_and_hms(2026, 5, 4, 9, 15, 14).unwrap();
    let t6 = Utc.with_ymd_and_hms(2026, 5, 4, 9, 15, 15).unwrap();
    let t7 = Utc.with_ymd_and_hms(2026, 5, 4, 9, 15, 16).unwrap();
    let t8 = Utc.with_ymd_and_hms(2026, 5, 4, 9, 15, 17).unwrap();

    let req = sample_order_request();

    vec![
        CoreAuditEvent::OrderAttempt {
            request: Box::new(req.clone()),
            timestamp: t1,
        },
        CoreAuditEvent::BrokerAck {
            request: Box::new(req.clone()),
            ack: Box::new(sample_order_ack(t2)),
            dispatch_duration_us: 1450,
        },
        CoreAuditEvent::Modification {
            algo_id: "ALGO_MOMENTUM_01".to_owned(),
            client_id: "ACCT_ZERODHA_77".to_owned(),
            correlation_id: Uuid::from_u128(202),
            client_order_id: Some(Uuid::from_u128(101)),
            order_id: "BRK-7001".to_owned(),
            instrument: "NSE:INFY".to_owned(),
            new_price: Some(sample_price("1521.00")),
            new_qty: sample_qty(30),
            latency_us: 640,
            timestamp: t3,
        },
        CoreAuditEvent::Cancellation {
            algo_id: "ALGO_MOMENTUM_01".to_owned(),
            client_id: "ACCT_ZERODHA_77".to_owned(),
            correlation_id: Uuid::from_u128(202),
            client_order_id: Some(Uuid::from_u128(101)),
            order_id: "BRK-7001".to_owned(),
            instrument: "NSE:INFY".to_owned(),
            reason: "strategy exit timeout".to_owned(),
            latency_us: 530,
            timestamp: t4,
        },
        CoreAuditEvent::RiskRefusal {
            request: Box::new(req),
            refusal_reason: "daily drawdown breached".to_owned(),
            eval_duration_us: 38,
            timestamp: t5,
        },
        CoreAuditEvent::RiskBreach(RiskBreachEvent {
            ts: t6,
            algo_id: "ALGO_MOMENTUM_01".to_owned(),
            instrument: sample_instrument(),
            refusal_reason: "daily drawdown breached".to_owned(),
            rule_code: "DAILY_DRAWDOWN",
            eval_duration_us: 38,
            requested_qty: Some(sample_qty(25)),
            requested_price: Some(sample_price("1520.50")),
        }),
        CoreAuditEvent::Fill(Box::new(sample_fill_report(t7))),
        CoreAuditEvent::EstimatedFill(Box::new(sample_fill_report(t8))),
    ]
}

#[test]
fn map_audit_event_covers_all_eight_variants_and_preserves_cancellation_identity() {
    let events = build_all_eight_events();
    assert_eq!(events.len(), 8);

    // 1. OrderAttempt -> Placed
    let (ts0, spec0) = map_audit_event(&events[0]).expect("OrderAttempt maps to Some");
    assert_eq!(ts0, events[0].timestamp());
    assert_eq!(spec0.event, JournalEvent::Placed);
    assert_eq!(spec0.client_order_id, Uuid::from_u128(101));
    assert_eq!(spec0.exchange_order_id, None);
    assert_eq!(spec0.algo_id, "ALGO_MOMENTUM_01");
    assert_eq!(spec0.client_account_id, "ACCT_ZERODHA_77");
    let payload0: Value = serde_json::from_str(&spec0.raw_payload).unwrap();
    assert_eq!(payload0["kind"], "order_attempt");

    // 2. BrokerAck -> Placed
    let (ts1, spec1) = map_audit_event(&events[1]).expect("BrokerAck maps to Some");
    assert_eq!(ts1, events[1].timestamp());
    assert_eq!(spec1.event, JournalEvent::Placed);
    assert_eq!(spec1.exchange_order_id.as_deref(), Some("NSE-990011"));
    let payload1: Value = serde_json::from_str(&spec1.raw_payload).unwrap();
    assert_eq!(payload1["kind"], "broker_ack");
    assert_eq!(payload1["broker_order_id"], "BRK-7001");

    // 3. Modification -> Modified
    let (ts2, spec2) = map_audit_event(&events[2]).expect("Modification maps to Some");
    assert_eq!(ts2, events[2].timestamp());
    assert_eq!(spec2.event, JournalEvent::Modified);
    assert_eq!(spec2.client_account_id, "ACCT_ZERODHA_77");
    assert_eq!(spec2.quantity, "30");
    assert_eq!(spec2.price, "1521.00");
    let payload2: Value = serde_json::from_str(&spec2.raw_payload).unwrap();
    assert_eq!(payload2["kind"], "modification");
    assert_eq!(payload2["instrument"], "NSE:INFY");

    // 4. Cancellation -> Cancelled (verify real client_id and instrument)
    let (ts3, spec3) = map_audit_event(&events[3]).expect("Cancellation maps to Some");
    assert_eq!(ts3, events[3].timestamp());
    assert_eq!(spec3.event, JournalEvent::Cancelled);
    assert_eq!(spec3.client_account_id, "ACCT_ZERODHA_77");
    assert_eq!(spec3.algo_id, "ALGO_MOMENTUM_01");
    assert_eq!(spec3.exchange_order_id.as_deref(), Some("BRK-7001"));
    assert_eq!(spec3.order_type, "cancel");
    assert_eq!(spec3.quantity, "0");
    let payload3: Value = serde_json::from_str(&spec3.raw_payload).unwrap();
    assert_eq!(payload3["kind"], "cancellation");
    assert_eq!(payload3["instrument"], "NSE:INFY");
    assert_eq!(payload3["reason"], "strategy exit timeout");

    // 5. RiskRefusal -> Rejected
    let (ts4, spec4) = map_audit_event(&events[4]).expect("RiskRefusal maps to Some");
    assert_eq!(ts4, events[4].timestamp());
    assert_eq!(spec4.event, JournalEvent::Rejected);
    let payload4: Value = serde_json::from_str(&spec4.raw_payload).unwrap();
    assert_eq!(payload4["kind"], "risk_refusal");
    assert_eq!(payload4["refusal_reason"], "daily drawdown breached");

    // 6. RiskBreach -> None
    assert!(map_audit_event(&events[5]).is_none());

    // 7. Fill -> Filled
    let (ts6, spec6) = map_audit_event(&events[6]).expect("Fill maps to Some");
    assert_eq!(ts6, events[6].timestamp());
    assert_eq!(spec6.event, JournalEvent::Filled);
    assert_eq!(spec6.exchange_order_id.as_deref(), Some("BRK-7001"));
    assert_eq!(spec6.quantity, "25");
    assert_eq!(spec6.price, "1520.25");
    let payload6: Value = serde_json::from_str(&spec6.raw_payload).unwrap();
    assert_eq!(payload6["kind"], "fill");
    assert_eq!(payload6["fill_id"], "FILL-8801");

    // 8. EstimatedFill -> None
    assert!(map_audit_event(&events[7]).is_none());
}

#[tokio::test]
async fn journal_audit_sink_seals_six_order_records_and_passes_hash_chain_verify() {
    let dir = TempJournalDir::new("tantra-journal-audit-sink");
    let events = build_all_eight_events();

    {
        let journal =
            AuditJournal::open(&dir.path, SystemMeta::default()).expect("open audit journal");
        let writer = AsyncAuditWriter::spawn(journal);
        let journal_sink = JournalAuditSink::from_writer(writer);
        let sink: Arc<dyn AuditSink> = Arc::new(journal_sink.clone());

        for event in &events {
            sink.record(event)
                .await
                .expect("record through dyn AuditSink");
        }

        journal_sink.flush().await.expect("flush journal sink");
    }

    // Reopen journal after writer shutdown/drop to verify durability and chain integrity.
    let reopened =
        AuditJournal::open(&dir.path, SystemMeta::default()).expect("reopen audit journal");
    reopened.verify().expect("hash chain must verify cleanly");

    let records = reopened.records().expect("load sealed records");
    assert_eq!(records.len(), 6);

    let kinds: Vec<JournalEvent> = records.iter().map(|r| r.event).collect();
    assert_eq!(
        kinds,
        vec![
            JournalEvent::Placed,
            JournalEvent::Placed,
            JournalEvent::Modified,
            JournalEvent::Cancelled,
            JournalEvent::Rejected,
            JournalEvent::Filled,
        ]
    );

    assert_eq!(records[3].client_account_id, "ACCT_ZERODHA_77");
    let cancel_payload: Value = serde_json::from_str(&records[3].raw_payload).unwrap();
    assert_eq!(cancel_payload["instrument"], "NSE:INFY");
}
