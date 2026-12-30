use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, TimeZone, Utc};
use tantra_core::{AlgoId, Currency};
use tantra_exec_core::{
    AuditEvent, AuditSink, AuditSinkError, Exchange, FanOutAuditSink, FillReport, InstrumentId,
    Money, OrderAck, OrderRequest, OrderSide, OrderStatus, OrderType, Price, Product, Quantity,
    RiskBreachEvent, TimeInForce,
};
use tokio::sync::Mutex;
use uuid::Uuid;

struct RecordingSink {
    recorded_timestamps: Mutex<Vec<DateTime<Utc>>>,
    fail_with: Option<AuditSinkError>,
}

impl RecordingSink {
    fn ok() -> Arc<Self> {
        Arc::new(Self {
            recorded_timestamps: Mutex::new(Vec::new()),
            fail_with: None,
        })
    }

    fn failing(err: AuditSinkError) -> Arc<Self> {
        Arc::new(Self {
            recorded_timestamps: Mutex::new(Vec::new()),
            fail_with: Some(err),
        })
    }

    async fn timestamps(&self) -> Vec<DateTime<Utc>> {
        self.recorded_timestamps.lock().await.clone()
    }
}

#[async_trait]
impl AuditSink for RecordingSink {
    async fn record(&self, event: &AuditEvent) -> Result<(), AuditSinkError> {
        self.recorded_timestamps
            .lock()
            .await
            .push(event.timestamp());
        match &self.fail_with {
            Some(err) => Err(err.clone()),
            None => Ok(()),
        }
    }
}

fn sample_instrument() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "RELIANCE").expect("valid instrument")
}

fn sample_price(text: &str) -> Price {
    Price::from_rupees(text).expect("valid decimal price")
}

fn sample_qty(n: u64) -> Quantity {
    Quantity::from_u64(n)
}

fn sample_order_request() -> OrderRequest {
    OrderRequest {
        client_order_id: Uuid::from_u128(1).into(),
        correlation_id: Uuid::from_u128(2).into(),
        algo_id: AlgoId::new("ALGO_ALPHA"),
        client_id: Default::default(),
        instrument: sample_instrument(),
        side: OrderSide::Buy,
        order_type: OrderType::Limit(sample_price("2450.25")),
        quantity: sample_qty(10),
        product: Product::Intraday,
        tif: TimeInForce::Day,
        tag: Some("entry-1".to_owned()),
        trace_context: Default::default(),
        variety: tantra_core::OrderVariety::Regular,
        disclosed_quantity: None,
    }
}

fn sample_order_ack(ts: DateTime<Utc>) -> OrderAck {
    OrderAck {
        client_order_id: Uuid::from_u128(1).into(),
        correlation_id: Uuid::from_u128(2).into(),
        order_id: "BRK-1001".to_owned(),
        exchange_order_id: Some("EXCH-9001".to_owned()),
        status: OrderStatus::Filled,
        client_id: Default::default(),
        trace_context: Default::default(),
        timestamp: ts,
    }
}

fn sample_fill_report(ts: DateTime<Utc>) -> FillReport {
    FillReport {
        fill_id: "FILL-501".to_owned(),
        order_id: "BRK-1001".to_owned(),
        client_order_id: Uuid::from_u128(1).into(),
        correlation_id: Uuid::from_u128(2).into(),
        algo_id: AlgoId::new("ALGO_ALPHA"),
        client_id: Default::default(),
        account_id: Default::default(),
        instrument: sample_instrument(),
        side: OrderSide::Buy,
        product: Product::Intraday,
        quantity: sample_qty(10),
        price: sample_price("2450.00"),
        fee: Money::zero(Currency::Inr),
        fee_breakdown: Default::default(),
        trace_context: Default::default(),
        timestamp: ts,
    }
}

#[tokio::test]
async fn fan_out_audit_sink_writes_to_all_sinks_on_success() {
    let sink_a = RecordingSink::ok();
    let sink_b = RecordingSink::ok();
    let sink_c = RecordingSink::ok();

    let fan_out = FanOutAuditSink::new(vec![
        Arc::clone(&sink_a) as Arc<dyn AuditSink>,
        Arc::clone(&sink_b) as Arc<dyn AuditSink>,
        Arc::clone(&sink_c) as Arc<dyn AuditSink>,
    ]);
    assert_eq!(fan_out.len(), 3);
    assert!(!fan_out.is_empty());
    assert!(format!("{fan_out:?}").contains('3'));

    let ts = Utc.with_ymd_and_hms(2026, 4, 15, 9, 15, 0).unwrap();
    let event = AuditEvent::OrderAttempt {
        request: Box::new(sample_order_request()),
        timestamp: ts,
    };

    fan_out.record(&event).await.expect("all sinks succeed");

    assert_eq!(sink_a.timestamps().await, vec![ts]);
    assert_eq!(sink_b.timestamps().await, vec![ts]);
    assert_eq!(sink_c.timestamps().await, vec![ts]);
}

#[tokio::test]
async fn fan_out_audit_sink_invokes_every_sink_and_returns_first_error() {
    let first_err = AuditSinkError::Unavailable("primary queue saturated".to_owned());
    let third_err = AuditSinkError::Io("disk write error".to_owned());

    let sink_1 = RecordingSink::failing(first_err.clone());
    let sink_2 = RecordingSink::ok();
    let sink_3 = RecordingSink::failing(third_err);

    let fan_out = FanOutAuditSink::new(vec![
        Arc::clone(&sink_1) as Arc<dyn AuditSink>,
        Arc::clone(&sink_2) as Arc<dyn AuditSink>,
        Arc::clone(&sink_3) as Arc<dyn AuditSink>,
    ]);

    let ts = Utc.with_ymd_and_hms(2026, 4, 15, 9, 20, 0).unwrap();
    let event = AuditEvent::OrderAttempt {
        request: Box::new(sample_order_request()),
        timestamp: ts,
    };

    let err = fan_out
        .record(&event)
        .await
        .expect_err("fan-out must surface failure");
    assert_eq!(err, first_err);

    // Every sink must have been invoked despite sink_1 failing first.
    assert_eq!(sink_1.timestamps().await, vec![ts]);
    assert_eq!(sink_2.timestamps().await, vec![ts]);
    assert_eq!(sink_3.timestamps().await, vec![ts]);
}

#[test]
fn audit_event_timestamp_covers_all_eight_variants() {
    let t1 = Utc.with_ymd_and_hms(2026, 4, 15, 9, 15, 1).unwrap();
    let t2 = Utc.with_ymd_and_hms(2026, 4, 15, 9, 15, 2).unwrap();
    let t3 = Utc.with_ymd_and_hms(2026, 4, 15, 9, 15, 3).unwrap();
    let t4 = Utc.with_ymd_and_hms(2026, 4, 15, 9, 15, 4).unwrap();
    let t5 = Utc.with_ymd_and_hms(2026, 4, 15, 9, 15, 5).unwrap();
    let t6 = Utc.with_ymd_and_hms(2026, 4, 15, 9, 15, 6).unwrap();
    let t7 = Utc.with_ymd_and_hms(2026, 4, 15, 9, 15, 7).unwrap();
    let t8 = Utc.with_ymd_and_hms(2026, 4, 15, 9, 15, 8).unwrap();

    let req = sample_order_request();

    let cases: Vec<(AuditEvent, DateTime<Utc>)> = vec![
        (
            AuditEvent::OrderAttempt {
                request: Box::new(req.clone()),
                timestamp: t1,
            },
            t1,
        ),
        (
            AuditEvent::RiskRefusal {
                request: Box::new(req.clone()),
                refusal_reason: "max order notional exceeded".to_owned(),
                eval_duration_us: 42,
                timestamp: t2,
            },
            t2,
        ),
        (
            AuditEvent::RiskBreach(RiskBreachEvent {
                ts: t3,
                algo_id: "ALGO_ALPHA".to_owned(),
                instrument: sample_instrument(),
                refusal_reason: "max order notional exceeded".to_owned(),
                rule_code: "MAX_ORDER_NOTIONAL",
                eval_duration_us: 42,
                requested_qty: Some(sample_qty(10)),
                requested_price: Some(sample_price("2450.25")),
            }),
            t3,
        ),
        (
            AuditEvent::BrokerAck {
                request: Box::new(req),
                ack: Box::new(sample_order_ack(t4)),
                dispatch_duration_us: 1200,
            },
            t4,
        ),
        (
            AuditEvent::Cancellation {
                algo_id: "ALGO_ALPHA".to_owned(),
                client_id: "CLIENT_01".to_owned(),
                correlation_id: Uuid::from_u128(2),
                client_order_id: Some(Uuid::from_u128(1)),
                order_id: "BRK-1001".to_owned(),
                instrument: "NSE:RELIANCE".to_owned(),
                reason: "user cancel".to_owned(),
                latency_us: 850,
                timestamp: t5,
            },
            t5,
        ),
        (
            AuditEvent::Modification {
                algo_id: "ALGO_ALPHA".to_owned(),
                client_id: "CLIENT_01".to_owned(),
                correlation_id: Uuid::from_u128(2),
                client_order_id: Some(Uuid::from_u128(1)),
                order_id: "BRK-1001".to_owned(),
                instrument: "NSE:RELIANCE".to_owned(),
                new_price: Some(sample_price("2455.00")),
                new_qty: sample_qty(15),
                latency_us: 910,
                timestamp: t6,
            },
            t6,
        ),
        (AuditEvent::Fill(Box::new(sample_fill_report(t7))), t7),
        (
            AuditEvent::EstimatedFill(Box::new(sample_fill_report(t8))),
            t8,
        ),
    ];

    assert_eq!(cases.len(), 8);
    for (event, expected_ts) in cases {
        assert_eq!(event.timestamp(), expected_ts);
    }
}
