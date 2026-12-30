//! Unit tests for `WireFeeFields`, `resolve_fill_fees`, and
//! `ReconcilingStream` fee propagation / estimation fallback.

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::Utc;
use rust_decimal::Decimal;
use serde_json::json;

use tantra_core::ports::{FeeEstimateRequest, FeeProduct, FeeSchedulePort, PortResult};
use tantra_core::uuid::Uuid;
use tantra_core::{
    Exchange, FeeBreakdown, InstrumentId, InstrumentKind, Money, OrderAck, OrderRequest, OrderSide,
    OrderStatus, OrderType, Price, Product, Quantity,
};
use tantra_exec_core::{
    BrokerError, BrokerExecutionEvent, BrokerExecutor, BrokerTrade, CorrelationKey,
    ExecutionStream, FillFeeInput, InMemoryOrderCorrelationStore, OrderCorrelationStore,
    OrderSnapshot, ReconcilingStream, WireFeeFields, infer_instrument_kind, map_fee_product,
    resolve_fill_fees,
};

struct FixedFeeEstimator {
    breakdown: FeeBreakdown,
}

impl FeeSchedulePort for FixedFeeEstimator {
    fn schedule_id(&self) -> &str {
        "test-fixed"
    }

    fn estimate_order_fees(&self, _request: &FeeEstimateRequest) -> PortResult<FeeBreakdown> {
        Ok(self.breakdown)
    }
}

fn inr(s: &str) -> Money {
    Money::inr(Decimal::from_str(s).unwrap())
}

fn sample_breakdown() -> FeeBreakdown {
    FeeBreakdown {
        brokerage: inr("20.00"),
        stt: inr("10.50"),
        exchange_charges: inr("3.25"),
        gst: inr("4.19"),
        stamp_duty: inr("1.50"),
        sebi_charges: inr("0.10"),
        dp_charges: inr("0"),
    }
}

#[test]
fn wire_fee_fields_parses_itemized_components_and_computes_total() {
    let payload = json!({
        "brokerage": "20.00",
        "stt": 10.50,
        "exchange_charges": "3.25",
        "gst": 4.19,
        "stamp_duty": "1.50",
        "sebi_charges": "0.10"
    });
    let fields: WireFeeFields = serde_json::from_value(payload).unwrap();
    let (total, bd) = fields.resolve();
    assert_eq!(bd, Some(sample_breakdown()));
    assert_eq!(total, Some(inr("39.54")));
}

#[test]
fn wire_fee_fields_parses_scalar_fee_or_charges_and_ignores_negative() {
    let scalar: WireFeeFields = serde_json::from_value(json!({ "charges": "15.25" })).unwrap();
    assert_eq!(scalar.resolve(), (Some(inr("15.25")), None));

    let neg: WireFeeFields = serde_json::from_value(json!({ "fee": "-5.00" })).unwrap();
    assert_eq!(neg.resolve(), (None, None));
}

#[test]
fn resolve_fill_fees_prefers_broker_over_estimator_and_falls_back_to_zero() {
    let inst = InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap();
    let price = Price::from_rupees("2500.00").unwrap();
    let qty = Quantity::from_u64(10);
    let est = FixedFeeEstimator {
        breakdown: sample_breakdown(),
    };

    // 1. Broker breakdown wins over estimator.
    let broker_bd = FeeBreakdown {
        brokerage: inr("5.00"),
        ..FeeBreakdown::zero(tantra_core::Currency::Inr)
    };
    let (fee, bd) = resolve_fill_fees(FillFeeInput {
        broker_fee: None,
        broker_breakdown: Some(broker_bd),
        estimator: Some(&est),
        instrument: &inst,
        side: OrderSide::Buy,
        price,
        quantity: qty,
        product: Product::Delivery,
    });
    assert_eq!(fee, inr("5.00"));
    assert_eq!(bd, Some(broker_bd));

    // 2. Estimator fills in when broker payload has no fees.
    let (fee, bd) = resolve_fill_fees(FillFeeInput {
        broker_fee: None,
        broker_breakdown: None,
        estimator: Some(&est),
        instrument: &inst,
        side: OrderSide::Buy,
        price,
        quantity: qty,
        product: Product::Delivery,
    });
    assert_eq!(fee, inr("39.54"));
    assert_eq!(bd, Some(sample_breakdown()));

    // 3. Explicit zero fallback when neither broker nor estimator supplies fees.
    let (fee, bd) = resolve_fill_fees(FillFeeInput {
        broker_fee: None,
        broker_breakdown: None,
        estimator: None,
        instrument: &inst,
        side: OrderSide::Buy,
        price,
        quantity: qty,
        product: Product::Delivery,
    });
    assert_eq!(fee, Money::zero_inr());
    assert_eq!(bd, None);
}

#[test]
fn infer_instrument_kind_and_product_mapping() {
    let eq = InstrumentId::try_new(Exchange::Nse, "INFY").unwrap();
    let fut = InstrumentId::try_new(Exchange::Nfo, "NIFTY26DECFUT").unwrap();
    let opt = InstrumentId::try_new(Exchange::Nfo, "NIFTY26DEC24000CE").unwrap();

    assert_eq!(infer_instrument_kind(&eq), InstrumentKind::Equity);
    assert_eq!(infer_instrument_kind(&fut), InstrumentKind::Future);
    assert_eq!(infer_instrument_kind(&opt), InstrumentKind::Option);

    assert_eq!(
        map_fee_product(Product::Delivery, InstrumentKind::Equity),
        FeeProduct::Delivery
    );
    assert_eq!(
        map_fee_product(Product::Intraday, InstrumentKind::Equity),
        FeeProduct::Intraday
    );
    assert_eq!(
        map_fee_product(Product::Normal, InstrumentKind::Future),
        FeeProduct::Carryforward
    );
}

struct EmptyStream;

#[async_trait]
impl ExecutionStream for EmptyStream {
    async fn next_event(&mut self) -> Result<BrokerExecutionEvent, BrokerError> {
        std::future::pending().await
    }
}

struct MockReconcileBroker {
    snapshots: Vec<OrderSnapshot>,
    trades: HashMap<String, Vec<BrokerTrade>>,
}

#[async_trait]
impl BrokerExecutor for MockReconcileBroker {
    fn name(&self) -> &str {
        "mock-reconcile"
    }
    async fn place_order(&self, _order: OrderRequest) -> Result<OrderAck, BrokerError> {
        unreachable!()
    }
    async fn cancel_order(&self, _order_id: &str) -> Result<(), BrokerError> {
        unreachable!()
    }
    async fn modify_order(
        &self,
        _order_id: &str,
        _new_price: Option<Price>,
        _new_quantity: Option<Quantity>,
    ) -> Result<OrderAck, BrokerError> {
        unreachable!()
    }
    async fn get_order_status(&self, _order_id: &str) -> Result<OrderStatus, BrokerError> {
        Ok(OrderStatus::Filled)
    }
    async fn fetch_order_book(&self) -> Result<Vec<OrderSnapshot>, BrokerError> {
        Ok(self.snapshots.clone())
    }
    async fn fetch_trades(&self, order_id: &str) -> Result<Vec<BrokerTrade>, BrokerError> {
        self.trades
            .get(order_id)
            .cloned()
            .ok_or_else(|| BrokerError::InvalidRequest("no trades".into()))
    }
}

#[tokio::test]
async fn reconciling_stream_propagates_trade_fees_and_uses_estimator_fallback() {
    let cid1 = Uuid::new_v4();
    let cid2 = Uuid::new_v4();
    let inst = InstrumentId::try_new(Exchange::Nse, "TCS").unwrap();
    let now = Utc::now();

    let snap1 = OrderSnapshot {
        order_id: "ORD1".into(),
        client_order_id: Some(cid1),
        exchange_order_id: None,
        tag: None,
        instrument: inst.clone(),
        side: OrderSide::Buy,
        order_type: OrderType::Limit(Price::from_rupees("3500.00").unwrap()),
        quantity: Quantity::from_u64(5),
        filled_quantity: Quantity::from_u64(5),
        price: Some(Price::from_rupees("3500.00").unwrap()),
        trigger_price: None,
        status: OrderStatus::Filled,
        product: Some(Product::Delivery),
        timestamp: now,
        average_price: Some(Price::from_rupees("3500.00").unwrap()),
    };
    let snap2 = OrderSnapshot {
        order_id: "ORD2".into(),
        client_order_id: Some(cid2),
        exchange_order_id: None,
        tag: None,
        instrument: inst,
        side: OrderSide::Sell,
        order_type: OrderType::Market,
        quantity: Quantity::from_u64(2),
        filled_quantity: Quantity::from_u64(2),
        price: None,
        trigger_price: None,
        status: OrderStatus::Filled,
        product: Some(Product::Intraday),
        timestamp: now,
        average_price: Some(Price::from_rupees("3510.00").unwrap()),
    };

    let trade_bd = FeeBreakdown {
        brokerage: inr("12.00"),
        ..FeeBreakdown::zero(tantra_core::Currency::Inr)
    };
    let mut trades = HashMap::new();
    trades.insert(
        "ORD1".to_string(),
        vec![BrokerTrade {
            trade_id: "T1".into(),
            order_id: "ORD1".into(),
            price: Price::from_rupees("3500.00").unwrap(),
            quantity: Quantity::from_u64(5),
            timestamp: now,
            fee: Some(inr("12.00")),
            fee_breakdown: Some(trade_bd),
        }],
    );

    let broker = Arc::new(MockReconcileBroker {
        snapshots: vec![snap1, snap2],
        trades,
    });
    let store = Arc::new(InMemoryOrderCorrelationStore::default());
    store
        .record(&CorrelationKey::new("acct", "ORD1"), cid1)
        .unwrap();
    store
        .record(&CorrelationKey::new("acct", "ORD2"), cid2)
        .unwrap();

    let est = Arc::new(FixedFeeEstimator {
        breakdown: sample_breakdown(),
    });
    let mut rs = ReconcilingStream::new(EmptyStream, broker, store, "acct").with_fee_estimator(est);

    let ev1 = rs.next_event().await.unwrap();
    match ev1 {
        BrokerExecutionEvent::Fill(fill) => {
            assert_eq!(fill.order_id, "ORD1");
            assert_eq!(fill.fee, inr("12.00"));
            assert_eq!(fill.fee_breakdown, Some(trade_bd));
        }
        other => panic!("expected Fill for ORD1, got {other:?}"),
    }

    let ev2 = rs.next_event().await.unwrap();
    match ev2 {
        BrokerExecutionEvent::Fill(fill) => {
            assert_eq!(fill.order_id, "ORD2");
            assert_eq!(fill.fee, inr("39.54"));
            assert_eq!(fill.fee_breakdown, Some(sample_breakdown()));
        }
        other => panic!("expected Fill for ORD2, got {other:?}"),
    }
}
