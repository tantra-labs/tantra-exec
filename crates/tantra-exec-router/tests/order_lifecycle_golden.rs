//! Root gap 0010 step 7: golden wire tags and outcome-unknown recovery.

mod common;

use std::sync::Arc;

use chrono::{DateTime, Utc};
use common::{MockBroker, Script};
use serde_json::Value;
use tantra_core::{OrderRequest, OrderStatus, Quantity};
use tantra_exec_core::{BrokerExecutor, OrderSnapshot, OrderTag, ProductType};
use tantra_exec_router::{BrokerCostModel, ResilientRouter, SorConfig};

const FIXTURE: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../tantra-core/schema/golden/order_lifecycle_golden.json"
));

fn fixture() -> (Value, OrderRequest, DateTime<Utc>) {
    let fx: Value = serde_json::from_str(FIXTURE).unwrap();
    let req = serde_json::from_value(fx["order_request"].clone()).unwrap();
    let ts = fx["ts"].as_str().unwrap().parse().unwrap();
    (fx, req, ts)
}

#[test]
fn golden_wire_tags_match_fixture() {
    let (fx, req, _) = fixture();
    let tag = OrderTag::new(req.client_order_id.as_uuid(), req.algo_id.to_string());
    assert_eq!(
        tag.wire_tag_20(),
        fx["wire_tags"]["compact_20"].as_str().unwrap()
    );
    assert_eq!(
        tag.wire_tag_full(),
        fx["wire_tags"]["full_26"].as_str().unwrap()
    );
}

#[tokio::test]
async fn outcome_unknown_recovers_from_book_without_failover() {
    let (fx, req, ts) = fixture();
    let row = &fx["submit"]["book_after_timeout"];
    let primary = Arc::new(MockBroker::new("primary").push(Script::OutcomeUnknown));
    primary.book.lock().unwrap().push(OrderSnapshot {
        average_price: None,
        order_id: row["order_id"].as_str().unwrap().into(),
        client_order_id: None,
        exchange_order_id: None,
        tag: Some(row["tag"].as_str().unwrap().into()),
        instrument: req.instrument.clone(),
        side: req.side,
        order_type: req.order_type,
        quantity: req.quantity,
        filled_quantity: Quantity::ZERO,
        price: None,
        trigger_price: None,
        status: OrderStatus::New,
        product: None,
        timestamp: ts,
    });
    let backup = MockBroker::healthy("backup");

    let router = ResilientRouter::new(SorConfig::default());
    router
        .register(
            "primary",
            primary.clone() as Arc<dyn BrokerExecutor>,
            BrokerCostModel::FlatFee { fee: 50.into() },
        )
        .unwrap();
    router
        .register(
            "backup",
            backup.clone() as Arc<dyn BrokerExecutor>,
            BrokerCostModel::FlatFee { fee: 500.into() },
        )
        .unwrap();

    let ack = router
        .route_order(req, ProductType::CncDelivery, ts)
        .await
        .unwrap();
    assert_eq!(ack.ack.order_id, fx["broker_order_id"].as_str().unwrap());
    assert_eq!(
        primary.book.lock().unwrap().len() as u64,
        fx["expected"]["broker_orders_placed"].as_u64().unwrap()
    );
    // Recovery went through the same broker's order book; no failover.
    assert_eq!(primary.order_book_queries(), 1);
    assert_eq!(backup.placed().len(), 0);
    assert_eq!(backup.order_book_queries(), 0);
}
