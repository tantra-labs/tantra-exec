//! Bounded, restart-recoverable order ownership (gap 0005 part C).

mod common;

use std::sync::Arc;

use chrono::Utc;
use uuid::Uuid;

use tantra_core::{OrderStatus, Quantity};
use tantra_exec_core::{
    BrokerError, BrokerExecutionEvent, CorrelationKey, InMemoryOrderCorrelationStore,
    OrderCorrelationStore, OrderSnapshot, OrderTag, ProductType,
};
use tantra_exec_router::{BrokerCostModel, ResilientRouter, SorConfig};

use common::{MockBroker, delivery_request};

fn cost() -> BrokerCostModel {
    BrokerCostModel::FlatFee { fee: 50.into() }
}

fn snapshot(order_id: &str, status: OrderStatus, tag: Option<String>) -> OrderSnapshot {
    let req = delivery_request(10);
    OrderSnapshot {
        average_price: None,
        order_id: order_id.into(),
        client_order_id: None,
        exchange_order_id: None,
        tag,
        instrument: req.instrument.clone(),
        side: req.side,
        order_type: req.order_type,
        quantity: req.quantity,
        filled_quantity: Quantity::ZERO,
        price: req.order_type.limit_price(),
        trigger_price: req.order_type.trigger_price(),
        status,
        product: None,
        timestamp: Utc::now(),
    }
}

#[tokio::test]
async fn terminal_event_evicts_ownership() {
    let broker = MockBroker::healthy("a");
    let router = ResilientRouter::new(SorConfig::default());
    router.register("a", broker.clone(), cost()).unwrap();
    let routed = router
        .route_order(delivery_request(10), ProductType::CncDelivery, Utc::now())
        .await
        .unwrap();
    assert_eq!(router.tracked_orders(), 1);
    router.observe_event(&BrokerExecutionEvent::OrderCancelled {
        order_id: routed.ack.order_id.clone(),
        reason: None,
    });
    assert_eq!(router.tracked_orders(), 0);
    let err = router
        .route_cancel(&routed.ack.order_id, Utc::now())
        .await
        .unwrap_err();
    assert!(matches!(err, BrokerError::OrderNotFound(_)));
}

#[tokio::test]
async fn rehydrate_restores_open_orders_after_restart() {
    let broker = MockBroker::healthy("a");
    let client_id = Uuid::from_u128(42);
    let tag = OrderTag::encode_uuid_full(client_id);
    broker
        .book
        .lock()
        .unwrap()
        .push(snapshot("OPEN-1", OrderStatus::New, Some(tag)));
    broker
        .book
        .lock()
        .unwrap()
        .push(snapshot("DONE-1", OrderStatus::Filled, None));
    let store = Arc::new(InMemoryOrderCorrelationStore::default());
    let router = ResilientRouter::new(SorConfig::default()).with_correlation_store(store.clone());
    router.register("a", broker.clone(), cost()).unwrap();

    let report = router.rehydrate().await;
    assert_eq!((report.owned, report.released), (1, 1));
    assert!(report.failed.is_empty());
    assert_eq!(router.tracked_orders(), 1);
    router.route_cancel("OPEN-1", Utc::now()).await.unwrap();
    assert_eq!(broker.cancelled(), vec!["OPEN-1".to_string()]);
    assert!(matches!(
        router.route_cancel("DONE-1", Utc::now()).await,
        Err(BrokerError::OrderNotFound(_))
    ));
    assert_eq!(
        store.resolve(&CorrelationKey::new("a", "OPEN-1")).unwrap(),
        Some(client_id)
    );
}

#[tokio::test]
async fn rehydrate_collects_per_account_failures() {
    let good = MockBroker::healthy("good");
    good.book
        .lock()
        .unwrap()
        .push(snapshot("OPEN-9", OrderStatus::New, None));
    let bad = MockBroker::healthy("bad");
    *bad.fail_book.lock().unwrap() = true;
    let router = ResilientRouter::new(SorConfig::default());
    router.register("good", good.clone(), cost()).unwrap();
    router.register("bad", bad, cost()).unwrap();

    let report = router.rehydrate().await;
    assert_eq!(report.owned, 1);
    assert_eq!(report.failed.len(), 1);
    assert_eq!(report.failed[0].0, "bad");
    router.route_cancel("OPEN-9", Utc::now()).await.unwrap();
    assert_eq!(good.cancelled(), vec!["OPEN-9".to_string()]);
}

#[tokio::test]
async fn route_order_records_client_id_in_store() {
    let broker = MockBroker::healthy("a");
    let store = Arc::new(InMemoryOrderCorrelationStore::default());
    let router = ResilientRouter::new(SorConfig::default()).with_correlation_store(store.clone());
    router.register("a", broker, cost()).unwrap();
    let routed = router
        .route_order(delivery_request(10), ProductType::CncDelivery, Utc::now())
        .await
        .unwrap();
    assert_eq!(
        store
            .resolve(&CorrelationKey::new("a", routed.ack.order_id.clone()))
            .unwrap(),
        Some(routed.ack.client_order_id.as_uuid())
    );
    router.release_order(&routed.ack.order_id);
    assert_eq!(
        store
            .resolve(&CorrelationKey::new("a", routed.ack.order_id))
            .unwrap(),
        None
    );
}

fn fill_event(order_id: &str, cumulative: u64, qty: u64) -> BrokerExecutionEvent {
    use tantra_core::{Exchange, FillReport, InstrumentId, OrderSide, Price};
    BrokerExecutionEvent::Fill(FillReport::new(
        format!("{order_id}:{cumulative}"),
        order_id,
        Uuid::new_v4(),
        InstrumentId::try_new(Exchange::Nse, "INFY").unwrap(),
        OrderSide::Buy,
        Price::from_rupees("10").unwrap(),
        Quantity::from_u64(qty),
        "algo",
        Utc::now(),
        "default",
    ))
}

#[tokio::test]
async fn fully_filled_order_is_released_and_replays_do_not_double_count() {
    let broker = MockBroker::healthy("a");
    let router = ResilientRouter::new(SorConfig::default());
    router.register("a", broker, cost()).unwrap();
    let routed = router
        .route_order(delivery_request(100), ProductType::CncDelivery, Utc::now())
        .await
        .unwrap();
    let id = routed.ack.order_id.clone();
    router.observe_event(&fill_event(&id, 40, 40));
    // Replayed cumulative fill must not add 40 again.
    router.observe_event(&fill_event(&id, 40, 40));
    assert_eq!(router.tracked_orders(), 1);
    router.observe_event(&fill_event(&id, 100, 60));
    assert_eq!(router.tracked_orders(), 0);
}
