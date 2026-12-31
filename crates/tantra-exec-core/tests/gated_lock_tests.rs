//! Gap 0022 item 7: the risk gate never holds a lock across the broker's network call,
//! and the exit check is scoped to the order's product.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use rust_decimal::Decimal;
use tantra_core::{
    AlgoId, Exchange, InstrumentId, OrderAck, OrderSide, OrderStatus, OrderType, Price, Product,
    Quantity,
};
use tantra_exec_core::{
    BrokerError, BrokerExecutor, BrokerPosition, MockBrokerExecutor, OrderRequest, PositionSide,
    RiskGatedExecutor,
};
use tantra_risk::{RiskEngine, SharedRiskEngine};
use tokio::sync::{Mutex, oneshot};

const ALGO: &str = "algo-lock-test";

fn inst(sym: &str) -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, sym).unwrap()
}

fn req(n: u128, sym: &str, side: OrderSide, qty: u64, product: Product) -> OrderRequest {
    OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(n),
        inst(sym),
        side,
        OrderType::Limit(Price::from_rupees("100").unwrap()),
        Quantity::from_u64(qty),
        ALGO,
    )
    .with_product(product)
}

fn engine() -> SharedRiskEngine {
    let engine = SharedRiskEngine::new(RiskEngine::default());
    engine.with(|e| {
        e.register_algo_by(
            &tantra_risk::OperatorId::service("test"),
            &AlgoId::new(ALGO),
            Utc::now(),
        );
    });
    engine
}

/// Broker whose first `place_order` blocks until released; later ones answer at once.
struct BlockingBroker {
    entered: Mutex<Option<oneshot::Sender<()>>>,
    release: Mutex<Option<oneshot::Receiver<()>>>,
    fail: bool,
}

#[async_trait]
impl BrokerExecutor for BlockingBroker {
    fn name(&self) -> &str {
        "blocking"
    }
    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError> {
        let entered = self.entered.lock().await.take();
        if let Some(tx) = entered {
            let _ = tx.send(());
            let release = self.release.lock().await.take();
            if let Some(rx) = release {
                let _ = rx.await;
            }
            if self.fail {
                return Err(BrokerError::Transport("boom".into()));
            }
        }
        Ok(OrderAck::new(
            req.client_order_id.to_string(),
            req.client_order_id.as_uuid(),
            OrderStatus::New,
            Utc::now(),
        ))
    }
    async fn cancel_order(&self, _req: &tantra_core::CancelRequest) -> Result<(), BrokerError> {
        Ok(())
    }
    async fn get_order_status(&self, _order_id: &str) -> Result<OrderStatus, BrokerError> {
        Ok(OrderStatus::New)
    }
}

fn blocking(fail: bool) -> (BlockingBroker, oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (entered_tx, entered_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    (
        BlockingBroker {
            entered: Mutex::new(Some(entered_tx)),
            release: Mutex::new(Some(release_rx)),
            fail,
        },
        entered_rx,
        release_tx,
    )
}

#[tokio::test]
async fn placement_for_another_instrument_completes_while_one_is_in_flight() {
    let (broker, entered, release) = blocking(false);
    let gate = Arc::new(RiskGatedExecutor::new(broker, engine()));
    let g1 = gate.clone();
    let first = tokio::spawn(async move {
        g1.place_order(req(1, "TCS", OrderSide::Buy, 1, Product::Delivery))
            .await
    });
    entered.await.unwrap();
    // The first order is parked inside the broker call; a different instrument must pass.
    let second = tokio::time::timeout(
        Duration::from_secs(2),
        gate.place_order(req(2, "INFY", OrderSide::Buy, 1, Product::Delivery)),
    )
    .await
    .expect("second placement must not wait on the first broker call");
    assert!(second.is_ok());
    // Same key is also free once the check section is done (no lock across I/O).
    let third = tokio::time::timeout(
        Duration::from_secs(2),
        gate.place_order(req(3, "TCS", OrderSide::Buy, 1, Product::Delivery)),
    )
    .await
    .expect("same-key placement must not wait on the broker call either");
    assert!(third.is_ok());
    release.send(()).unwrap();
    assert!(first.await.unwrap().is_ok());
}

#[tokio::test]
async fn failed_placement_rolls_back_its_reservation() {
    let (broker, entered, release) = blocking(true);
    let gate = Arc::new(RiskGatedExecutor::new(broker, engine()));
    let g1 = gate.clone();
    let first = tokio::spawn(async move {
        g1.place_order(req(1, "TCS", OrderSide::Buy, 1, Product::Delivery))
            .await
    });
    entered.await.unwrap();
    release.send(()).unwrap();
    assert!(first.await.unwrap().is_err());
    assert!(
        gate.place_order(req(2, "TCS", OrderSide::Buy, 1, Product::Delivery))
            .await
            .is_ok()
    );
}

fn position(product: Product, side: PositionSide, qty: u64) -> BrokerPosition {
    BrokerPosition {
        instrument: inst("TCS"),
        product,
        side,
        quantity: Quantity::from_u64(qty),
        average_price: Price::from_rupees("100").unwrap(),
        realized_pnl: None,
        last_price: None,
    }
}

fn halted(positions: Vec<BrokerPosition>) -> RiskGatedExecutor<MockBrokerExecutor> {
    let engine = engine();
    engine.with(|e| {
        let mut limits = e.limits().clone();
        limits.max_daily_loss = Some(Decimal::from(100));
        e.set_limits(limits);
        e.record_pnl(ALGO, Decimal::from(-100), Utc::now());
    });
    RiskGatedExecutor::new(
        MockBrokerExecutor::accept_all().with_positions(positions),
        engine,
    )
}

#[tokio::test]
async fn exit_check_is_scoped_to_the_orders_product() {
    let gate = halted(vec![
        position(Product::Delivery, PositionSide::Long, 10),
        position(Product::Intraday, PositionSide::Long, 5),
    ]);
    // Closes exactly the delivery holding even though an intraday one exists.
    assert!(
        gate.place_order(req(1, "TCS", OrderSide::Sell, 10, Product::Delivery))
            .await
            .is_ok()
    );
    // More than the intraday holding is refused.
    assert!(
        gate.place_order(req(2, "TCS", OrderSide::Sell, 6, Product::Intraday))
            .await
            .is_err()
    );
    assert!(
        gate.place_order(req(3, "TCS", OrderSide::Sell, 5, Product::Intraday))
            .await
            .is_ok()
    );
}
