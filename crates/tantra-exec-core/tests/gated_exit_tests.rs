//! After the daily-loss limit halts trading, the risk-gated executor still lets an order
//! through that only closes what the broker holds.

use rust_decimal::Decimal;
use tantra_core::{AlgoId, Exchange, InstrumentId, OrderSide, OrderType, Price, Product, Quantity};
use tantra_exec_core::{
    BrokerError, BrokerPosition, MockBrokerExecutor, OrderRequest, PositionSide, RiskGatedExecutor,
};
use tantra_risk::{RiskEngine, SharedRiskEngine};

const ALGO: &str = "algo-exit-test";

fn tcs() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "TCS").unwrap()
}

fn req(n: u128, side: OrderSide, qty: u64) -> OrderRequest {
    OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(n),
        tcs(),
        side,
        OrderType::Limit(Price::from_rupees("100").unwrap()),
        Quantity::from_u64(qty),
        ALGO,
    )
}

fn position(side: PositionSide, qty: u64) -> BrokerPosition {
    BrokerPosition {
        instrument: tcs(),
        product: Product::Delivery,
        side,
        quantity: Quantity::from_u64(qty),
        average_price: Price::from_rupees("100").unwrap(),
        realized_pnl: None,
        last_price: None,
    }
}

/// A gate with the daily loss at its limit, over a broker holding `positions`.
fn halted(
    positions: Vec<BrokerPosition>,
) -> (RiskGatedExecutor<MockBrokerExecutor>, SharedRiskEngine) {
    let engine = SharedRiskEngine::new(RiskEngine::default());
    let now = chrono::Utc::now();
    engine.with(|e| {
        e.register_algo_by(
            &tantra_risk::OperatorId::service("test"),
            &AlgoId::new(ALGO),
            chrono::Utc::now(),
        );
        let mut limits = e.limits().clone();
        limits.max_daily_loss = Some(Decimal::from(100));
        e.set_limits(limits);
        e.record_pnl(ALGO, Decimal::from(-100), now);
    });
    let broker = MockBrokerExecutor::accept_all().with_positions(positions);
    (RiskGatedExecutor::new(broker, engine.clone()), engine)
}

fn is_refusal(r: Result<tantra_core::OrderAck, BrokerError>) -> bool {
    matches!(r, Err(BrokerError::RiskRefusal(_)))
}

#[tokio::test]
async fn an_opening_order_is_refused_and_a_closing_one_passes() {
    let (gate, _) = halted(vec![position(PositionSide::Long, 10)]);
    assert!(is_refusal(
        gate.place_order(req(1, OrderSide::Buy, 5)).await
    ));
    assert!(is_refusal(
        gate.place_order(req(2, OrderSide::Sell, 11)).await
    ));
    assert!(gate.place_order(req(3, OrderSide::Sell, 10)).await.is_ok());
}

#[tokio::test]
async fn a_short_is_closed_by_a_buy() {
    let (gate, _) = halted(vec![position(PositionSide::Short, 10)]);
    assert!(is_refusal(
        gate.place_order(req(1, OrderSide::Sell, 1)).await
    ));
    assert!(gate.place_order(req(2, OrderSide::Buy, 10)).await.is_ok());
}

/// The first exit rests at the broker; a second for the same shares finds nothing left.
#[tokio::test]
async fn a_second_exit_for_the_same_shares_is_refused() {
    let (gate, _) = halted(vec![position(PositionSide::Long, 10)]);
    assert!(gate.place_order(req(1, OrderSide::Sell, 6)).await.is_ok());
    assert!(gate.place_order(req(2, OrderSide::Sell, 4)).await.is_ok());
    assert!(is_refusal(
        gate.place_order(req(3, OrderSide::Sell, 1)).await
    ));
}

/// Two exits sent together for the whole position: exactly one passes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_concurrent_exits_exactly_one_passes() {
    let (gate, _) = halted(vec![position(PositionSide::Long, 10)]);
    let gate = std::sync::Arc::new(gate);
    let (a, b) = tokio::join!(
        tokio::spawn({
            let g = gate.clone();
            async move { g.place_order(req(1, OrderSide::Sell, 10)).await.is_ok() }
        }),
        tokio::spawn({
            let g = gate.clone();
            async move { g.place_order(req(2, OrderSide::Sell, 10)).await.is_ok() }
        })
    );
    assert_eq!([a.unwrap(), b.unwrap()].iter().filter(|ok| **ok).count(), 1);
}

/// The exit check is scoped to the order's product (gap 0022): a short held in another
/// product neither blocks nor inflates the closable quantity.
#[tokio::test]
async fn an_instrument_held_in_two_products_is_closed_per_product() {
    let mut intraday = position(PositionSide::Short, 4);
    intraday.product = Product::Intraday;
    let (gate, _) = halted(vec![position(PositionSide::Long, 10), intraday]);
    assert!(is_refusal(
        gate.place_order(req(1, OrderSide::Sell, 11)).await
    ));
    assert!(gate.place_order(req(2, OrderSide::Sell, 6)).await.is_ok());
}

#[tokio::test]
async fn an_operator_halt_refuses_even_a_closing_order() {
    let (gate, engine) = halted(vec![position(PositionSide::Long, 10)]);
    engine.with(|e| e.halt_global("desk", chrono::Utc::now()));
    assert!(is_refusal(
        gate.place_order(req(1, OrderSide::Sell, 10)).await
    ));
}

#[tokio::test]
async fn without_positions_from_the_broker_an_exit_is_refused() {
    // The mock reports no positions: nothing is held, so nothing may be closed.
    let (gate, _) = halted(Vec::new());
    assert!(is_refusal(
        gate.place_order(req(1, OrderSide::Sell, 1)).await
    ));
}

#[tokio::test]
async fn an_operator_halted_order_is_refused_and_recorded_once() {
    let (gate, engine) = halted(vec![position(PositionSide::Long, 10)]);
    engine.with(|e| e.halt_global("desk", chrono::Utc::now()));
    let before = engine.with(|e| e.total_refusals());
    assert!(is_refusal(
        gate.place_order(req(1, OrderSide::Sell, 10)).await
    ));
    assert_eq!(engine.with(|e| e.total_refusals()) - before, 1);
}

#[tokio::test]
async fn a_passed_exit_records_no_refusal_and_a_refused_one_records_one() {
    let (gate, engine) = halted(vec![position(PositionSide::Long, 10)]);
    assert!(gate.place_order(req(1, OrderSide::Sell, 10)).await.is_ok());
    assert_eq!(engine.with(|e| e.total_refusals()), 0);
    assert!(is_refusal(
        gate.place_order(req(2, OrderSide::Buy, 5)).await
    ));
    assert_eq!(engine.with(|e| e.total_refusals()), 1);
}
