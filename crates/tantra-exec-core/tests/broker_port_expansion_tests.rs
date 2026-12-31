//! Plan 0006 Phase 1 step 1: expanded `BrokerExecutor` port (request-based
//! cancel/modify, `Unsupported` defaults, `session_health`, gated GTT).

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tantra_core::{
    AlgoId, CancelRequest, Exchange, GttLeg, GttOrderSpec, GttTriggerKind, InstrumentId,
    ModifyRequest, OrderAck, OrderRequest, OrderSide, OrderStatus, OrderType, Price, Product,
    Quantity, VenueOrderId,
};
use tantra_exec_core::{
    BrokerError, BrokerExecutor, BrokerHealth, RiskGatedExecutor, SessionHealth, cancel_by_order_id,
};
use tantra_risk::{RiskEngine, SharedRiskEngine};

fn instrument() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "TCS").unwrap()
}

/// Which `health_check` outcome the recorder reports.
#[derive(Clone)]
enum Probe {
    Valid,
    Invalid,
    AuthError,
    Transport,
    Default,
}

struct Recorder {
    cancels: Mutex<Vec<CancelRequest>>,
    modifies: Mutex<Vec<ModifyRequest>>,
    probe: Probe,
}

impl Recorder {
    fn new(probe: Probe) -> Arc<Self> {
        Arc::new(Self {
            cancels: Mutex::new(Vec::new()),
            modifies: Mutex::new(Vec::new()),
            probe,
        })
    }
}

#[async_trait]
impl BrokerExecutor for Recorder {
    fn name(&self) -> &str {
        "recorder"
    }

    async fn health_check(&self) -> Result<BrokerHealth, BrokerError> {
        match self.probe {
            Probe::Valid => Ok(BrokerHealth::session_ok("recorder", "ok")),
            Probe::Invalid => {
                let mut h = BrokerHealth::session_ok("recorder", "expired");
                h.session_valid = false;
                Ok(h)
            }
            Probe::AuthError => Err(BrokerError::Auth("token expired".into())),
            Probe::Transport => Err(BrokerError::Transport("connection reset".into())),
            Probe::Default => Err(BrokerError::InvalidRequest("unimplemented".into())),
        }
    }

    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError> {
        Ok(OrderAck::new(
            "ORD-1",
            req.client_order_id,
            OrderStatus::New,
            chrono::Utc::now(),
        ))
    }

    async fn cancel_order(&self, req: &CancelRequest) -> Result<(), BrokerError> {
        self.cancels.lock().unwrap().push(req.clone());
        Ok(())
    }

    async fn modify_order(&self, req: &ModifyRequest) -> Result<OrderAck, BrokerError> {
        self.modifies.lock().unwrap().push(req.clone());
        Ok(OrderAck::new(
            "ORD-1",
            tantra_core::uuid::Uuid::nil(),
            OrderStatus::New,
            chrono::Utc::now(),
        ))
    }

    async fn get_order_status(&self, _order_id: &str) -> Result<OrderStatus, BrokerError> {
        Ok(OrderStatus::New)
    }
}

fn gtt_spec() -> GttOrderSpec {
    GttOrderSpec {
        instrument: instrument(),
        kind: GttTriggerKind::Single,
        legs: vec![GttLeg {
            trigger_price: Price::from_rupees("100.00").unwrap(),
            side: OrderSide::Buy,
            order_type: OrderType::Limit(Price::from_rupees("101.00").unwrap()),
            quantity: Quantity::from_u64(1),
        }],
        product: Product::Delivery,
        algo_id: AlgoId::new("algo-te-core-test"),
        client_id: None,
    }
}

fn capability(err: BrokerError) -> &'static str {
    match err {
        BrokerError::Unsupported { capability } => capability,
        other => panic!("expected Unsupported, got {other:?}"),
    }
}

#[tokio::test]
async fn defaults_return_unsupported_naming_the_capability() {
    let b = Recorder::new(Probe::Valid);
    let spec = gtt_spec();
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(1),
        instrument(),
        OrderSide::Buy,
        OrderType::Market,
        Quantity::from_u64(1),
        "algo-te-core-test",
    );
    let convert = tantra_core::PositionConvertRequest {
        instrument: instrument(),
        from: Product::Intraday,
        to: Product::Delivery,
        quantity: Quantity::from_u64(1),
        side: OrderSide::Buy,
        client_id: None,
    };
    assert_eq!(
        capability(b.cancel_all_orders().await.unwrap_err()),
        "cancel_all_orders"
    );
    assert_eq!(
        capability(b.fetch_holdings().await.unwrap_err()),
        "fetch_holdings"
    );
    assert_eq!(
        capability(b.fetch_day_trades().await.unwrap_err()),
        "fetch_day_trades"
    );
    assert_eq!(
        capability(b.convert_position(&convert).await.unwrap_err()),
        "convert_position"
    );
    assert_eq!(
        capability(b.estimate_order_margin(&req).await.unwrap_err()),
        "estimate_order_margin"
    );
    assert_eq!(
        capability(b.place_gtt(&spec).await.unwrap_err()),
        "place_gtt"
    );
    assert_eq!(
        capability(b.modify_gtt("1", &spec).await.unwrap_err()),
        "modify_gtt"
    );
    assert_eq!(
        capability(b.cancel_gtt("1").await.unwrap_err()),
        "cancel_gtt"
    );
    assert_eq!(capability(b.fetch_gtts().await.unwrap_err()), "fetch_gtts");
    assert_eq!(
        capability(b.set_broker_kill_switch(true).await.unwrap_err()),
        "set_broker_kill_switch"
    );
}

#[tokio::test]
async fn session_health_maps_probe_outcomes() {
    assert_eq!(
        Recorder::new(Probe::Valid).session_health().await,
        SessionHealth::Valid
    );
    assert_eq!(
        Recorder::new(Probe::Invalid).session_health().await,
        SessionHealth::Expired
    );
    assert_eq!(
        Recorder::new(Probe::AuthError).session_health().await,
        SessionHealth::Expired
    );
    assert!(matches!(
        Recorder::new(Probe::Transport).session_health().await,
        SessionHealth::Inconclusive { .. }
    ));
    assert!(matches!(
        Recorder::new(Probe::Default).session_health().await,
        SessionHealth::Inconclusive { .. }
    ));
}

#[tokio::test]
async fn arc_forwarder_passes_requests_intact() {
    let inner = Recorder::new(Probe::Valid);
    let outer: Arc<dyn BrokerExecutor> = inner.clone();
    let mut cancel = cancel_by_order_id(instrument(), "ORD-9");
    cancel.variety = Some(tantra_core::OrderVariety::Amo);
    outer.cancel_order(&cancel).await.unwrap();
    let mut modify = ModifyRequest::new(instrument(), AlgoId::new("algo"));
    modify.order_id = Some(VenueOrderId::new("ORD-9"));
    modify.new_trigger_price = Some(Price::from_rupees("55.00").unwrap());
    modify.new_disclosed_qty = Some(Quantity::from_u64(2));
    outer.modify_order(&modify).await.unwrap();
    assert_eq!(inner.cancels.lock().unwrap().as_slice(), &[cancel]);
    assert_eq!(inner.modifies.lock().unwrap().as_slice(), &[modify]);
}

fn gated(inner: Arc<Recorder>) -> RiskGatedExecutor<Arc<Recorder>> {
    let engine = SharedRiskEngine::new(RiskEngine::default());
    engine.with(|e| {
        e.register_algo_by(
            &tantra_risk::OperatorId::service("test"),
            &AlgoId::new("algo-te-core-test"),
            chrono::Utc::now(),
        )
    });
    RiskGatedExecutor::new(inner, engine)
}

#[tokio::test]
async fn gated_forwards_modify_with_all_fields_and_cancel_request() {
    let inner = Recorder::new(Probe::Valid);
    let gate = gated(inner.clone());
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(1),
        instrument(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("3000.00").unwrap()),
        Quantity::from_u64(10),
        "algo-te-core-test",
    );
    let ack = gate.place_order(req).await.unwrap();
    let mut modify = ModifyRequest::new(instrument(), AlgoId::new("algo-te-core-test"));
    modify.order_id = Some(VenueOrderId::new(ack.order_id.clone()));
    modify.new_price = Some(Price::from_rupees("3001.00").unwrap());
    modify.new_trigger_price = Some(Price::from_rupees("2990.00").unwrap());
    BrokerExecutor::modify_order(&gate, &modify).await.unwrap();
    assert_eq!(inner.modifies.lock().unwrap().as_slice(), &[modify]);

    let cancel = cancel_by_order_id(instrument(), ack.order_id.clone());
    BrokerExecutor::cancel_order(&gate, &cancel).await.unwrap();
    assert_eq!(inner.cancels.lock().unwrap().as_slice(), &[cancel]);
}

#[tokio::test]
async fn risk_gated_executor_refuses_gtt_placement_and_modification() {
    let inner = Recorder::new(Probe::Valid);
    let gate = gated(inner);
    let spec = gtt_spec();
    assert!(
        capability(gate.place_gtt(&spec).await.unwrap_err()).starts_with("place_gtt"),
        "place_gtt must not bypass the gate"
    );
    assert!(capability(gate.modify_gtt("1", &spec).await.unwrap_err()).starts_with("modify_gtt"));
}
