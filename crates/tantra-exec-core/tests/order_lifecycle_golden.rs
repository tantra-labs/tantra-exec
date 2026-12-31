//! Root gap 0010 step 7: golden fill stream through `ReconcilingStream`.

use std::collections::VecDeque;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde_json::Value;
use tantra_exec_core::{
    BrokerError, BrokerExecutionEvent, BrokerExecutor, ExecutionStream,
    InMemoryOrderCorrelationStore, OrderAck, OrderRequest, OrderSnapshot, OrderStatus,
    ReconcilingStream,
};

const FIXTURE: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../tantra-core/schema/golden/order_lifecycle_golden.json"
));

struct EmptyBook;

#[async_trait]
impl BrokerExecutor for EmptyBook {
    fn name(&self) -> &str {
        "empty"
    }
    async fn place_order(&self, _req: OrderRequest) -> Result<OrderAck, BrokerError> {
        Err(BrokerError::InvalidRequest("unused".into()))
    }
    async fn cancel_order(&self, _req: &tantra_core::CancelRequest) -> Result<(), BrokerError> {
        Ok(())
    }
    async fn get_order_status(&self, _order_id: &str) -> Result<OrderStatus, BrokerError> {
        Ok(OrderStatus::New)
    }
    async fn fetch_order_book(&self) -> Result<Vec<OrderSnapshot>, BrokerError> {
        Ok(Vec::new())
    }
}

struct Scripted(VecDeque<BrokerExecutionEvent>);

#[async_trait]
impl ExecutionStream for Scripted {
    async fn next_event(&mut self) -> Result<BrokerExecutionEvent, BrokerError> {
        self.0
            .pop_front()
            .ok_or_else(|| BrokerError::Transport("closed".into()))
    }
}

#[tokio::test]
async fn replayed_golden_fill_is_dropped() {
    let fx: Value = serde_json::from_str(FIXTURE).unwrap();
    let ts: DateTime<Utc> = fx["ts"].as_str().unwrap().parse().unwrap();
    let req: OrderRequest = serde_json::from_value(fx["order_request"].clone()).unwrap();
    let mut events = VecDeque::new();
    for ev in fx["events"].as_array().unwrap() {
        if ev["kind"] != "fill" {
            continue;
        }
        events.push_back(BrokerExecutionEvent::Fill(
            tantra_exec_core::FillReport::new(
                ev["fill_id"].as_str().unwrap(),
                fx["broker_order_id"].as_str().unwrap(),
                req.client_order_id.as_uuid(),
                req.instrument.clone(),
                req.side,
                tantra_exec_core::Price::from_rupees(ev["price"].as_str().unwrap()).unwrap(),
                tantra_exec_core::Quantity::try_new(
                    ev["quantity"].as_str().unwrap().parse().unwrap(),
                )
                .unwrap(),
                req.algo_id.clone(),
                ts,
                "default",
            ),
        ));
    }
    let mut rs = ReconcilingStream::new(
        Scripted(events),
        Arc::new(EmptyBook),
        Arc::new(InMemoryOrderCorrelationStore::default()),
        "golden",
    );
    let mut fills = 0u64;
    let mut total = Decimal::ZERO;
    while let Ok(ev) = rs.next_sourced().await {
        if let BrokerExecutionEvent::Fill(f) = ev.event {
            fills += 1;
            total += f.quantity.value();
        }
    }
    let exp = &fx["expected"];
    assert_eq!(fills, exp["applied_fills"].as_u64().unwrap());
    assert_eq!(total.to_string(), exp["filled_quantity"].as_str().unwrap());
}
