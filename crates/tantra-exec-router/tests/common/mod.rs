//! Shared scripted mocks for router v2 tests.
//!
//! Each test binary compiles its own copy of this module, so items used by
//! only some binaries would trip dead-code warnings there.
#![allow(dead_code)]

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use uuid::Uuid;

use tantra_core::{OrderAck, OrderRequest, OrderSide, OrderStatus, Price, Quantity};
use tantra_exec_core::{BrokerError, BrokerExecutor, OrderSnapshot};

/// Scripted per-call outcomes replayed in order.
#[derive(Debug, Clone, Copy)]
pub enum Script {
    /// Success (finite simulated latency when the mock carries a delay).
    Ok,
    /// Broker/exchange business rejection (gateway reached).
    Reject,
    /// Network/transport failure (gateway NOT reached).
    Transport,
    /// Pre-send request timeout (failover-eligible).
    Timeout,
    /// Ambiguous post-send timeout or drop (must reconcile, never fail over).
    OutcomeUnknown,
    /// Server actually booked the order, then dropped the HTTP response so
    /// the client receives `OutcomeUnknown` and must reconcile via `order_book`.
    OutcomeUnknownAccepted,
}

/// In-memory broker executor with scripted outcomes and a configurable
/// simulated latency applied to successful placement paths.
pub struct MockBroker {
    name: String,
    behaviors: Mutex<VecDeque<Script>>,
    latency: Duration,
    seq: Mutex<u64>,
    pub placements: Arc<Mutex<Vec<OrderRequest>>>,
    pub modifications: Arc<Mutex<Vec<String>>>,
    pub cancellations: Arc<Mutex<Vec<String>>>,
    pub book: Arc<Mutex<Vec<OrderSnapshot>>>,
    pub book_queries: Arc<Mutex<usize>>,
    pub fail_book: Arc<Mutex<bool>>,
}

impl MockBroker {
    /// Broker that always places successfully.
    pub fn healthy(name: impl Into<String>) -> Arc<Self> {
        Arc::new(Self::named(name))
    }

    fn named(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            behaviors: Mutex::new(VecDeque::new()),
            latency: Duration::ZERO,
            seq: Mutex::new(0),
            placements: Arc::new(Mutex::new(Vec::new())),
            modifications: Arc::new(Mutex::new(Vec::new())),
            cancellations: Arc::new(Mutex::new(Vec::new())),
            book: Arc::new(Mutex::new(Vec::new())),
            book_queries: Arc::new(Mutex::new(0)),
            fail_book: Arc::new(Mutex::new(false)),
        }
    }

    /// Owned builder (for custom chains).
    pub fn new(name: impl Into<String>) -> Self {
        Self::named(name)
    }

    /// Queue a scripted outcome for the next place_order call.
    pub fn push(self, script: Script) -> Self {
        self.behaviors.lock().unwrap().push_back(script);
        self
    }

    /// Simulated wall-clock latency of each successful placement (drives
    /// the rolling-RTT breaker through the real router path).
    pub fn with_latency(mut self, latency: Duration) -> Self {
        self.latency = latency;
        self
    }

    pub fn placed(&self) -> Vec<OrderRequest> {
        self.placements.lock().unwrap().clone()
    }

    pub fn modified(&self) -> Vec<String> {
        self.modifications.lock().unwrap().clone()
    }

    pub fn cancelled(&self) -> Vec<String> {
        self.cancellations.lock().unwrap().clone()
    }

    pub fn order_book_queries(&self) -> usize {
        *self.book_queries.lock().unwrap()
    }
}

#[async_trait]
impl BrokerExecutor for MockBroker {
    fn name(&self) -> &str {
        &self.name
    }

    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError> {
        let script = self
            .behaviors
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Script::Ok);
        match script {
            Script::Reject => return Err(BrokerError::Rejected("RMS margin shortfall".into())),
            Script::Transport => return Err(BrokerError::Transport("gateway dial timeout".into())),
            Script::Timeout => return Err(BrokerError::Timeout),
            Script::OutcomeUnknown => {
                return Err(BrokerError::OutcomeUnknown {
                    client_order_id: req.client_order_id.as_uuid(),
                    message: "connection dropped after POST".into(),
                });
            }
            Script::OutcomeUnknownAccepted => {
                let mut seq = self.seq.lock().unwrap();
                *seq += 1;
                let order_id = format!("{}-{}", self.name, *seq);
                self.placements.lock().unwrap().push(req.clone());
                self.book.lock().unwrap().push(OrderSnapshot {
                    average_price: None,
                    order_id,
                    client_order_id: Some(req.client_order_id.as_uuid()),
                    exchange_order_id: None,
                    tag: None,
                    instrument: req.instrument.clone(),
                    side: req.side,
                    order_type: req.order_type,
                    quantity: req.quantity,
                    filled_quantity: Quantity::ZERO,
                    price: req.order_type.limit_price(),
                    trigger_price: req.order_type.trigger_price(),
                    status: OrderStatus::New,
                    product: None,
                    timestamp: Utc::now(),
                });
                return Err(BrokerError::OutcomeUnknown {
                    client_order_id: req.client_order_id.as_uuid(),
                    message: "response dropped after exchange accept".into(),
                });
            }
            Script::Ok => {}
        }
        if !self.latency.is_zero() {
            tokio::time::sleep(self.latency).await;
        }
        let mut seq = self.seq.lock().unwrap();
        *seq += 1;
        let order_id = format!("{}-{}", self.name, *seq);
        self.placements.lock().unwrap().push(req.clone());
        Ok(OrderAck {
            order_id,
            client_order_id: req.client_order_id,
            exchange_order_id: None,
            status: OrderStatus::New,
            timestamp: Utc::now(),
            correlation_id: req.correlation_id,
            client_id: req.client_id.clone(),
            trace_context: None,
        })
    }

    async fn modify_order(
        &self,
        req: &tantra_core::ModifyRequest,
    ) -> Result<OrderAck, BrokerError> {
        self.modifications.lock().unwrap().push(
            req.order_id
                .as_ref()
                .map(|i| i.0.clone())
                .unwrap_or_default(),
        );
        let mut seq = self.seq.lock().unwrap();
        *seq += 1;
        Ok(OrderAck {
            order_id: format!("MOD-{}-{}", self.name, *seq),
            client_order_id: Uuid::nil().into(),
            exchange_order_id: None,
            status: OrderStatus::New,
            timestamp: Utc::now(),
            correlation_id: None,
            client_id: None,
            trace_context: None,
        })
    }

    async fn cancel_order(&self, req: &tantra_core::CancelRequest) -> Result<(), BrokerError> {
        self.cancellations.lock().unwrap().push(
            req.order_id
                .as_ref()
                .map(|i| i.0.clone())
                .unwrap_or_default(),
        );
        Ok(())
    }

    async fn fetch_order_book(&self) -> Result<Vec<OrderSnapshot>, BrokerError> {
        *self.book_queries.lock().unwrap() += 1;
        if *self.fail_book.lock().unwrap() {
            return Err(BrokerError::Transport("order book unavailable".into()));
        }
        Ok(self.book.lock().unwrap().clone())
    }

    async fn get_order_status(&self, _order_id: &str) -> Result<OrderStatus, BrokerError> {
        Ok(OrderStatus::New)
    }
}

/// Canonical delivery (CNC) notional-aware parent: 100 shares @ 500.00.
pub fn delivery_request(qty: u64) -> OrderRequest {
    OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(1),
        tantra_core::InstrumentId::try_new(tantra_core::Exchange::Nse, "TATASTEEL").unwrap(),
        OrderSide::Buy,
        tantra_core::OrderType::Limit(Price::from_rupees("500.00").unwrap()),
        Quantity::from_u64(qty),
        "algo-m4",
    )
}

/// Canonical intraday parent: same economics, MIS product semantics.
pub fn intraday_request(qty: u64) -> OrderRequest {
    let mut req = delivery_request(qty);
    req.algo_id = "algo-m4-intraday".into();
    req
}

/// Cancel request for `order_id` on a fixed instrument.
pub fn cancel_req(order_id: &str) -> tantra_core::CancelRequest {
    tantra_exec_core::cancel_by_order_id(
        tantra_core::InstrumentId::try_new(tantra_core::Exchange::Nse, "SBIN").unwrap(),
        order_id,
    )
}

/// Modify request re-pricing `order_id` on a fixed instrument.
pub fn modify_req(order_id: &str, price: Option<Price>) -> tantra_core::ModifyRequest {
    let mut req = tantra_core::ModifyRequest::new(
        tantra_core::InstrumentId::try_new(tantra_core::Exchange::Nse, "SBIN").unwrap(),
        tantra_core::AlgoId::new("algo"),
    );
    req.order_id = Some(tantra_core::VenueOrderId::new(order_id));
    req.new_price = price;
    req
}
