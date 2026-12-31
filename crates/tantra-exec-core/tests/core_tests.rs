//! Integration tests for `tantra-exec-core` (M0 Phase 1):
//! risk-gated execution, product taxonomy, exact decimal wire formatting,
//! execution stream channels, and the prioritized token-bucket rate limiter.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use rust_decimal::Decimal;
use tokio::sync::Mutex;

use tantra_core::uuid::Uuid;
use tantra_core::{AlgoId, Exchange, InstrumentId, OrderSide, OrderType, Price, Quantity};
use tantra_exec_core::decimal::{format_fixed_exact, quantity_to_u32_exact};
use tantra_exec_core::{
    BrokerError, BrokerExecutionEvent, BrokerExecutor, BrokerRateCatalog,
    BrokerRateCatalog as Catalog, ChannelExecutionStream, ExecutionStream, MockBrokerExecutor,
    OrderAck, OrderRequest, OrderStatus, RateLimitedBroker, RateLimiterConfig, RequestPriority,
    RiskGatedExecutor, RiskRefusal, TokenBucketRateLimiter,
};
use tantra_risk::{RiskEngine, SharedRiskEngine};

fn limit_req(symbol: &str, qty: u64, price: &str) -> OrderRequest {
    OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(1),
        InstrumentId::try_new(Exchange::Nse, symbol).unwrap(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees(price).unwrap()),
        Quantity::from_u64(qty),
        "algo-te-core-test",
    )
}

fn uuid_v4() -> Uuid {
    Uuid::new_v4()
}

// ---------------------------------------------------------------------------
// Risk-gated executor (moved from in-file unit tests)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn risk_gated_executor_blocks_rejected_orders() {
    let mock = MockBrokerExecutor::new(false);
    let risk_engine = SharedRiskEngine::new(RiskEngine::default());
    risk_engine.with(|e| {
        e.register_algo_by(
            &tantra_risk::OperatorId::service("test"),
            &AlgoId::new("algo-te-core-test"),
            chrono::Utc::now(),
        )
    });
    let gated = RiskGatedExecutor::new(mock, risk_engine.clone());

    let valid_req = limit_req("TCS", 10, "3000.00");

    // 1. Order passes
    let ack = gated.place_order(valid_req).await.unwrap();
    assert_eq!(ack.status, OrderStatus::New);

    // 2. Trip global halt
    risk_engine.with(|e| e.halt_global("Manual kill-switch", chrono::Utc::now()));

    // 3. New order immediately refused without dispatching to broker
    let err = gated
        .place_order(limit_req("TCS", 10, "3000.00"))
        .await
        .unwrap_err();
    match err {
        tantra_exec_core::BrokerError::RiskRefusal(inner) => {
            assert!(
                matches!(&*inner, RiskRefusal::GlobalHalted { .. }),
                "got {inner:?}"
            );
        }
        other => panic!("expected risk refusal, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// Risk-gated executor as a composable `Arc<dyn BrokerExecutor>`
// ---------------------------------------------------------------------------

#[tokio::test]
async fn risk_gated_executor_composes_as_dyn_broker() {
    let mock = MockBrokerExecutor::accept_all();
    let risk_engine = SharedRiskEngine::new(RiskEngine::default());
    risk_engine.with(|e| {
        e.register_algo_by(
            &tantra_risk::OperatorId::service("test"),
            &AlgoId::new("algo-te-core-test"),
            chrono::Utc::now(),
        )
    });
    let gated = RiskGatedExecutor::new(mock, risk_engine.clone());

    // Coerce the gated wrapper into a trait object and wrap it again in Arc:
    // `RiskGatedExecutor` implements `BrokerExecutor` and `Arc<T>` forwards it.
    let broker: Arc<dyn BrokerExecutor> = Arc::new(gated);

    let req = limit_req("TCS", 10, "3000.00");
    assert_eq!(broker.name(), "mock");

    // 1. Order passes the gate through dyn dispatch and stays New (accept_all).
    let ack = broker.place_order(req.clone()).await.unwrap();
    assert_eq!(ack.status, OrderStatus::New);

    // 2. Global halt -> order refused synchronously without reaching the broker.
    risk_engine.with(|e| e.halt_global("Manual kill-switch", chrono::Utc::now()));
    let err = broker.place_order(req).await.unwrap_err();
    match err {
        BrokerError::RiskRefusal(inner) => {
            assert!(
                matches!(&*inner, RiskRefusal::GlobalHalted { .. }),
                "got {inner:?}"
            );
        }
        other => panic!("expected risk refusal, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// Mock broker rejection mode + submission recording
// ---------------------------------------------------------------------------

#[tokio::test]
async fn mock_broker_reject_mode_and_placed_recording() {
    let accepting = MockBrokerExecutor::accept_all();
    assert_eq!(accepting.name(), "mock");

    let req = limit_req("TCS", 10, "3000.00");
    let ack = accepting.place_order(req.clone()).await.unwrap();
    assert_eq!(ack.status, OrderStatus::New);
    assert_eq!(accepting.placed_orders().await.len(), 1);
    assert_eq!(accepting.placed_orders().await[0], req);

    // Rejecting mock refuses without recording an ack (still records the
    // submission so tests can assert the wire was attempted).
    let rejecting = MockBrokerExecutor::reject_all();
    let err = rejecting.place_order(req).await.unwrap_err();
    assert!(matches!(err, BrokerError::Rejected(_)));
    assert_eq!(rejecting.placed_orders().await.len(), 1);
    assert!(rejecting.cancel_order(&cancel_req("MOCK-1")).await.is_err());
}

// ---------------------------------------------------------------------------
// Product taxonomy
// ---------------------------------------------------------------------------

#[test]
fn product_taxonomy_broker_tokens_match_plan() {
    use tantra_exec_core::{Product, ProductCodes};

    assert_eq!(Product::Delivery.zerodha(), Some("CNC"));
    assert_eq!(Product::Intraday.zerodha(), Some("MIS"));
    assert_eq!(Product::Normal.zerodha(), Some("NRML"));
    assert_eq!(Product::Mtf.zerodha(), Some("MTF"));

    assert_eq!(Product::Delivery.upstox(), Some("D"));
    assert_eq!(Product::Intraday.upstox(), Some("I"));
    assert_eq!(Product::Normal.upstox(), Some("M"));
    assert_eq!(Product::Mtf.upstox(), Some("MTF"));

    assert_eq!(Product::Delivery.angelone(), Some("DELIVERY"));
    assert_eq!(Product::Intraday.angelone(), Some("INTRADAY"));
    assert_eq!(Product::Normal.angelone(), Some("CARRYFORWARD"));
    assert_eq!(Product::Mtf.angelone(), Some("MARGIN"));
}

#[test]
fn product_taxonomy_round_trip() {
    use tantra_exec_core::{Product, ProductCodes};
    for (token, expected) in [
        ("CNC", Product::Delivery),
        ("MIS", Product::Intraday),
        ("NRML", Product::Normal),
        ("MTF", Product::Mtf),
    ] {
        assert_eq!(Product::from_zerodha(token), Some(expected));
    }
    for (token, expected) in [
        ("D", Product::Delivery),
        ("I", Product::Intraday),
        ("M", Product::Normal),
        ("MTF", Product::Mtf),
    ] {
        assert_eq!(Product::from_upstox(token), Some(expected));
    }
    for (token, expected) in [
        ("DELIVERY", Product::Delivery),
        ("INTRADAY", Product::Intraday),
        ("CARRYFORWARD", Product::Normal),
    ] {
        assert_eq!(Product::from_angelone(token), Some(expected));
    }
    assert_eq!(Product::from_zerodha("BOGUS"), None);
    // Broker-agnostic token lookup
    assert_eq!(Product::Intraday.broker_token("zerodha"), Some("MIS"));
    assert_eq!(Product::Intraday.broker_token("unknown"), None);
}

// ---------------------------------------------------------------------------
// Exact decimal wire formatting (zero-float mandate)
// ---------------------------------------------------------------------------

#[test]
fn format_fixed_exact_is_lossless() {
    let d = rust_decimal::Decimal::from_str_exact("2500.5").unwrap();
    assert_eq!(format_fixed_exact(d, 2).unwrap(), "2500.50");

    // Zero renders with the requested scale
    assert_eq!(format_fixed_exact(Decimal::ZERO, 2).unwrap(), "0.00");

    // Tick misaligned values must be rejected, never silently rounded
    let bad = rust_decimal::Decimal::from_str_exact("10.005").unwrap();
    assert!(format_fixed_exact(bad, 2).is_err());

    // More precision than requested but trailing zeros = still exact
    let d = rust_decimal::Decimal::from_str_exact("3800.000").unwrap();
    assert_eq!(format_fixed_exact(d, 2).unwrap(), "3800.00");
}

#[test]
fn quantity_to_u32_exact_rejects_fractional_and_overflow() {
    assert_eq!(
        quantity_to_u32_exact(Decimal::from(1800)).unwrap(),
        1_800u32
    );
    let frac = rust_decimal::Decimal::from_str_exact("10.5").unwrap();
    assert!(quantity_to_u32_exact(frac).is_err());
    let neg = -Decimal::from(5);
    assert!(quantity_to_u32_exact(neg).is_err());
    let big = Decimal::from(4_294_967_296u64); // u32::MAX + 1
    assert!(quantity_to_u32_exact(big).is_err());
}

// ---------------------------------------------------------------------------
// Execution stream channel transport
// ---------------------------------------------------------------------------

#[tokio::test]
async fn channel_execution_stream_round_trip() {
    use tantra_core::FillReport;

    let (mut stream, sink) = ChannelExecutionStream::channel(8);
    let ack = OrderAck::new("ORD-1", uuid_v4(), OrderStatus::New, chrono::Utc::now());
    sink.send(BrokerExecutionEvent::OrderAck(ack.clone()))
        .await
        .unwrap();

    let fill = FillReport::new(
        "FILL-1",
        "ORD-1",
        ack.client_order_id,
        InstrumentId::try_new(Exchange::Nse, "TCS").unwrap(),
        OrderSide::Buy,
        Price::from_rupees("3050.00").unwrap(),
        Quantity::from_u64(10),
        "algo-te-core-test",
        chrono::Utc::now(),
        "default",
    );
    sink.try_send(BrokerExecutionEvent::Fill(fill.clone()))
        .unwrap();

    match stream.next_event().await.unwrap() {
        BrokerExecutionEvent::OrderAck(a) => assert_eq!(a.order_id, "ORD-1"),
        other => panic!("expected ack, got {other:?}"),
    }
    match stream.next_event().await.unwrap() {
        BrokerExecutionEvent::Fill(f) => assert_eq!(f.price.to_string(), "3050.00"),
        other => panic!("expected fill, got {other:?}"),
    }
}

#[tokio::test]
async fn stream_reports_transport_error_when_consumer_dropped() {
    let (stream, sink) = ChannelExecutionStream::channel(4);
    let ack = OrderAck::new("ORD-2", uuid_v4(), OrderStatus::New, chrono::Utc::now());
    sink.send(BrokerExecutionEvent::OrderAck(ack))
        .await
        .unwrap();
    drop(stream);
    let ack = OrderAck::new("ORD-3", uuid_v4(), OrderStatus::New, chrono::Utc::now());
    let err = sink
        .send(BrokerExecutionEvent::OrderAck(ack))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("consumer dropped"));
}

// ---------------------------------------------------------------------------
// Token bucket rate limiter
// ---------------------------------------------------------------------------

fn cfg(capacity: u64, rate: u64, initial: u64) -> RateLimiterConfig {
    RateLimiterConfig {
        capacity_tokens: Decimal::from(capacity),
        refill_rate_per_sec: Decimal::from(rate),
        initial_tokens: Decimal::from(initial),
    }
}

#[test]
fn broker_rate_catalog_matches_plan_limits() {
    let z = Catalog::zerodha_orders();
    assert_eq!(z.refill_rate_per_sec, Decimal::from(3));
    assert_eq!(z.capacity_tokens, Decimal::from(3));
    assert_eq!(
        BrokerRateCatalog::zerodha_general().refill_rate_per_sec,
        Decimal::from(10)
    );
    assert_eq!(Catalog::upstox().refill_rate_per_sec, Decimal::from(25));
    assert_eq!(Catalog::angelone().refill_rate_per_sec, Decimal::from(10));
    assert_eq!(
        BrokerRateCatalog::for_broker("upstox")
            .unwrap()
            .refill_rate_per_sec,
        Decimal::from(25)
    );
}

#[tokio::test]
async fn token_bucket_validates_config() {
    assert!(TokenBucketRateLimiter::new(cfg(0, 10, 10)).is_err());
    assert!(TokenBucketRateLimiter::new(cfg(10, 10, 11)).is_err());
    assert!(TokenBucketRateLimiter::new(cfg(10, 10, 10)).is_ok());
}

#[tokio::test]
async fn try_acquire_consumes_then_refills() {
    let limiter = TokenBucketRateLimiter::new(cfg(5, 100, 5)).unwrap();
    // Drain the bucket
    for _ in 0..5 {
        assert!(
            limiter
                .try_acquire(RequestPriority::Normal, Decimal::ONE)
                .await
                .unwrap()
        );
    }
    assert!(
        !limiter
            .try_acquire(RequestPriority::Normal, Decimal::ONE)
            .await
            .unwrap()
    );
    // Refill at 100/s → 100ms yields ~10 tokens
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        limiter
            .try_acquire(RequestPriority::Normal, Decimal::ONE)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn immediate_priority_bypasses_queues_sub_millisecond() {
    // Setup: only 1 token available, capacity 3. Three lower-priority (P2)
    // waiters each needing 2 tokens park in the queue (1 < 2, strict bucket).
    // A fresh P0 kill-switch arrival needs only 1 token — the fast path must
    // serve it instantly, jumping the parked P2 queue.
    let limiter = Arc::new(TokenBucketRateLimiter::new(cfg(3, 3, 1)).unwrap());

    // Ensure the three P2 waiters are queued before P0 arrives.
    for _ in 0..3 {
        let l = limiter.clone();
        tokio::spawn(async move {
            l.acquire_for(
                RequestPriority::Normal,
                Decimal::from(2),
                Duration::from_secs(5),
            )
            .await
        });
    }

    // Wait until all three are parked (tokens can only creep to 1.09 < 2).
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        limiter.queued_counts().await.get(&2).copied().unwrap_or(0),
        3,
        "expected 3 parked Normal-priority waiters"
    );

    // Emergency cancellation bypasses the entire queue in < 1ms.
    let t0 = Instant::now();
    limiter
        .acquire_for(
            RequestPriority::Immediate,
            Decimal::ONE,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    assert!(
        t0.elapsed() < Duration::from_millis(1),
        "kill-switch acquire took {:?} (>1ms)?! queue bypass failed",
        t0.elapsed()
    );
}

#[tokio::test]
async fn immediate_priority_wins_next_token_over_low_priority() {
    // Refill fast, start empty: a queued P3 and a later P0 — the first token
    // must go to P0 (strict priority), not the older P3 waiter.
    let limiter = Arc::new(TokenBucketRateLimiter::new(cfg(1, 1000, 0)).unwrap());

    let p3 = {
        let l = limiter.clone();
        tokio::spawn(async move {
            l.acquire_for(RequestPriority::Low, Decimal::ONE, Duration::from_secs(5))
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(20)).await; // let P3 park

    let t0 = Instant::now();
    let p0 = {
        let l = limiter.clone();
        tokio::spawn(async move {
            let _ = l
                .acquire_for(
                    RequestPriority::Immediate,
                    Decimal::ONE,
                    Duration::from_secs(5),
                )
                .await;
            t0.elapsed()
        })
    };

    // P0 should complete first and quickly.
    let t = tokio::time::timeout(Duration::from_millis(250), p0)
        .await
        .expect("P0 did not win the next token")
        .unwrap();
    assert!(t < Duration::from_millis(100), "P0 grant took {t:?}");
    // P3 completes after (its grant happens on a later token cycle).
    tokio::time::timeout(Duration::from_secs(3), p3)
        .await
        .expect("P3 eventually granted within test window")
        .expect("P3 task joined successfully")
        .expect("P3 acquire succeeded");
}

#[tokio::test]
async fn acquire_times_out_when_no_refill() {
    let limiter = TokenBucketRateLimiter::new(cfg(1, 0, 0)).unwrap();
    let err = limiter
        .acquire_for(
            RequestPriority::Normal,
            Decimal::ONE,
            Duration::from_millis(50),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("rate limiter exhausted"));

    // Stray tickets must not linger.
    {
        let q = limiter.queued_counts().await;
        assert!(q.values().all(|c| *c == 0));
    }
    // The limiter handle is intentionally non-mutating for diagnostics.
    let _ = &limiter;
}

#[tokio::test]
async fn rate_limiter_soak_thermostat_honors_budget() {
    // "1,000 concurrent tasks" pattern, scaled to a fast session: 400 tasks
    // each of cost 1 with capacity 100 / rate 200 per second must never
    // overshoot the bucket budget, must all succeed, and must take at least
    // (400-100)/200 = 1.5s to drain — proving real throttling.
    let limiter = Arc::new(TokenBucketRateLimiter::new(cfg(100, 200, 100)).unwrap());
    let granted = Arc::new(AtomicUsize::new(0));
    let t0 = Instant::now();

    let mut handles = Vec::with_capacity(400);
    for _ in 0..400 {
        let l = limiter.clone();
        let g = granted.clone();
        handles.push(tokio::spawn(async move {
            if l.acquire_for(
                RequestPriority::Normal,
                Decimal::ONE,
                Duration::from_secs(5),
            )
            .await
            .is_ok()
            {
                g.fetch_add(1, Ordering::SeqCst);
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    let elapsed = t0.elapsed();

    assert_eq!(
        granted.load(Ordering::SeqCst),
        400,
        "all acquires should succeed within budget"
    );
    assert!(
        elapsed >= Duration::from_millis(1200),
        "throttling failed: 400 tokens granted in {elapsed:?} with rate 200/s"
    );
    assert!(elapsed < Duration::from_secs(4));
}

#[tokio::test]
async fn adaptive_set_limits_clamps_balance() {
    let limiter = TokenBucketRateLimiter::new(cfg(10, 10, 10)).unwrap();
    limiter
        .set_limits(Decimal::from(3), Decimal::from(3))
        .await
        .unwrap();
    assert_eq!(limiter.available_tokens().await, Decimal::from(3));
    for _ in 0..3 {
        assert!(
            limiter
                .try_acquire(RequestPriority::Low, Decimal::ONE)
                .await
                .unwrap()
        );
    }
    assert!(
        !limiter
            .try_acquire(RequestPriority::Low, Decimal::ONE)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn same_priority_is_fifo() {
    // Exhaust the bucket, then queue two same-priority waiters: the first
    // queued must be granted before the second (no queue jumping within level).
    let limiter = Arc::new(TokenBucketRateLimiter::new(cfg(1, 500, 1)).unwrap());
    // Drain
    assert!(
        limiter
            .try_acquire(RequestPriority::Normal, Decimal::ONE)
            .await
            .unwrap()
    );

    let order = Arc::new(std::sync::Mutex::new(Vec::new()));

    let waiters = (0..2)
        .map(|i| {
            let l = limiter.clone();
            let order = order.clone();
            tokio::spawn(async move {
                l.acquire_for(
                    RequestPriority::Normal,
                    Decimal::ONE,
                    Duration::from_secs(5),
                )
                .await
                .unwrap();
                order.lock().unwrap().push(format!("w{i}:first"));
            })
        })
        .collect::<Vec<_>>();
    tokio::time::sleep(Duration::from_millis(30)).await;
    warn_queue(&limiter).await;
    for w in waiters {
        w.await.unwrap();
    }
    let order = order.lock().unwrap();
    assert_eq!(
        order[0], "w0:first",
        "FIFO violated within same priority: {order:?}"
    );
    assert_eq!(order[1], "w1:first");
}

async fn warn_queue(limiter: &TokenBucketRateLimiter) {
    let counts = limiter.queued_counts().await;
    let total: usize = counts.values().sum();
    assert!(total <= 2, "unexpected queue depth {counts:?}");
}

// ---------------------------------------------------------------------------
// RateLimitedBroker wrapper
// ---------------------------------------------------------------------------

/// Recording broker that logs the operation order it receives.
#[derive(Debug)]
struct RecordingBroker {
    log: Arc<Mutex<Vec<&'static str>>>,
    done_tx: Arc<tokio::sync::mpsc::UnboundedSender<&'static str>>,
}

impl RecordingBroker {
    fn new(done_tx: Arc<tokio::sync::mpsc::UnboundedSender<&'static str>>) -> Self {
        Self {
            log: Arc::new(Mutex::new(Vec::new())),
            done_tx,
        }
    }
}

#[async_trait::async_trait]
impl BrokerExecutor for RecordingBroker {
    fn name(&self) -> &str {
        "recording"
    }
    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerErrorAlias> {
        self.log.lock().await.push("place");
        self.done_tx.send("place").unwrap();
        Ok(OrderAck::new(
            req.instrument.symbol(),
            req.client_order_id,
            OrderStatus::New,
            chrono::Utc::now(),
        ))
    }
    async fn cancel_order(
        &self,
        _req: &tantra_core::CancelRequest,
    ) -> Result<(), BrokerErrorAlias> {
        self.log.lock().await.push("cancel");
        self.done_tx.send("cancel").unwrap();
        Ok(())
    }
    async fn get_order_status(&self, _order_id: &str) -> Result<OrderStatus, BrokerErrorAlias> {
        self.log.lock().await.push("status");
        self.done_tx.send("status").unwrap();
        Ok(OrderStatus::New)
    }
}

use tantra_exec_core::BrokerError as BrokerErrorAlias;

#[tokio::test]
async fn rate_limited_wrapper_prioritizes_cancellations() {
    // One token capacity, slow refill: schedule a place (Normal, queued) and a
    // kill-switch-style cancel; the cancel must reach the broker first even
    // though the place was enqueued earlier... NOTE: the wrapper maps
    // `cancel_order` to High (P1), so P1 must be granted before Normal.
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let inner = RecordingBroker::new(Arc::new(tx));
    let broker = Arc::new(RateLimitedBroker::with_config(inner, cfg(1, 2, 1)).unwrap());

    // Drain the only token with a background fetch.
    let fetch = {
        let b = broker.clone();
        tokio::task::spawn(async move { b.get_order_status("X").await })
    };
    tokio::time::sleep(Duration::from_millis(10)).await;

    // Now competing ops while bucket is empty (rate 2/s → token every 500ms).
    let place = {
        let b = broker.clone();
        tokio::task::spawn(async move { b.place_order(limit_req("INFY", 10, "1600.00")).await })
    };
    tokio::time::sleep(Duration::from_millis(10)).await;

    let cancel = {
        let b = broker.clone();
        tokio::task::spawn(async move { b.cancel_order(&cancel_req("ORD-X")).await })
    };
    tokio::time::sleep(Duration::from_millis(10)).await;

    // Immediate kill-switch jumps everything, first token after drain.
    let now_verdict = {
        let b = broker.clone();
        tokio::task::spawn(async move { b.cancel_order_now(&cancel_req("ORD-X")).await })
    };

    // Expected token-consumption order:
    // 1. status (grabbed initial token), 2. immediate cancel, 3. high cancel, 4. place
    let mut got = Vec::new();
    for _ in 0..4 {
        got.push(
            tokio::time::timeout(Duration::from_secs(4), rx.recv())
                .await
                .expect("broker op never granted")
                .unwrap(),
        );
    }
    assert_eq!(
        got,
        vec!["status", "cancel", "cancel", "place"],
        "priority dispatch violated; account ops order = {got:?}"
    );
    let _ = (
        place.await.unwrap(),
        cancel.await.unwrap(),
        now_verdict.await.unwrap(),
        fetch.await.unwrap(),
    );
}

// ---------------------------------------------------------------------------
// Risk gate: modify / bracket / shared engine (root gap 0013, ADR 0008)
// ---------------------------------------------------------------------------

fn gated_registered() -> (RiskGatedExecutor<MockBrokerExecutor>, SharedRiskEngine) {
    let engine = SharedRiskEngine::new(RiskEngine::default());
    engine.with(|e| {
        e.register_algo_by(
            &tantra_risk::OperatorId::service("test"),
            &AlgoId::new("algo-te-core-test"),
            chrono::Utc::now(),
        )
    });
    (
        RiskGatedExecutor::new(MockBrokerExecutor::accept_all(), engine.clone()),
        engine,
    )
}

fn assert_refusal(err: BrokerError) -> RiskRefusal {
    match err {
        BrokerError::RiskRefusal(inner) => *inner,
        other => panic!("expected risk refusal, got {other:?}"),
    }
}

fn cancel_req(order_id: &str) -> tantra_core::CancelRequest {
    tantra_exec_core::cancel_by_order_id(
        InstrumentId::try_new(Exchange::Nse, "TCS").unwrap(),
        order_id,
    )
}

fn modify_req(order_id: &str, price: Option<Price>) -> tantra_core::ModifyRequest {
    let mut req = tantra_core::ModifyRequest::new(
        InstrumentId::try_new(Exchange::Nse, "TCS").unwrap(),
        AlgoId::new("algo"),
    );
    req.order_id = Some(tantra_core::VenueOrderId::new(order_id));
    req.new_price = price;
    req
}

fn new_price(p: &str) -> Option<Price> {
    Some(Price::from_rupees(p).unwrap())
}

#[tokio::test]
async fn modify_of_unknown_order_is_refused_fail_closed() {
    let (gated, _engine) = gated_registered();
    let err = gated
        .modify_order(&modify_req("no-such-order", new_price("3001.00")))
        .await
        .unwrap_err();
    assert!(matches!(
        assert_refusal(err),
        RiskRefusal::InvalidOrder { .. }
    ));
}

#[tokio::test]
async fn modify_after_global_halt_is_refused() {
    let (gated, engine) = gated_registered();
    let ack = gated
        .place_order(limit_req("TCS", 10, "3000.00"))
        .await
        .unwrap();
    engine.with(|e| e.halt_global("kill", chrono::Utc::now()));
    let err = gated
        .modify_order(&modify_req(&ack.order_id, new_price("3001.00")))
        .await
        .unwrap_err();
    assert!(matches!(
        assert_refusal(err),
        RiskRefusal::GlobalHalted { .. }
    ));
}

#[tokio::test]
async fn modify_of_known_order_passes_the_gate_while_active() {
    let (gated, _engine) = gated_registered();
    let ack = gated
        .place_order(limit_req("TCS", 10, "3000.00"))
        .await
        .unwrap();
    // The mock adapter has no modify support: reaching the broker proves the
    // gate passed (the error is not a risk refusal).
    let err = gated
        .modify_order(&modify_req(&ack.order_id, new_price("3001.00")))
        .await
        .unwrap_err();
    assert!(!matches!(err, BrokerError::RiskRefusal(_)), "got {err:?}");
}

#[tokio::test]
async fn modify_after_cancel_is_refused_as_unknown() {
    let (gated, _engine) = gated_registered();
    let ack = gated
        .place_order(limit_req("TCS", 10, "3000.00"))
        .await
        .unwrap();
    BrokerExecutor::cancel_order(&gated, &cancel_req(&ack.order_id))
        .await
        .unwrap();
    let err = gated
        .modify_order(&modify_req(&ack.order_id, new_price("3001.00")))
        .await
        .unwrap_err();
    assert!(matches!(
        assert_refusal(err),
        RiskRefusal::InvalidOrder { .. }
    ));
}

fn bracket_spec(algo: &str) -> tantra_exec_core::BracketOrderSpec {
    let entry = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(2),
        InstrumentId::try_new(Exchange::Nse, "TCS").unwrap(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("3000.00").unwrap()),
        Quantity::from_u64(10),
        algo,
    );
    tantra_exec_core::BracketOrderSpec::new(
        entry,
        Price::from_rupees("2950.00").unwrap(),
        vec![],
        None,
    )
    .unwrap()
}

#[tokio::test]
async fn bracket_entry_is_gated_for_unregistered_algo_and_halt() {
    let (gated, engine) = gated_registered();
    let err = gated
        .submit_bracket(bracket_spec("algo-unregistered"))
        .await
        .unwrap_err();
    assert!(matches!(err, BrokerError::RiskRefusal(_)), "got {err:?}");

    engine.with(|e| e.halt_global("kill", chrono::Utc::now()));
    let err = gated
        .submit_bracket(bracket_spec("algo-te-core-test"))
        .await
        .unwrap_err();
    assert!(matches!(
        assert_refusal(err),
        RiskRefusal::GlobalHalted { .. }
    ));
    assert!(gated.inner().placed_orders().await.is_empty());
}

#[tokio::test]
async fn gates_built_from_one_shared_engine_share_halts() {
    let engine = SharedRiskEngine::new(RiskEngine::default());
    engine.with(|e| {
        e.register_algo_by(
            &tantra_risk::OperatorId::service("test"),
            &AlgoId::new("algo-te-core-test"),
            chrono::Utc::now(),
        )
    });
    let a = RiskGatedExecutor::new(MockBrokerExecutor::accept_all(), engine.clone());
    let b = RiskGatedExecutor::new(MockBrokerExecutor::accept_all(), engine.clone());
    assert!(a.risk_engine().same_engine(b.risk_engine()));
    a.risk_engine()
        .with(|e| e.halt_global("kill", chrono::Utc::now()));
    let err = b
        .place_order(limit_req("TCS", 10, "3000.00"))
        .await
        .unwrap_err();
    assert!(matches!(
        assert_refusal(err),
        RiskRefusal::GlobalHalted { .. }
    ));
}

fn gated_with_native_brackets() -> (RiskGatedExecutor<MockBrokerExecutor>, SharedRiskEngine) {
    let engine = SharedRiskEngine::new(RiskEngine::default());
    engine.with(|e| {
        e.register_algo_by(
            &tantra_risk::OperatorId::service("test"),
            &AlgoId::new("algo-te-core-test"),
            chrono::Utc::now(),
        )
    });
    let caps = tantra_exec_core::BracketCapabilities {
        native_bo: true,
        ..tantra_exec_core::BracketCapabilities::none()
    };
    let mock = MockBrokerExecutor::accept_all().with_bracket_capabilities(caps);
    (RiskGatedExecutor::new(mock, engine.clone()), engine)
}

#[tokio::test]
async fn stop_update_of_unknown_bracket_is_refused() {
    let (gated, _engine) = gated_with_native_brackets();
    let err = gated
        .modify_stop("BR-unknown", Price::from_rupees("2960.00").unwrap(), None)
        .await
        .unwrap_err();
    assert!(matches!(
        assert_refusal(err),
        RiskRefusal::InvalidOrder { .. }
    ));
}

#[tokio::test]
async fn stop_may_tighten_but_never_widen() {
    let (gated, _engine) = gated_with_native_brackets();
    let ticket = gated
        .submit_bracket(bracket_spec("algo-te-core-test"))
        .await
        .unwrap();
    // Long entry with stop 2950: widening to 2900 is refused before the broker.
    let err = gated
        .modify_stop(
            &ticket.bracket_id,
            Price::from_rupees("2900.00").unwrap(),
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        assert_refusal(err),
        RiskRefusal::StopWideningDenied { .. }
    ));
    // Tightening to 2970 passes; the gate then tracks 2970 as the current stop.
    gated
        .modify_stop(
            &ticket.bracket_id,
            Price::from_rupees("2970.00").unwrap(),
            None,
        )
        .await
        .unwrap();
    let err = gated
        .modify_stop(
            &ticket.bracket_id,
            Price::from_rupees("2960.00").unwrap(),
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        assert_refusal(err),
        RiskRefusal::StopWideningDenied { .. }
    ));
}
