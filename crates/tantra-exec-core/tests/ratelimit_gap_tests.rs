//! TDD tests for Gap 0010: multi-class (`RateClass`), `(broker, account_id)`-keyed,
//! paused-clock (`tokio::time`), `RateLimitStore`-backed token bucket rate limiter.

use std::sync::Arc;
use std::time::Duration;

use proptest::prelude::*;
use rust_decimal::Decimal;
use tantra_core::{
    Exchange, InstrumentId, OrderAck, OrderRequest, OrderSide, OrderStatus, OrderType, Price,
    Quantity,
};
use tantra_exec_core::ratelimit::{
    BrokerRateCatalog, DEFAULT_MAX_WAIT, InMemoryRateLimitStore, RateClass, RateLimitKey,
    RateLimitStore, RateLimitedBroker, RateLimiterConfig, RequestPriority, TokenBucketRateLimiter,
};
use tantra_exec_core::{BrokerError, BrokerExecutor};

struct NamedMockBroker {
    broker_name: &'static str,
}

#[async_trait::async_trait]
impl BrokerExecutor for NamedMockBroker {
    fn name(&self) -> &str {
        self.broker_name
    }

    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError> {
        Ok(OrderAck::new(
            format!("ORD-{}", req.instrument.symbol()),
            req.client_order_id,
            OrderStatus::New,
            chrono::Utc::now(),
        ))
    }

    async fn cancel_order(&self, _req: &tantra_core::CancelRequest) -> Result<(), BrokerError> {
        Ok(())
    }

    async fn get_order_status(&self, _order_id: &str) -> Result<OrderStatus, BrokerError> {
        Ok(OrderStatus::New)
    }
}

fn sample_req(sym: &str) -> OrderRequest {
    OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(101),
        InstrumentId::try_new(Exchange::Nse, sym).unwrap(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("1500.00").unwrap()),
        Quantity::from_u64(1),
        "algo-rl-test",
    )
}

#[test]
fn unknown_broker_preset_returns_error() {
    let err = BrokerRateCatalog::for_broker("aliceblue").unwrap_err();
    assert!(matches!(err, BrokerError::InvalidRequest(_)));

    let err_class = BrokerRateCatalog::for_broker_class("", RateClass::Order).unwrap_err();
    assert!(matches!(err_class, BrokerError::InvalidRequest(_)));

    let err_limiter = TokenBucketRateLimiter::for_broker("nonexistent-broker").unwrap_err();
    assert!(matches!(err_limiter, BrokerError::InvalidRequest(_)));

    let err_wrapped = match RateLimitedBroker::preset(NamedMockBroker {
        broker_name: "unknown-venue",
    }) {
        Ok(_) => panic!("expected InvalidRequest for unknown broker preset"),
        Err(err) => err,
    };
    assert!(matches!(err_wrapped, BrokerError::InvalidRequest(_)));
}

#[test]
fn broker_catalog_exposes_per_class_limits() {
    assert_eq!(
        BrokerRateCatalog::for_broker_class("zerodha", RateClass::Order)
            .unwrap()
            .refill_rate_per_sec,
        Decimal::from(3)
    );
    assert_eq!(
        BrokerRateCatalog::for_broker_class("zerodha", RateClass::Modify)
            .unwrap()
            .refill_rate_per_sec,
        Decimal::from(3)
    );
    assert_eq!(
        BrokerRateCatalog::for_broker_class("zerodha", RateClass::Read)
            .unwrap()
            .refill_rate_per_sec,
        Decimal::from(10)
    );
    assert_eq!(
        BrokerRateCatalog::for_broker_class("upstox", RateClass::Order)
            .unwrap()
            .refill_rate_per_sec,
        Decimal::from(25)
    );
    assert_eq!(
        BrokerRateCatalog::for_broker_class("angelone", RateClass::Read)
            .unwrap()
            .refill_rate_per_sec,
        Decimal::from(10)
    );
}

#[tokio::test(start_paused = true)]
async fn paused_clock_refills_and_caps_default_max_wait() {
    assert!(DEFAULT_MAX_WAIT <= Duration::from_secs(30));

    let limiter = TokenBucketRateLimiter::new(RateLimiterConfig {
        capacity_tokens: Decimal::from(2),
        refill_rate_per_sec: Decimal::from(1),
        initial_tokens: Decimal::ZERO,
    })
    .unwrap();

    // Advancing paused tokio clock refills exact decimal tokens with zero wall-clock wait.
    assert!(
        !limiter
            .try_acquire(RequestPriority::Normal, Decimal::ONE)
            .await
            .unwrap()
    );
    tokio::time::advance(Duration::from_millis(1500)).await;
    assert_eq!(
        limiter.available_tokens().await,
        Decimal::from_str_exact("1.5").unwrap()
    );
    assert!(
        limiter
            .try_acquire(RequestPriority::Normal, Decimal::ONE)
            .await
            .unwrap()
    );

    // acquire() uses bounded DEFAULT_MAX_WAIT instead of waiting 24 hours.
    let zero_rate = TokenBucketRateLimiter::new(RateLimiterConfig {
        capacity_tokens: Decimal::from(1),
        refill_rate_per_sec: Decimal::ZERO,
        initial_tokens: Decimal::ZERO,
    })
    .unwrap();
    let started = tokio::time::Instant::now();
    let err = zero_rate
        .acquire(RequestPriority::Normal, Decimal::ONE)
        .await
        .unwrap_err();
    assert!(matches!(err, BrokerError::RateLimited(_)));
    assert_eq!(started.elapsed(), DEFAULT_MAX_WAIT);
}

#[tokio::test(start_paused = true)]
async fn read_polling_never_starves_order_placement_on_zerodha_preset() {
    let broker = Arc::new(
        RateLimitedBroker::preset(NamedMockBroker {
            broker_name: "zerodha",
        })
        .unwrap()
        .max_wait(Duration::from_millis(50)),
    );

    // Exhaust all 10 Zerodha Read tokens with background status polls.
    for _ in 0..10 {
        broker.get_order_status("ORD-1").await.unwrap();
    }
    let read_err = broker.get_order_status("ORD-1").await.unwrap_err();
    assert!(matches!(read_err, BrokerError::RateLimited(_)));

    // Order bucket (3/s burst 3) must remain completely untouched and immediately available.
    for _ in 0..3 {
        broker.place_order(sample_req("RELIANCE")).await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn in_memory_rate_limit_store_isolates_accounts() {
    let store = Arc::new(InMemoryRateLimitStore::new());
    let cfg = BrokerRateCatalog::zerodha_orders();
    let acct_a = RateLimitKey::new("zerodha", "ACCT-A", RateClass::Order);
    let acct_b = RateLimitKey::new("zerodha", "ACCT-B", RateClass::Order);

    for _ in 0..3 {
        assert!(
            store
                .try_acquire(&acct_a, &cfg, Decimal::ONE)
                .await
                .unwrap()
        );
    }
    assert!(
        !store
            .try_acquire(&acct_a, &cfg, Decimal::ONE)
            .await
            .unwrap()
    );

    // Second account has full isolated budget.
    assert!(
        store
            .try_acquire(&acct_b, &cfg, Decimal::ONE)
            .await
            .unwrap()
    );

    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(
        store
            .try_acquire(&acct_a, &cfg, Decimal::ONE)
            .await
            .unwrap()
    );
}

proptest! {
    #[test]
    fn proptest_token_bucket_refill_never_negative_or_above_capacity(
        cap in 1u64..100,
        rate in 0u64..200,
        steps in proptest::collection::vec((0u64..3000, 1u64..10), 1..20),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        rt.block_on(async move {
            let cap_dec = Decimal::from(cap);
            let cfg = RateLimiterConfig {
                capacity_tokens: cap_dec,
                refill_rate_per_sec: Decimal::from(rate),
                initial_tokens: cap_dec,
            };
            let limiter = TokenBucketRateLimiter::new(cfg).unwrap();

            for (advance_ms, cost_u64) in steps {
                tokio::time::advance(Duration::from_millis(advance_ms)).await;
                let avail_before = limiter.available_tokens().await;
                prop_assert!(avail_before >= Decimal::ZERO);
                prop_assert!(avail_before <= cap_dec);

                let cost = Decimal::from(cost_u64);
                let granted = limiter.try_acquire(RequestPriority::Normal, cost).await.unwrap();
                let avail_after = limiter.available_tokens().await;
                prop_assert!(avail_after >= Decimal::ZERO);
                prop_assert!(avail_after <= cap_dec);
                if granted {
                    prop_assert!(avail_before >= cost);
                    prop_assert_eq!(avail_after, avail_before - cost);
                } else {
                    prop_assert_eq!(avail_after, avail_before);
                }
            }
            Ok(())
        })?;
    }
}

struct TradeBroker;

#[async_trait::async_trait]
impl BrokerExecutor for TradeBroker {
    fn name(&self) -> &str {
        "zerodha"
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
    async fn fetch_trades(
        &self,
        order_id: &str,
    ) -> Result<Vec<tantra_exec_core::BrokerTrade>, BrokerError> {
        Ok(vec![tantra_exec_core::BrokerTrade {
            trade_id: "T1".into(),
            order_id: order_id.into(),
            price: Price::from_rupees("101.25").unwrap(),
            quantity: Quantity::from_u64(3),
            timestamp: chrono::Utc::now(),
            fee: None,
            fee_breakdown: None,
        }])
    }
}

#[tokio::test]
async fn rate_limited_broker_forwards_fetch_trades_on_the_read_budget() {
    let broker = RateLimitedBroker::preset(TradeBroker)
        .unwrap()
        .max_wait(Duration::from_millis(50));
    let trades = broker.fetch_trades("ORD-9").await.unwrap();
    assert_eq!(trades.len(), 1);
    assert_eq!(trades[0].order_id, "ORD-9");
    // Zerodha Read bucket holds 10 tokens: the call above spent one.
    for _ in 0..9 {
        broker.fetch_trades("ORD-9").await.unwrap();
    }
    let err = broker.fetch_trades("ORD-9").await.unwrap_err();
    assert!(matches!(err, BrokerError::RateLimited(_)));
}
