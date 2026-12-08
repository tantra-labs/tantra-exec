//! M3 §5.1 SEBI freeze-limit & TWAP quantity conservation property verification.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use proptest::prelude::*;
use rust_decimal::Decimal;
use tantra_core::{Clock, OrderStatus};
use tantra_exec_router::slicer::{
    FreezeLimitCatalog, FreezeLimitSlicer, InMemoryParentOrderStore, ParentOrderStore, SlicerClock,
    TwapChase, TwapConfig, TwapPlan, plan_against_limit, run_twap_with,
};

#[path = "slicer_common/mod.rs"]
mod common;
use common::{ScriptedBroker, ScriptedStream, cancelled_event, fill_event, parent_request};

#[derive(Debug, Clone)]
struct InstantVirtualClock {
    now: Arc<Mutex<DateTime<Utc>>>,
}

impl InstantVirtualClock {
    fn new(now: DateTime<Utc>) -> Self {
        Self {
            now: Arc::new(Mutex::new(now)),
        }
    }
}

impl Clock for InstantVirtualClock {
    fn now(&self) -> DateTime<Utc> {
        *self.now.lock().unwrap()
    }
}

#[async_trait]
impl SlicerClock for InstantVirtualClock {
    async fn sleep(&self, duration: Duration) {
        if let Ok(delta) = chrono::Duration::from_std(duration) {
            *self.now.lock().unwrap() += delta;
        }
    }
}

proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig::with_cases(10_000))]
    #[test]
    fn no_child_exceeds_freeze(
        quantity in 1u64..1_000_000u64,
        freeze in 1u64..10_000u64,
    ) {
        let parent = parent_request(quantity);
        let plan = plan_against_limit(&parent, Some(freeze)).unwrap();
        let legs = plan.legs.len() as u64;
        prop_assert_eq!(legs, quantity.div_ceil(freeze), "N = ⌈Q/Qfreeze⌉");

        let mut total = 0u64;
        for (index, leg) in plan.legs.iter().enumerate() {
            let child = leg.quantity.value().to_string().parse::<u64>().unwrap();
            prop_assert!(child <= freeze, "leg {index} {child} breaches {freeze}");
            prop_assert_eq!(leg.index as usize, index);
            total += child;
        }
        prop_assert_eq!(total, quantity, "children reconstruct the parent exactly");
    }

    #[test]
    fn no_limit_passes_through_single_leg(quantity in 1u64..1_000_000u64) {
        let parent = parent_request(quantity);
        let plan = plan_against_limit(&parent, None).unwrap();
        prop_assert_eq!(plan.legs.len(), 1);
        prop_assert_eq!(plan.legs[0].quantity.value().to_string(), quantity.to_string());
    }
}

proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig::with_cases(64))]
    #[test]
    fn twap_never_overfills_across_partial_fills_chases_and_crashes(
        quantity in 10u64..500u64,
        slices in 1u32..8u32,
        freeze in 5u64..200u64,
        chase_first_leg in any::<bool>(),
        crash_before_leg_finish in any::<bool>(),
        overfill_bonus in 0u64..100u64,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let catalog = FreezeLimitCatalog::new().with_default_freeze(Some(freeze));
            let _ = FreezeLimitSlicer::new(Arc::new(catalog.clone()));
            let parent = parent_request(quantity);
            let start = DateTime::from_timestamp(1_735_000_000, 0).unwrap();
            let chase = TwapChase::with_tick(1, "0.05", Duration::from_secs(10)).unwrap();
            let cfg = TwapConfig {
                slices,
                horizon: Duration::from_secs(60),
                jitter: Duration::from_millis(50),
                chase: Some(chase.clone()),
            };
            let plan = TwapPlan::build(&parent, &cfg, &catalog, start, 42).unwrap();

            let mut order_ids = Vec::new();
            let mut events = Vec::new();
            let mut seq = 0usize;
            for (idx, leg) in plan.legs.iter().enumerate() {
                let leg_qty = leg.quantity.value().to_string().parse::<u64>().unwrap();
                if idx == 0 && chase_first_leg && leg_qty > 1 {
                    let first_id = format!("P-{seq}");
                    seq += 1;
                    let chased_id = format!("P-{seq}");
                    seq += 1;
                    order_ids.push(first_id.clone());
                    order_ids.push(chased_id.clone());
                    let partial = leg_qty / 2;
                    let rest = leg_qty - partial;
                    events.push(fill_event(&first_id, partial));
                    events.push(cancelled_event(&first_id));
                    events.push(fill_event(&chased_id, rest + overfill_bonus));
                } else {
                    let oid = format!("P-{seq}");
                    seq += 1;
                    order_ids.push(oid.clone());
                    events.push(fill_event(&oid, leg_qty + overfill_bonus));
                }
            }

            let broker = ScriptedBroker::new(order_ids);
            let store = InMemoryParentOrderStore::new();
            let clock = InstantVirtualClock::new(start);

            if crash_before_leg_finish && !events.is_empty() {
                // Inject a stream drop after the first event, then resume with remaining events.
                let first_event = vec![events.remove(0)];
                let mut stream1: Box<dyn tantra_exec_core::ExecutionStream> =
                    Box::new(ScriptedStream::new(first_event));
                let _ = run_twap_with(
                    &broker,
                    stream1.as_mut(),
                    &parent,
                    &plan,
                    Some(&chase),
                    &clock,
                    &store,
                )
                .await;
                // Re-sync broker book filled status if the first fill landed before crash
                // (clone order_id out first so the book MutexGuard drops before update_snapshot).
                let first_oid = broker.placed().first().and_then(|first_placed| {
                    broker
                        .book
                        .lock()
                        .unwrap()
                        .iter()
                        .find(|s| s.client_order_id == Some(first_placed.client_order_id.as_uuid()))
                        .map(|s| s.order_id.clone())
                });
                if let Some(oid) = first_oid {
                    let filled_so_far = store
                        .load(plan.parent_client_order_id)
                        .unwrap()
                        .map(|s| s.legs[0].step_filled_quantity.to_string().parse::<u64>().unwrap_or(0))
                        .unwrap_or(0);
                    let status = if filled_so_far >= plan.legs[0].quantity.value().to_string().parse::<u64>().unwrap() {
                        OrderStatus::Filled
                    } else if filled_so_far > 0 {
                        OrderStatus::PartiallyFilled
                    } else {
                        OrderStatus::New
                    };
                    broker.update_snapshot(&oid, filled_so_far, status);
                }
            }

            let mut stream2: Box<dyn tantra_exec_core::ExecutionStream> =
                Box::new(ScriptedStream::new(events));
            let outcome = run_twap_with(
                &broker,
                stream2.as_mut(),
                &parent,
                &plan,
                Some(&chase),
                &clock,
                &store,
            )
            .await
            .unwrap();

            prop_assert!(
                outcome.filled.value() <= Decimal::from(quantity),
                "overfill: filled {} > parent {}",
                outcome.filled.value(),
                quantity
            );
            // Every newly placed child order must never exceed freeze limit.
            for child in broker.placed() {
                prop_assert!(child.quantity.value() <= Decimal::from(freeze));
            }
            prop_assert_eq!(outcome.filled.value(), Decimal::from(quantity));
            Ok(())
        })?;
    }
}
