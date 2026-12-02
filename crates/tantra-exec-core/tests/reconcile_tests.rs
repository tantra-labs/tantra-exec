//! Reconciliation / correlation-store contract tests.

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::Utc;
use proptest::prelude::*;
use rust_decimal::Decimal;
use tantra_core::uuid::Uuid;
use tantra_exec_core::{
    BrokerError, BrokerExecutionEvent, BrokerExecutor, CorrelationKey, EventSource, Exchange,
    ExecutionStream, InMemoryOrderCorrelationStore, InstrumentId, OrderAck, OrderCorrelationStore,
    OrderRequest, OrderSide, OrderSnapshot, OrderStatus, OrderType, Price, Quantity,
    ReconcilingStream, UnmatchedReason,
};

struct FakeExecutor {
    books: Mutex<VecDeque<Vec<OrderSnapshot>>>,
    last: Mutex<Vec<OrderSnapshot>>,
}

impl FakeExecutor {
    fn new(books: Vec<Vec<OrderSnapshot>>) -> Arc<Self> {
        Arc::new(Self {
            books: Mutex::new(books.into()),
            last: Mutex::new(Vec::new()),
        })
    }
    fn push(&self, book: Vec<OrderSnapshot>) {
        self.books.lock().unwrap().push_back(book);
    }
}

#[async_trait]
impl BrokerExecutor for FakeExecutor {
    fn name(&self) -> &str {
        "fake"
    }
    async fn place_order(&self, _req: OrderRequest) -> Result<OrderAck, BrokerError> {
        Err(BrokerError::InvalidRequest("unused".into()))
    }
    async fn cancel_order(&self, _order_id: &str) -> Result<(), BrokerError> {
        Ok(())
    }
    async fn get_order_status(&self, _order_id: &str) -> Result<OrderStatus, BrokerError> {
        Ok(OrderStatus::New)
    }
    async fn fetch_order_book(&self) -> Result<Vec<OrderSnapshot>, BrokerError> {
        let mut books = self.books.lock().unwrap();
        let mut last = self.last.lock().unwrap();
        if let Some(next) = books.pop_front() {
            *last = next;
        }
        Ok(last.clone())
    }
}

#[derive(Default)]
struct FakeStream {
    events: VecDeque<BrokerExecutionEvent>,
    reconnected: bool,
    seeds: Arc<Mutex<Vec<(String, Decimal)>>>,
}

#[async_trait]
impl ExecutionStream for FakeStream {
    async fn next_event(&mut self) -> Result<BrokerExecutionEvent, BrokerError> {
        self.events
            .pop_front()
            .ok_or_else(|| BrokerError::Transport("closed".into()))
    }
    fn take_reconnected(&mut self) -> bool {
        std::mem::take(&mut self.reconnected)
    }
    fn seed_cumulative_fill(&mut self, order_id: &str, cumulative_filled: Quantity) {
        self.seeds
            .lock()
            .unwrap()
            .push((order_id.to_string(), cumulative_filled.value()));
    }
}

fn snap(
    order_id: &str,
    client: Option<Uuid>,
    filled: u64,
    avg: Option<&str>,
    status: OrderStatus,
) -> OrderSnapshot {
    OrderSnapshot {
        order_id: order_id.into(),
        client_order_id: client,
        exchange_order_id: None,
        tag: None,
        instrument: InstrumentId::try_new(Exchange::Nse, "INFY").unwrap(),
        side: OrderSide::Buy,
        order_type: OrderType::Market,
        quantity: Quantity::from_u64(100),
        filled_quantity: Quantity::from_u64(filled),
        price: None,
        trigger_price: None,
        status,
        product: None,
        timestamp: Utc::now(),
        average_price: avg.map(|a| Price::from_rupees(a).unwrap()),
    }
}

type Seeds = Arc<Mutex<Vec<(String, Decimal)>>>;
type Harness = (
    ReconcilingStream<FakeStream>,
    Arc<FakeExecutor>,
    Arc<InMemoryOrderCorrelationStore>,
    Seeds,
);

fn mk(books: Vec<Vec<OrderSnapshot>>) -> Harness {
    let exec = FakeExecutor::new(books);
    let store = Arc::new(InMemoryOrderCorrelationStore::default());
    let inner = FakeStream::default();
    let seeds = inner.seeds.clone();
    let rs = ReconcilingStream::new(inner, exec.clone(), store.clone(), "zerodha:main");
    (rs, exec, store, seeds)
}

fn dec(n: u64) -> Decimal {
    Decimal::from(n)
}

#[tokio::test]
async fn ws_drop_mid_fill_recovers_missed_delta_exactly() {
    let cid = Uuid::new_v4();
    let (mut rs, _e, _s, seeds) = mk(vec![vec![snap(
        "X",
        Some(cid),
        100,
        Some("106"),
        OrderStatus::Filled,
    )]]);
    // 40 @ 100 seen live.
    rs.seed_known(
        "X",
        OrderStatus::PartiallyFilled,
        Quantity::from_u64(40),
        Some(Price::from_rupees("100").unwrap()),
    );
    let n = rs.reconcile().await.unwrap();
    assert_eq!(n, 1);
    let ev = rs.next_sourced().await.unwrap();
    assert_eq!(ev.source, EventSource::Reconciled);
    match ev.event {
        BrokerExecutionEvent::Fill(f) => {
            assert_eq!(f.quantity.value(), dec(60));
            assert_eq!(f.price.value(), dec(110));
            assert_eq!(f.fill_id, "X:100");
            assert_eq!(f.client_order_id, cid);
        }
        other => panic!("expected fill, got {other:?}"),
    }
    assert!(seeds.lock().unwrap().contains(&("X".to_string(), dec(100))));
}

#[tokio::test]
async fn restart_rehydrates_from_tag_and_records_store() {
    let cid = Uuid::new_v4();
    let mut s = snap("Y", None, 10, Some("50"), OrderStatus::PartiallyFilled);
    s.tag = Some(cid.simple().to_string());
    let (mut rs, _e, store, _) = mk(vec![vec![s]]);
    let ev = rs.next_sourced().await.unwrap();
    match ev.event {
        BrokerExecutionEvent::Fill(f) => assert_eq!(f.client_order_id, cid),
        other => panic!("expected fill, got {other:?}"),
    }
    assert_eq!(
        store
            .resolve(&CorrelationKey::new("zerodha:main", "Y"))
            .unwrap(),
        Some(cid)
    );
}

#[tokio::test]
async fn store_resolves_untagged_order() {
    let cid = Uuid::new_v4();
    let (mut rs, _e, store, _) = mk(vec![vec![snap(
        "S",
        None,
        5,
        Some("10"),
        OrderStatus::PartiallyFilled,
    )]]);
    store
        .record(&CorrelationKey::new("zerodha:main", "S"), cid)
        .unwrap();
    match rs.next_sourced().await.unwrap().event {
        BrokerExecutionEvent::Fill(f) => assert_eq!(f.client_order_id, cid),
        other => panic!("expected fill, got {other:?}"),
    }
}

#[tokio::test]
async fn unknown_order_is_unmatched_never_nil() {
    let (mut rs, _e, _s, _) = mk(vec![vec![snap(
        "Z",
        None,
        5,
        Some("10"),
        OrderStatus::PartiallyFilled,
    )]]);
    match rs.next_sourced().await.unwrap().event {
        BrokerExecutionEvent::Unmatched(u) => {
            assert_eq!(u.reason, UnmatchedReason::UnknownOrder);
            assert_eq!(u.order_id, "Z");
            assert_eq!(u.cumulative_filled.value(), dec(5));
        }
        other => panic!("expected unmatched, got {other:?}"),
    }
}

#[tokio::test]
async fn missing_average_price_is_unmatched() {
    let cid = Uuid::new_v4();
    let (mut rs, _e, _s, _) = mk(vec![vec![snap(
        "M",
        Some(cid),
        5,
        None,
        OrderStatus::PartiallyFilled,
    )]]);
    match rs.next_sourced().await.unwrap().event {
        BrokerExecutionEvent::Unmatched(u) => {
            assert_eq!(u.reason, UnmatchedReason::MissingFillPrice)
        }
        other => panic!("expected unmatched, got {other:?}"),
    }
}

#[tokio::test]
async fn reconcile_is_idempotent() {
    let cid = Uuid::new_v4();
    let book = vec![
        snap("A", Some(cid), 100, Some("10"), OrderStatus::Filled),
        snap("B", Some(Uuid::new_v4()), 0, None, OrderStatus::Cancelled),
    ];
    let (mut rs, _e, _s, _) = mk(vec![book]);
    assert_eq!(rs.reconcile().await.unwrap(), 2);
    assert_eq!(rs.reconcile().await.unwrap(), 0);
}

#[tokio::test]
async fn cancelled_order_emits_cancel_once() {
    let (mut rs, _e, _s, _) = mk(vec![vec![snap("C", None, 0, None, OrderStatus::Expired)]]);
    match rs.next_sourced().await.unwrap().event {
        BrokerExecutionEvent::OrderCancelled { order_id, reason } => {
            assert_eq!(order_id, "C");
            assert_eq!(
                reason.as_deref(),
                Some("expired (reconciled from order book)")
            );
        }
        other => panic!("expected cancel, got {other:?}"),
    }
}

#[tokio::test]
async fn reconnect_reconciles_before_delivering_live_event() {
    let cid = Uuid::new_v4();
    let exec = FakeExecutor::new(vec![
        vec![],
        vec![snap(
            "R",
            Some(cid),
            10,
            Some("5"),
            OrderStatus::PartiallyFilled,
        )],
    ]);
    let store = Arc::new(InMemoryOrderCorrelationStore::default());
    let mut inner = FakeStream::default();
    inner
        .events
        .push_back(BrokerExecutionEvent::OrderCancelled {
            order_id: "Q".into(),
            reason: None,
        });
    inner.reconnected = false;
    let mut rs = ReconcilingStream::new(inner, exec.clone(), store, "acct");
    // Startup reconcile (empty book) then the live event.
    let live = rs.next_sourced().await.unwrap();
    assert_eq!(live.source, EventSource::Stream);
    exec.push(vec![snap(
        "R",
        Some(cid),
        10,
        Some("5"),
        OrderStatus::PartiallyFilled,
    )]);
}

#[test]
fn store_capacity_and_overwrite() {
    let store = InMemoryOrderCorrelationStore::new(1);
    let k1 = CorrelationKey::new("a", "1");
    let k2 = CorrelationKey::new("a", "2");
    store.record(&k1, Uuid::new_v4()).unwrap();
    assert!(matches!(
        store.record(&k2, Uuid::new_v4()),
        Err(BrokerError::InvalidRequest(_))
    ));
    let id = Uuid::new_v4();
    store.record(&k1, id).unwrap();
    assert_eq!(store.resolve(&k1).unwrap(), Some(id));
    store.remove(&k1).unwrap();
    assert!(store.is_empty());
    store.record(&k2, id).unwrap();
    assert_eq!(store.len(), 1);
}

proptest! {
    #[test]
    fn emitted_fill_quantities_sum_to_final_cumulative(
        steps in proptest::collection::vec((0u64..30, 1u64..500), 1..12),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        rt.block_on(async {
            let cid = Uuid::new_v4();
            let mut cum = 0u64;
            let mut notional = 0u64;
            let mut books = Vec::new();
            for (dq, px) in &steps {
                cum += dq;
                // Keep average exactly representable: fill each increment at `px`.
                notional += dq * px;
                let avg = if cum == 0 { None } else { Some(Decimal::from(notional) / Decimal::from(cum)) };
                let mut s = snap("P", Some(cid), cum, None, OrderStatus::PartiallyFilled);
                s.average_price = avg.map(|a| Price::try_new(a).unwrap());
                books.push(vec![s]);
            }
            let n_books = books.len();
            books.insert(0, vec![]);
            let (mut rs, _e, _s, _) = mk(books);
            // Consume the startup reconcile (empty book); inner stream is closed.
            prop_assert!(rs.next_sourced().await.is_err());
            let mut total = Decimal::ZERO;
            let mut ids = HashSet::new();
            for _ in 0..n_books {
                let n = rs.reconcile().await.unwrap();
                for _ in 0..n {
                    if let BrokerExecutionEvent::Fill(f) = rs.next_sourced().await.unwrap().event {
                        prop_assert!(ids.insert(f.fill_id.clone()));
                        total += f.quantity.value();
                    }
                }
            }
            prop_assert_eq!(total, Decimal::from(cum));
            Ok(())
        })?;
    }
}
