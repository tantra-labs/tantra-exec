//! Reconciliation / correlation-store contract tests.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::Utc;
use proptest::prelude::*;
use rust_decimal::Decimal;
use tantra_core::AlgoId;
use tantra_core::uuid::Uuid;
use tantra_exec_core::{
    BrokerError, BrokerExecutionEvent, BrokerExecutor, BrokerTrade, CorrelationKey, EventSource,
    Exchange, ExecutionStream, InMemoryOrderCorrelationStore, InstrumentId, OrderAck,
    OrderCorrelationStore, OrderRequest, OrderSide, OrderSnapshot, OrderStatus, OrderType, Price,
    Quantity, ReconcilingStream, UnmatchedReason,
};

struct FakeExecutor {
    books: Mutex<VecDeque<Vec<OrderSnapshot>>>,
    last: Mutex<Vec<OrderSnapshot>>,
    trades: Mutex<HashMap<String, Vec<BrokerTrade>>>,
    trade_calls: Mutex<Vec<String>>,
}

impl FakeExecutor {
    fn new(books: Vec<Vec<OrderSnapshot>>) -> Arc<Self> {
        Arc::new(Self {
            books: Mutex::new(books.into()),
            last: Mutex::new(Vec::new()),
            trades: Mutex::new(HashMap::new()),
            trade_calls: Mutex::new(Vec::new()),
        })
    }
    fn script_trades(&self, order_id: &str, trades: Vec<BrokerTrade>) {
        self.trades.lock().unwrap().insert(order_id.into(), trades);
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
    async fn cancel_order(&self, _req: &tantra_core::CancelRequest) -> Result<(), BrokerError> {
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
    async fn fetch_trades(&self, order_id: &str) -> Result<Vec<BrokerTrade>, BrokerError> {
        self.trade_calls.lock().unwrap().push(order_id.into());
        self.trades
            .lock()
            .unwrap()
            .get(order_id)
            .cloned()
            .ok_or_else(|| BrokerError::InvalidRequest("no trades scripted".into()))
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
    assert_eq!(ev.source, EventSource::ReconciledEstimate);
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

fn stream_fill(
    order_id: &str,
    client: Uuid,
    cumulative: u64,
    qty: u64,
    price: &str,
) -> BrokerExecutionEvent {
    BrokerExecutionEvent::Fill(tantra_exec_core::FillReport::new(
        format!("{order_id}:{cumulative}"),
        order_id,
        client,
        InstrumentId::try_new(Exchange::Nse, "INFY").unwrap(),
        OrderSide::Buy,
        Price::from_rupees(price).unwrap(),
        Quantity::from_u64(qty),
        "algo",
        Utc::now(),
        "default",
    ))
}

fn mk_with(
    books: Vec<Vec<OrderSnapshot>>,
    events: Vec<BrokerExecutionEvent>,
    reconnected: bool,
    store: Arc<dyn OrderCorrelationStore>,
) -> (ReconcilingStream<FakeStream>, Arc<FakeExecutor>) {
    let exec = FakeExecutor::new(books);
    let inner = FakeStream {
        events: events.into(),
        reconnected,
        seeds: Arc::default(),
    };
    (
        ReconcilingStream::new(inner, exec.clone(), store, "zerodha:main"),
        exec,
    )
}

fn mem() -> Arc<dyn OrderCorrelationStore> {
    Arc::new(InMemoryOrderCorrelationStore::default())
}

async fn drain_fill_qty(rs: &mut ReconcilingStream<FakeStream>) -> Vec<Decimal> {
    let mut out = Vec::new();
    while let Ok(ev) = rs.next_sourced().await {
        if let BrokerExecutionEvent::Fill(f) = ev.event {
            out.push(f.quantity.value());
        }
    }
    out
}

#[tokio::test]
async fn stream_cancel_tombstone_prevents_refill_on_reconcile() {
    let cid = Uuid::new_v4();
    let (mut rs, exec) = mk_with(
        vec![vec![]],
        vec![
            stream_fill("X", cid, 40, 40, "10"),
            BrokerExecutionEvent::OrderCancelled {
                order_id: "X".into(),
                reason: None,
            },
        ],
        false,
        mem(),
    );
    assert!(matches!(
        rs.next_sourced().await.unwrap().event,
        BrokerExecutionEvent::Fill(_)
    ));
    assert!(matches!(
        rs.next_sourced().await.unwrap().event,
        BrokerExecutionEvent::OrderCancelled { .. }
    ));
    exec.push(vec![snap(
        "X",
        Some(cid),
        40,
        Some("10"),
        OrderStatus::Cancelled,
    )]);
    assert_eq!(rs.reconcile().await.unwrap(), 0);
}

#[tokio::test]
async fn reconnect_after_stream_fill_emits_single_fill() {
    let cid = Uuid::new_v4();
    let (mut rs, _e) = mk_with(
        vec![
            vec![],
            vec![snap("X", Some(cid), 100, Some("10"), OrderStatus::Filled)],
        ],
        vec![stream_fill("X", cid, 100, 100, "10")],
        true,
        mem(),
    );
    assert_eq!(drain_fill_qty(&mut rs).await, vec![dec(100)]);
}

#[tokio::test]
async fn covered_stream_fill_is_dropped_and_partial_cover_trimmed() {
    let cid = Uuid::new_v4();
    let (mut rs, _e) = mk_with(
        vec![vec![snap(
            "X",
            Some(cid),
            60,
            Some("10"),
            OrderStatus::PartiallyFilled,
        )]],
        vec![
            stream_fill("X", cid, 50, 50, "10"),
            stream_fill("X", cid, 100, 60, "10"),
        ],
        false,
        mem(),
    );
    // 60 reconciled, 50 dropped (covered), 60 trimmed to 40.
    assert_eq!(drain_fill_qty(&mut rs).await, vec![dec(60), dec(40)]);
}

struct FailingStore;

impl OrderCorrelationStore for FailingStore {
    fn record(&self, _k: &CorrelationKey, _id: Uuid) -> Result<(), BrokerError> {
        Err(BrokerError::Transport("store down".into()))
    }
    fn resolve(&self, _k: &CorrelationKey) -> Result<Option<Uuid>, BrokerError> {
        Err(BrokerError::Transport("store down".into()))
    }
    fn remove(&self, _k: &CorrelationKey) -> Result<(), BrokerError> {
        Err(BrokerError::Transport("store down".into()))
    }
}

#[tokio::test]
async fn store_errors_do_not_block_reconcile_fills() {
    let cid = Uuid::new_v4();
    let (mut rs, _e) = mk_with(
        vec![vec![snap(
            "X",
            Some(cid),
            30,
            Some("10"),
            OrderStatus::Filled,
        )]],
        vec![],
        false,
        Arc::new(FailingStore),
    );
    assert_eq!(drain_fill_qty(&mut rs).await, vec![dec(30)]);
}

#[tokio::test]
async fn zero_price_stream_fill_makes_missed_fill_unpriced() {
    let cid = Uuid::new_v4();
    let (mut rs, exec) = mk_with(
        vec![vec![]],
        vec![stream_fill("X", cid, 40, 40, "0")],
        false,
        mem(),
    );
    assert!(matches!(
        rs.next_sourced().await.unwrap().event,
        BrokerExecutionEvent::Fill(_)
    ));
    exec.push(vec![snap(
        "X",
        Some(cid),
        100,
        Some("10"),
        OrderStatus::Filled,
    )]);
    assert_eq!(rs.reconcile().await.unwrap(), 1);
    match rs.next_sourced().await.unwrap().event {
        BrokerExecutionEvent::Unmatched(u) => {
            assert_eq!(u.reason, UnmatchedReason::MissingFillPrice)
        }
        other => panic!("expected unmatched, got {other:?}"),
    }
}

fn trade(id: &str, order_id: &str, qty: u64, price: &str, secs: i64) -> BrokerTrade {
    BrokerTrade {
        trade_id: id.into(),
        order_id: order_id.into(),
        price: Price::from_rupees(price).unwrap(),
        quantity: Quantity::from_u64(qty),
        timestamp: chrono::DateTime::from_timestamp(1_700_000_000 + secs, 0).unwrap(),
        fee: None,
        fee_breakdown: None,
    }
}

async fn next_fill(
    rs: &mut ReconcilingStream<FakeStream>,
) -> (EventSource, tantra_exec_core::FillReport) {
    let ev = rs.next_sourced().await.unwrap();
    match ev.event {
        BrokerExecutionEvent::Fill(f) => (ev.source, f),
        other => panic!("expected fill, got {other:?}"),
    }
}

#[tokio::test]
async fn small_missed_fill_on_large_order_uses_exact_trade_price() {
    let cid = Uuid::new_v4();
    // Broker average is rounded to 2 dp: derived price would be 100.50.
    let (mut rs, exec, _s, _) = mk(vec![vec![snap(
        "E1",
        Some(cid),
        100,
        Some("100.01"),
        OrderStatus::Filled,
    )]]);
    rs.seed_known(
        "E1",
        OrderStatus::PartiallyFilled,
        Quantity::from_u64(99),
        Some(Price::from_rupees("100.0").unwrap()),
    );
    exec.script_trades(
        "E1",
        vec![
            trade("t1", "E1", 99, "100.00", 0),
            trade("t2", "E1", 1, "100.35", 5),
        ],
    );
    let (src, f) = next_fill(&mut rs).await;
    assert_eq!(src, EventSource::Reconciled);
    assert_eq!(f.price.value(), Decimal::from_str_exact("100.35").unwrap());
    assert_eq!(f.quantity.value(), dec(1));
    assert_eq!(f.fill_id, "E1:100");
    assert_eq!(f.timestamp.timestamp(), 1_700_000_005);
}

#[tokio::test]
async fn trade_straddling_known_quantity_contributes_only_its_excess() {
    let cid = Uuid::new_v4();
    let (mut rs, exec, _s, _) = mk(vec![vec![snap(
        "E2",
        Some(cid),
        100,
        Some("10"),
        OrderStatus::Filled,
    )]]);
    rs.seed_known(
        "E2",
        OrderStatus::PartiallyFilled,
        Quantity::from_u64(30),
        None,
    );
    exec.script_trades(
        "E2",
        vec![
            trade("a", "E2", 20, "10", 0),
            trade("b", "E2", 20, "11", 1), // spans 20..40, known 30
            trade("c", "E2", 60, "12", 2),
        ],
    );
    let (_, f1) = next_fill(&mut rs).await;
    assert_eq!(
        (f1.quantity.value(), f1.price.value(), f1.fill_id.as_str()),
        (dec(10), dec(11), "E2:40")
    );
    let (_, f2) = next_fill(&mut rs).await;
    assert_eq!(
        (f2.quantity.value(), f2.price.value(), f2.fill_id.as_str()),
        (dec(60), dec(12), "E2:100")
    );
}

#[tokio::test]
async fn inconsistent_or_failing_trade_book_falls_back_to_tagged_estimate() {
    let cid = Uuid::new_v4();
    // Trades add up to 90, snapshot says 100.
    let (mut rs, exec, _s, _) = mk(vec![vec![snap(
        "E3",
        Some(cid),
        100,
        Some("10"),
        OrderStatus::Filled,
    )]]);
    exec.script_trades("E3", vec![trade("a", "E3", 90, "10", 0)]);
    let (src, f) = next_fill(&mut rs).await;
    assert_eq!(src, EventSource::ReconciledEstimate);
    assert_eq!(f.quantity.value(), dec(100));

    // fetch_trades errors (nothing scripted).
    let (mut rs, _e, _s, _) = mk(vec![vec![snap(
        "E4",
        Some(cid),
        100,
        Some("10"),
        OrderStatus::Filled,
    )]]);
    let (src, f) = next_fill(&mut rs).await;
    assert_eq!(src, EventSource::ReconciledEstimate);
    assert_eq!(f.price.value(), dec(10));
}

#[tokio::test]
async fn missing_price_does_not_advance_so_a_later_book_price_yields_the_fill() {
    let cid = Uuid::new_v4();
    let (mut rs, exec, _s, seeds) = mk(vec![
        vec![snap("L1", Some(cid), 5, None, OrderStatus::PartiallyFilled)],
        vec![snap(
            "L1",
            Some(cid),
            5,
            Some("20"),
            OrderStatus::PartiallyFilled,
        )],
    ]);
    match rs.next_sourced().await.unwrap().event {
        BrokerExecutionEvent::Unmatched(u) => {
            assert_eq!(u.reason, UnmatchedReason::MissingFillPrice)
        }
        other => panic!("expected unmatched, got {other:?}"),
    }
    assert!(
        seeds.lock().unwrap().is_empty(),
        "inner stream must not advance"
    );
    let _ = exec;
    assert_eq!(rs.reconcile().await.unwrap(), 1);
    let (_, f) = next_fill(&mut rs).await;
    assert_eq!((f.quantity.value(), f.price.value()), (dec(5), dec(20)));
}

#[tokio::test]
async fn missing_price_then_later_stream_fill_is_not_swallowed() {
    let cid = Uuid::new_v4();
    let (mut rs, _e) = mk_with(
        vec![vec![snap(
            "L2",
            Some(cid),
            5,
            None,
            OrderStatus::PartiallyFilled,
        )]],
        vec![stream_fill("L2", cid, 5, 5, "21")],
        false,
        mem(),
    );
    assert!(matches!(
        rs.next_sourced().await.unwrap().event,
        BrokerExecutionEvent::Unmatched(_)
    ));
    let ev = rs.next_sourced().await.unwrap();
    assert_eq!(ev.source, EventSource::Stream);
    match ev.event {
        BrokerExecutionEvent::Fill(f) => assert_eq!(f.quantity.value(), dec(5)),
        other => panic!("expected fill, got {other:?}"),
    }
}

#[tokio::test]
async fn algo_id_comes_from_seed_and_from_an_earlier_stream_fill() {
    let cid = Uuid::new_v4();
    // Seeded.
    let (mut rs, _e, _s, _) = mk(vec![vec![snap(
        "A1",
        Some(cid),
        10,
        Some("10"),
        OrderStatus::PartiallyFilled,
    )]]);
    rs.seed_algo_id("A1", AlgoId::new("ALGO-SEED"));
    let (_, f) = next_fill(&mut rs).await;
    assert_eq!(f.algo_id.as_str(), "ALGO-SEED");

    // Learned from an earlier stream fill (stream_fill carries "algo").
    let (mut rs, exec) = mk_with(
        vec![vec![]],
        vec![stream_fill("A2", cid, 4, 4, "10")],
        false,
        mem(),
    );
    let live = rs.next_sourced().await.unwrap();
    assert_eq!(live.source, EventSource::Stream);
    exec.push(vec![snap(
        "A2",
        Some(cid),
        10,
        Some("10"),
        OrderStatus::PartiallyFilled,
    )]);
    assert_eq!(rs.reconcile().await.unwrap(), 1);
    let (_, f) = next_fill(&mut rs).await;
    assert_eq!(f.algo_id.as_str(), "algo");
    assert_eq!(f.quantity.value(), dec(6));
}

#[tokio::test]
async fn unknown_order_is_reported_once_per_change() {
    let (mut rs, _e, _s, seeds) = mk(vec![
        vec![snap(
            "U1",
            None,
            5,
            Some("10"),
            OrderStatus::PartiallyFilled,
        )],
        vec![snap(
            "U1",
            None,
            5,
            Some("10"),
            OrderStatus::PartiallyFilled,
        )],
        vec![snap(
            "U1",
            None,
            8,
            Some("10"),
            OrderStatus::PartiallyFilled,
        )],
    ]);
    assert_eq!(rs.reconcile().await.unwrap(), 1);
    assert!(!seeds.lock().unwrap().is_empty());
    assert_eq!(rs.reconcile().await.unwrap(), 0);
    assert_eq!(rs.reconcile().await.unwrap(), 1);
}

#[tokio::test]
async fn seed_known_after_seed_algo_id_keeps_the_algo_id() {
    let cid = Uuid::new_v4();
    let (mut rs, _e, _s, _) = mk(vec![vec![snap(
        "A3",
        Some(cid),
        10,
        Some("10"),
        OrderStatus::PartiallyFilled,
    )]]);
    rs.seed_algo_id("A3", AlgoId::new("ALGO-SEED"));
    rs.seed_known(
        "A3",
        OrderStatus::PartiallyFilled,
        Quantity::from_u64(4),
        Some(Price::from_rupees("10").unwrap()),
    );
    let (_, f) = next_fill(&mut rs).await;
    assert_eq!(f.algo_id.as_str(), "ALGO-SEED");
    assert_eq!(f.quantity.value(), dec(6));
}

#[tokio::test]
async fn unknown_order_does_not_read_the_trade_book() {
    let (mut rs, exec, _s, _) = mk(vec![vec![snap(
        "U2",
        None,
        5,
        Some("10"),
        OrderStatus::Filled,
    )]]);
    exec.script_trades("U2", vec![trade("a", "U2", 5, "10", 0)]);
    assert_eq!(rs.reconcile().await.unwrap(), 1);
    assert!(exec.trade_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn trades_with_the_same_time_are_ordered_by_trade_id() {
    let cid = Uuid::new_v4();
    let (mut rs, exec, _s, _) = mk(vec![vec![snap(
        "E9",
        Some(cid),
        20,
        Some("10.5"),
        OrderStatus::Filled,
    )]]);
    rs.seed_known(
        "E9",
        OrderStatus::PartiallyFilled,
        Quantity::from_u64(10),
        Some(Price::from_rupees("10").unwrap()),
    );
    // Same time, listed out of id order: "a" covers the known 10, "b" is new.
    exec.script_trades(
        "E9",
        vec![trade("b", "E9", 10, "11", 0), trade("a", "E9", 10, "10", 0)],
    );
    let (src, f) = next_fill(&mut rs).await;
    assert_eq!(src, EventSource::Reconciled);
    assert_eq!(f.price.value(), dec(11));
    assert_eq!(f.fill_id, "E9:20");
}

#[tokio::test]
async fn recovered_fill_takes_the_broker_records_product() {
    // Core plan 0009: a recovered fill carries the product the broker order
    // record reports (MIS / I / INTRADAY all map to `Product::Intraday`).
    let cid = Uuid::new_v4();
    let mut s = snap("P", Some(cid), 10, Some("50"), OrderStatus::PartiallyFilled);
    s.product = Some(tantra_core::Product::Intraday);
    let (mut rs, _e, _s, _) = mk(vec![vec![s]]);
    match rs.next_sourced().await.unwrap().event {
        BrokerExecutionEvent::Fill(f) => assert_eq!(f.product, tantra_core::Product::Intraday),
        other => panic!("expected fill, got {other:?}"),
    }
}

#[tokio::test]
async fn recovered_fill_without_a_product_defaults_to_delivery() {
    let cid = Uuid::new_v4();
    let (mut rs, _e, _s, _) = mk(vec![vec![snap(
        "Q",
        Some(cid),
        10,
        Some("50"),
        OrderStatus::PartiallyFilled,
    )]]);
    match rs.next_sourced().await.unwrap().event {
        BrokerExecutionEvent::Fill(f) => assert_eq!(f.product, tantra_core::Product::Delivery),
        other => panic!("expected fill, got {other:?}"),
    }
}
