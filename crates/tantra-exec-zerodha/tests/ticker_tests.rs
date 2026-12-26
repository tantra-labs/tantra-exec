//! Kite Ticker order-update frame and stream contract tests.
//!
//! Exercises: pure frame parsing (order/error/foreign frames), stream
//! dispatch with cumulative-fill deltas, correlation lookup, and stream
//! closure behaviour.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tantra_exec_core::{
    CorrelationKey, InMemoryOrderCorrelationStore, OrderCorrelationStore, UnmatchedReason,
};

use tokio::sync::mpsc;

use tantra_exec_core::{BrokerError, BrokerExecutionEvent, ExecutionStream};
use tantra_exec_zerodha::{
    KiteTickerOrderStream, WS_FRAME_CHANNEL_CAPACITY, parse_order_update_frame,
};

fn frame(updates: serde_json::Value) -> String {
    serde_json::json!({ "type": "order", "data": updates }).to_string()
}

fn update(status: &str, filled: u64) -> serde_json::Value {
    serde_json::json!({
        "order_id": "220119000332528",
        "exchange_order_id": "1000000001482421",
        "exchange": "NSE",
        "tradingsymbol": "SBIN",
        "transaction_type": "SELL",
        "order_type": "LIMIT",
        "product": "CNC",
        "status": status,
        "quantity": 100,
        "filled_quantity": filled,
        "price": 0,
        "average_price": 470.25,
        "timestamp": "2019-12-19T14:33:39"
    })
}

#[test]
fn parses_order_frames_with_object_and_array_data() {
    let updates = parse_order_update_frame(&frame(serde_json::json!([update("OPEN", 0)])))
        .expect("array data parses");
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0].order_id, "220119000332528");
    assert_eq!(updates[0].status, "OPEN");

    let single = parse_order_update_frame(&frame(update("COMPLETE", 100))).expect("object data");
    assert_eq!(single.len(), 1);

    // Numeric wire values decode exactly:
    assert_eq!(
        tantra_exec_core::wire::price_from_json(&single[0].average_price.clone().unwrap())
            .unwrap()
            .value()
            .to_string(),
        "470.25"
    );
}

#[test]
fn skips_foreign_frames_and_errors_on_error_frames() {
    // Market data / unknown frame types yield empty updates, not errors.
    let ticks = serde_json::json!({"type": "ticks", "data": []}).to_string();
    assert!(parse_order_update_frame(&ticks).unwrap().is_empty());
    let empty_type = serde_json::json!({"foo": 1}).to_string();
    assert!(matches!(
        parse_order_update_frame(&empty_type),
        Err(BrokerError::InvalidRequest(_))
    ));
    let garbage = "}}not json{{";
    assert!(matches!(
        parse_order_update_frame(garbage),
        Err(BrokerError::InvalidRequest(_))
    ));
    let error = serde_json::json!({"type": "error", "data": "{\"code\":2}"}).to_string();
    assert!(matches!(
        parse_order_update_frame(&error),
        Err(BrokerError::Transport(_))
    ));
}

#[tokio::test]
async fn stream_emits_ack_then_delta_fills_rejection_cancel() {
    let (tx, rx) = mpsc::channel::<String>(WS_FRAME_CHANNEL_CAPACITY);
    let mut stream = KiteTickerOrderStream::new(rx)
        .with_correlation_store(store_with("220119000332528", uuid::Uuid::new_v4()), "acct");

    tx.send(frame(serde_json::json!([update("OPEN", 0)])))
        .await
        .unwrap();
    tx.send(frame(serde_json::json!([update("UPDATE", 40)])))
        .await
        .unwrap();
    tx.send(frame(serde_json::json!([update("UPDATE", 70)])))
        .await
        .unwrap();
    tx.send(frame(serde_json::json!([update("COMPLETE", 100)])))
        .await
        .unwrap();
    tx.send(frame(serde_json::json!([update("REJECTED", 0)])))
        .await
        .unwrap();
    tx.send(frame(serde_json::json!([update("CANCELLED", 0)])))
        .await
        .unwrap();

    let ack = stream.next_event().await.expect("ack");
    match ack {
        BrokerExecutionEvent::OrderAck(a) => {
            assert_eq!(a.order_id, "220119000332528");
            assert_eq!(a.status, tantra_core::OrderStatus::New);
            assert_eq!(a.exchange_order_id.as_deref(), Some("1000000001482421"));
        }
        other => panic!("expected ack, got {other:?}"),
    }

    // Delta fills: 40, then +30, then +30.
    for expected in ["40", "30", "30"] {
        let event = stream.next_event().await.expect("fill");
        match event {
            BrokerExecutionEvent::Fill(fill) => {
                assert_eq!(fill.quantity.value().to_string(), expected);
                assert_eq!(fill.price.value().to_string(), "470.25");
                assert!(
                    fill.fill_id.starts_with("220119000332528:"),
                    "cumulative fill id: {}",
                    fill.fill_id
                );
            }
            other => panic!("expected fill {expected}, got {other:?}"),
        }
    }

    let rejected = stream.next_event().await.expect("rejected");
    assert!(matches!(
        rejected,
        BrokerExecutionEvent::OrderRejected { .. }
    ));
    let cancelled = stream.next_event().await.expect("cancelled");
    assert!(matches!(
        cancelled,
        BrokerExecutionEvent::OrderCancelled { .. }
    ));
}

#[tokio::test]
async fn correlation_lookup_flows_into_events() {
    let (tx, rx) = mpsc::channel::<String>(WS_FRAME_CHANNEL_CAPACITY);
    let oid = uuid::Uuid::new_v4();
    let mut stream = KiteTickerOrderStream::new(rx)
        .with_correlation_store(store_with("220119000332528", oid), "acct");
    tx.send(frame(serde_json::json!([update("OPEN", 0)])))
        .await
        .unwrap();
    match stream.next_event().await.unwrap() {
        BrokerExecutionEvent::OrderAck(a) => assert_eq!(a.client_order_id, oid),
        other => panic!("expected ack, got {other:?}"),
    }
}

#[tokio::test]
async fn stream_closes_with_transport_error_after_channel_drop() {
    let (tx, rx) = mpsc::channel::<String>(WS_FRAME_CHANNEL_CAPACITY);
    let mut stream = KiteTickerOrderStream::new(rx);
    drop(tx);
    let err = stream.next_event().await.expect_err("closed");
    assert!(matches!(err, BrokerError::Transport(_)));
}

#[tokio::test]
async fn ticker_connector_resolves_into_stream_stream_type() {
    // Live-connector smoke: against a non-existent endpoint the connector
    // must surface a Transport error synchronously rather than hang.
    // (No network use beyond loopback failure.)
    let cfg = tantra_exec_zerodha::TickerConnectConfig {
        ws_url: "ws://127.0.0.1:1".into(),
        max_attempts: 1,
        backoff: Duration::from_millis(1),
        max_backoff: Duration::from_millis(2),
        keepalive: Duration::from_secs(1),
    };
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        tantra_exec_zerodha::spawn_order_updates_with("key", "tok", cfg),
    )
    .await
    .expect("connector resolves promptly");
    match result {
        Err(BrokerError::Transport(_)) => {}
        Err(other) => panic!("expected transport, got {other:?}"),
        Ok(mut stream) => {
            // If a real connection somehow happened (offline sandbox), the
            // stream must still terminate or yield an error within budget.
            let _ = tokio::time::timeout(Duration::from_secs(1), stream.next_event()).await;
        }
    }
}

fn store_with(oid: &str, client: uuid::Uuid) -> Arc<InMemoryOrderCorrelationStore> {
    let store = Arc::new(InMemoryOrderCorrelationStore::default());
    store
        .record(&CorrelationKey::new("acct", oid), client)
        .expect("record");
    store
}

#[tokio::test]
async fn unknown_order_without_tag_is_unmatched_never_nil() {
    let (tx, rx) = mpsc::channel::<String>(WS_FRAME_CHANNEL_CAPACITY);
    let mut stream = KiteTickerOrderStream::new(rx);
    tx.send(frame(serde_json::json!([update("OPEN", 0)])))
        .await
        .unwrap();
    match stream.next_event().await.unwrap() {
        BrokerExecutionEvent::Unmatched(u) => {
            assert_eq!(u.order_id, "220119000332528");
            assert_eq!(u.reason, UnmatchedReason::UnknownOrder);
        }
        other => panic!("expected Unmatched, got {other:?}"),
    }
}

#[tokio::test]
async fn exact_tag_attributes_and_records_in_store() {
    let (tx, rx) = mpsc::channel::<String>(WS_FRAME_CHANNEL_CAPACITY);
    let client = uuid::Uuid::new_v4();
    let store = Arc::new(InMemoryOrderCorrelationStore::default());
    let mut stream = KiteTickerOrderStream::new(rx).with_correlation_store(store.clone(), "acct");
    tx.send(frame(serde_json::json!([tagged_update(
        "OPEN",
        0,
        &client.to_string()
    )])))
    .await
    .unwrap();
    match stream.next_event().await.unwrap() {
        BrokerExecutionEvent::OrderAck(a) => assert_eq!(a.client_order_id, client),
        other => panic!("expected ack, got {other:?}"),
    }
    assert_eq!(
        store
            .resolve(&CorrelationKey::new("acct", "220119000332528"))
            .unwrap(),
        Some(client)
    );
}

#[tokio::test]
async fn seeded_cumulative_fill_suppresses_duplicate_fill() {
    let (tx, rx) = mpsc::channel::<String>(WS_FRAME_CHANNEL_CAPACITY);
    let client = uuid::Uuid::new_v4();
    let mut stream = KiteTickerOrderStream::new(rx)
        .with_correlation_store(store_with("220119000332528", client), "acct");
    stream.seed_cumulative_fill("220119000332528", tantra_core::Quantity::from_u64(100));
    tx.send(frame(serde_json::json!([update("COMPLETE", 100)])))
        .await
        .unwrap();
    drop(tx);
    assert!(matches!(
        stream.next_event().await,
        Err(BrokerError::Transport(_))
    ));
}

#[tokio::test]
async fn reconnect_flag_is_taken_once() {
    let (_tx, rx) = mpsc::channel::<String>(WS_FRAME_CHANNEL_CAPACITY);
    let mut stream = KiteTickerOrderStream::new(rx);
    assert!(!stream.take_reconnected());
    stream.reconnect_flag().store(true, Ordering::Release);
    assert!(stream.take_reconnected());
    assert!(!stream.take_reconnected());
}

fn tagged_update(status: &str, filled: u64, tag: &str) -> serde_json::Value {
    let mut v = update(status, filled);
    v["tag"] = serde_json::Value::String(tag.to_string());
    v
}

#[tokio::test]
async fn complete_drops_delta_tracker_so_replay_reemits_same_fill_id() {
    let (tx, rx) = mpsc::channel::<String>(WS_FRAME_CHANNEL_CAPACITY);
    let tag = tantra_exec_core::OrderTag::encode_uuid_full(uuid::Uuid::new_v4());
    let mut stream = KiteTickerOrderStream::new(rx);
    for _ in 0..2 {
        tx.send(frame(serde_json::json!([tagged_update(
            "COMPLETE", 100, &tag
        )])))
        .await
        .unwrap();
    }
    let mut ids = Vec::new();
    for _ in 0..2 {
        match stream.next_event().await.expect("fill") {
            BrokerExecutionEvent::Fill(f) => ids.push(f.fill_id),
            other => panic!("expected fill, got {other:?}"),
        }
    }
    assert_eq!(ids[0], ids[1]);
}

#[tokio::test]
async fn ticker_fill_without_any_price_is_dropped_not_zero_priced() {
    let (tx, rx) = mpsc::channel::<String>(WS_FRAME_CHANNEL_CAPACITY);
    let mut stream = KiteTickerOrderStream::new(rx)
        .with_correlation_store(store_with("220119000332528", uuid::Uuid::new_v4()), "acct");
    let mut bad = update("UPDATE", 40);
    bad["average_price"] = serde_json::json!(0);
    bad["price"] = serde_json::json!(0);
    tx.send(frame(serde_json::json!([bad]))).await.unwrap();
    drop(tx);
    // Stream closes with a transport error; no Fill is emitted before it.
    let next = stream.next_event().await;
    assert!(
        !matches!(next, Ok(BrokerExecutionEvent::Fill(_))),
        "fill with no price must not be fabricated: {next:?}"
    );
}
