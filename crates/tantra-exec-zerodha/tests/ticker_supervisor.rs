//! Tests for the supervised Zerodha Kite Ticker order-update stream
//! (Plan 0028 Phase B6/B8).

use std::sync::{
    Arc,
    atomic::{AtomicU32, Ordering},
};
use std::time::Duration;

use futures::SinkExt;
use tantra_exec_auth::{StaticTokenProvider, TokenProvider};
use tantra_exec_core::ExecutionStream;
use tantra_exec_zerodha::{
    TickerConnectConfig, TickerSupervisorState, spawn_supervised_order_updates,
};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;

#[tokio::test]
async fn supervised_ticker_reconnects_beyond_8_attempts_and_stops_on_lease_loss() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let addr = listener.local_addr().expect("local addr");
    let attempts = Arc::new(AtomicU32::new(0));
    let attempts_server = Arc::clone(&attempts);

    let server = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let n = attempts_server.fetch_add(1, Ordering::SeqCst) + 1;
            if n <= 10 {
                // Reject first 10 connection attempts (> legacy max_attempts: 8 cap).
                drop(stream);
                continue;
            }
            let mut ws = tokio_tungstenite::accept_async(stream)
                .await
                .expect("accept ws");
            let order_json = r#"{"type":"order","data":{"order_id":"ORD-SUP-1","status":"COMPLETE","tradingsymbol":"RELIANCE","exchange":"NSE","transaction_type":"BUY","quantity":1,"filled_quantity":1,"average_price":2500.0,"product":"CNC"}}"#;
            let _ = ws.send(Message::Text(order_json.into())).await;
            // Keep socket open until client disconnects on shutdown.
            tokio::time::sleep(Duration::from_secs(5)).await;
            break;
        }
    });

    let token_provider: Arc<dyn TokenProvider> = Arc::new(StaticTokenProvider::new("tok-sup"));
    let config = TickerConnectConfig {
        ws_url: format!("ws://{addr}"),
        max_attempts: 8, // Supervisor must ignore the 8-attempt cap and retry forever.
        backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(20),
        keepalive: Duration::from_secs(5),
    };
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let (mut stream, mut state_rx) =
        spawn_supervised_order_updates("api-key-1", token_provider, config, shutdown_rx);

    let mut saw_attempt_gt_8 = false;
    loop {
        let state = state_rx.borrow().clone();
        if let TickerSupervisorState::Reconnecting { attempt } = state
            && attempt > 8
        {
            saw_attempt_gt_8 = true;
        }
        if state == TickerSupervisorState::Connected {
            break;
        }
        tokio::time::timeout(Duration::from_secs(5), state_rx.changed())
            .await
            .expect("timed out waiting for supervisor to connect")
            .expect("state channel closed");
    }

    assert!(
        saw_attempt_gt_8,
        "supervisor must retry beyond 8 attempts (saw {} server attempts)",
        attempts.load(Ordering::SeqCst)
    );
    assert!(attempts.load(Ordering::SeqCst) >= 11);

    let event = tokio::time::timeout(Duration::from_secs(2), stream.next_event())
        .await
        .expect("timed out waiting for order event")
        .expect("order event");
    assert!(format!("{event:?}").contains("ORD-SUP-1"));

    // Simulate lease loss -> shutdown signal.
    shutdown_tx.send(true).expect("send shutdown");
    loop {
        if *state_rx.borrow() == TickerSupervisorState::Stopped {
            break;
        }
        tokio::time::timeout(Duration::from_secs(2), state_rx.changed())
            .await
            .expect("timed out waiting for Stopped")
            .expect("state channel closed");
    }

    server.abort();
}
