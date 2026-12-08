//! Gap 0008 & 0011 contract tests for `tantra-exec-zerodha`:
//! - Single-flight `TokenProvider` 401/TokenException refresh + one retry
//! - Refresh failure propagation as `BrokerError::Auth`
//! - WS handshake 401 invalidation + mid-stream disconnect rotated token + URL secret redaction
//! - `TimeInForce::Gtc` fail-closed without TTL and `validity=TTL` + `validity_ttl` when configured
//! - `algo_id` rejection (empty, whitespace, oversized, bad charset)
//! - `place_validated_order` + custom `InstrumentSpec` validation
//! - Bounded WS frame channel capacity & `RateLimitedBroker` preset

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Form, Json, Router};
use chrono::Utc;
use futures::SinkExt;
use rust_decimal::Decimal;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Mutex;
use tokio_tungstenite::tungstenite::Message;

use tantra_core::{
    Exchange, InstrumentId, OrderRequest, OrderSide, OrderType, Price, Quantity, TimeInForce,
};
use tantra_exec_auth::{AuthError, SessionTokens, TokenProvider};
use tantra_exec_core::{
    BrokerError, BrokerExecutionEvent, BrokerExecutor, ExecutionStream, InstrumentSpec, Product,
    ValidatedOrder,
};
use tantra_exec_zerodha::{
    TickerConnectConfig, WS_FRAME_CHANNEL_CAPACITY, ZerodhaExecutor, redact_ws_query_secrets,
    spawn_order_updates_with_provider,
};

struct RotatingTestProvider {
    tokens: Mutex<Vec<String>>,
    current_calls: AtomicUsize,
    refresh_calls: AtomicUsize,
    invalidate_calls: AtomicUsize,
    fail_refresh: bool,
}

impl RotatingTestProvider {
    fn new(sequence: Vec<&str>) -> Self {
        Self {
            tokens: Mutex::new(sequence.into_iter().map(str::to_string).collect()),
            current_calls: AtomicUsize::new(0),
            refresh_calls: AtomicUsize::new(0),
            invalidate_calls: AtomicUsize::new(0),
            fail_refresh: false,
        }
    }

    fn failing(initial: &str) -> Self {
        Self {
            tokens: Mutex::new(vec![initial.to_string()]),
            current_calls: AtomicUsize::new(0),
            refresh_calls: AtomicUsize::new(0),
            invalidate_calls: AtomicUsize::new(0),
            fail_refresh: true,
        }
    }
}

#[async_trait]
impl TokenProvider for RotatingTestProvider {
    async fn current(&self) -> Result<SessionTokens, AuthError> {
        let idx = self.current_calls.fetch_add(1, Ordering::AcqRel);
        let guard = self.tokens.lock().await;
        let tok = guard
            .get(idx)
            .or_else(|| guard.last())
            .cloned()
            .unwrap_or_else(|| "fallback-tok".to_string());
        Ok(SessionTokens {
            access_token: tok.into(),
            refresh_token: None,
            feed_token: None,
            issued_at: Utc::now(),
            expires_at: Utc::now() + chrono::Duration::hours(4),
        })
    }

    async fn invalidate(&self) {
        self.invalidate_calls.fetch_add(1, Ordering::AcqRel);
    }

    async fn force_refresh(&self) -> Result<SessionTokens, AuthError> {
        self.refresh_after_auth_failure("").await
    }

    async fn refresh_after_auth_failure(
        &self,
        failed_token: &str,
    ) -> Result<SessionTokens, AuthError> {
        self.refresh_calls.fetch_add(1, Ordering::AcqRel);
        if self.fail_refresh {
            return Err(AuthError::Network("refresh denied".into()));
        }
        let guard = self.tokens.lock().await;
        let next = guard
            .iter()
            .find(|t| t.as_str() != failed_token)
            .or_else(|| guard.last())
            .cloned()
            .unwrap_or_else(|| "refreshed-tok".to_string());
        Ok(SessionTokens {
            access_token: next.into(),
            refresh_token: None,
            feed_token: None,
            issued_at: Utc::now(),
            expires_at: Utc::now() + chrono::Duration::hours(4),
        })
    }
}

async fn spawn_mock(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}")
}

fn sample_order() -> OrderRequest {
    OrderRequest::with_id(
        uuid::Uuid::from_u128(0x1001),
        InstrumentId::try_new(Exchange::Nse, "INFY").unwrap(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("1500.00").unwrap()),
        Quantity::from_u64(10),
        "algo-gap",
    )
}

#[tokio::test]
async fn rest_401_triggers_single_refresh_and_retries_once() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route(
            "/user/profile",
            get(
                |State(count): State<Arc<AtomicUsize>>, headers: HeaderMap| async move {
                    let n = count.fetch_add(1, Ordering::AcqRel);
                    let auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    if n == 0 {
                        assert_eq!(auth, "token key-1:stale-tok");
                        (
                            StatusCode::UNAUTHORIZED,
                            Json(json!({
                                "status": "error",
                                "message": "Invalid `api_key` or `access_token`.",
                                "error_type": "TokenException"
                            })),
                        )
                            .into_response()
                    } else {
                        assert_eq!(auth, "token key-1:fresh-tok");
                        Json(json!({"status": "success", "data": {"user_id": "ZR999"}}))
                            .into_response()
                    }
                },
            ),
        )
        .with_state(attempts.clone());

    let base = spawn_mock(app).await;
    let provider = Arc::new(RotatingTestProvider::new(vec!["stale-tok", "fresh-tok"]));
    let exec = ZerodhaExecutor::with_base_url_and_token_provider("key-1", base, provider.clone());

    let health = exec.health_check().await.expect("retry succeeds");
    assert_eq!(health.authenticated_user.as_deref(), Some("ZR999"));
    assert_eq!(attempts.load(Ordering::Acquire), 2);
    assert_eq!(provider.refresh_calls.load(Ordering::Acquire), 1);
}

#[tokio::test]
async fn rest_refresh_failure_surfaces_auth_error() {
    let app = Router::new().route(
        "/orders/regular",
        post(|| async {
            (
                StatusCode::UNAUTHORIZED,
                Json(json!({
                    "status": "error",
                    "message": "Token expired",
                    "error_type": "TokenException"
                })),
            )
        }),
    );
    let base = spawn_mock(app).await;
    let provider = Arc::new(RotatingTestProvider::failing("dead-tok"));
    let exec = ZerodhaExecutor::with_base_url_and_token_provider("key-1", base, provider.clone());

    let err = exec.place_order(sample_order()).await.unwrap_err();
    assert!(matches!(err, BrokerError::Auth(_)), "got {err:?}");
    assert!(err.to_string().contains("refresh denied"));
    assert_eq!(provider.refresh_calls.load(Ordering::Acquire), 1);
}

#[test]
fn debug_output_redacts_secrets_and_url_redactor_scrubs_tokens() {
    let exec = ZerodhaExecutor::new("key-pub", "super-secret-kite-token");
    let dbg = format!("{exec:?}");
    assert!(!dbg.contains("super-secret-kite-token"));
    assert!(dbg.contains("[REDACTED]"));

    let raw = "WS connect error wss://ws.kite.trade?api_key=mykey&access_token=secret_123&uid=abc";
    let clean = redact_ws_query_secrets(raw);
    assert!(!clean.contains("mykey"));
    assert!(!clean.contains("secret_123"));
    assert!(clean.contains("api_key=[REDACTED]"));
    assert!(clean.contains("access_token=[REDACTED]"));
    assert!(clean.contains("uid=abc"));
}

#[tokio::test]
#[allow(clippy::result_large_err)]
async fn ws_handshake_401_invalidates_and_midstream_reconnect_picks_rotated_token() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen_queries = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen_clone = seen_queries.clone();

    tokio::spawn(async move {
        // Attempt 1: reject handshake with 401 Unauthorized.
        if let Ok((mut tcp, _)) = listener.accept().await {
            let mut buf = [0u8; 1024];
            let n = tcp.read(&mut buf).await.unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]).to_string();
            seen_clone.lock().await.push(req);
            let _ = tcp
                .write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n")
                .await;
            drop(tcp);
        }

        // Attempt 2: accept WS handshake, send one order frame, then drop stream.
        if let Ok((tcp, _)) = listener.accept().await {
            let mut target = String::new();
            let ws = tokio_tungstenite::accept_hdr_async(
                tcp,
                |req: &tokio_tungstenite::tungstenite::handshake::server::Request, resp| {
                    target = req.uri().to_string();
                    Ok(resp)
                },
            )
            .await
            .expect("ws accept 2");
            seen_clone.lock().await.push(target);
            let (mut write, _read) = futures::StreamExt::split(ws);
            let frame = json!({
                "type": "order",
                "data": [{
                    "order_id": "ORD-RECONN-1",
                    "exchange": "NSE",
                    "tradingsymbol": "INFY",
                    "transaction_type": "BUY",
                    "order_type": "LIMIT",
                    "product": "CNC",
                    "status": "OPEN",
                    "quantity": 10,
                    "filled_quantity": 0,
                    "price": 1500.0
                }]
            })
            .to_string();
            let _ = write.send(Message::Text(frame.into())).await;
            let _ = write.close().await;
        }

        // Attempt 3 (reconnect after disconnect): accept WS and send second frame with rotated token.
        if let Ok((tcp, _)) = listener.accept().await {
            let mut target = String::new();
            let ws = tokio_tungstenite::accept_hdr_async(
                tcp,
                |req: &tokio_tungstenite::tungstenite::handshake::server::Request, resp| {
                    target = req.uri().to_string();
                    Ok(resp)
                },
            )
            .await
            .expect("ws accept 3");
            seen_clone.lock().await.push(target);
            let (mut write, _read) = futures::StreamExt::split(ws);
            let frame = json!({
                "type": "order",
                "data": [{
                    "order_id": "ORD-RECONN-2",
                    "exchange": "NSE",
                    "tradingsymbol": "INFY",
                    "transaction_type": "BUY",
                    "order_type": "LIMIT",
                    "product": "CNC",
                    "status": "OPEN",
                    "quantity": 10,
                    "filled_quantity": 0,
                    "price": 1500.0
                }]
            })
            .to_string();
            let _ = write.send(Message::Text(frame.into())).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });

    let provider = Arc::new(RotatingTestProvider::new(vec![
        "tok-bad-1",
        "tok-good-2",
        "tok-rotated-3",
    ]));
    let cfg = TickerConnectConfig {
        ws_url: format!("ws://{addr}/ws"),
        max_attempts: 4,
        backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(10),
        keepalive: Duration::from_secs(30),
    };

    let mut stream = spawn_order_updates_with_provider("key-ws", provider.clone(), cfg)
        .await
        .expect("stream connects after 401 invalidation");

    let ev1 = tokio::time::timeout(Duration::from_secs(3), stream.next_event())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        ev1,
        BrokerExecutionEvent::Unmatched(ref u) if u.order_id == "ORD-RECONN-1"
    ));

    let ev2 = tokio::time::timeout(Duration::from_secs(3), stream.next_event())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        ev2,
        BrokerExecutionEvent::Unmatched(ref u) if u.order_id == "ORD-RECONN-2"
    ));
    assert!(stream.take_reconnected());
    assert_eq!(provider.invalidate_calls.load(Ordering::Acquire), 1);

    let queries = seen_queries.lock().await;
    assert!(queries[0].contains("access_token=tok-bad-1"));
    assert!(queries[1].contains("access_token=tok-good-2"));
    assert!(queries[2].contains("access_token=tok-rotated-3"));
}

type PostedForms = Arc<Mutex<Vec<HashMap<String, String>>>>;

#[tokio::test]
async fn gtc_fails_closed_without_ttl_and_sends_ttl_when_configured() {
    let posted: PostedForms = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route(
            "/orders/regular",
            post(
                |State(log): State<PostedForms>,
                 Form(form): Form<HashMap<String, String>>| async move {
                    log.lock().await.push(form);
                    Json(json!({"status": "success", "data": {"order_id": "GTC-1"}}))
                },
            ),
        )
        .with_state(posted.clone());
    let base = spawn_mock(app).await;

    let mut req = sample_order();
    req.tif = TimeInForce::Gtc;

    let exec_no_ttl = ZerodhaExecutor::with_base_url("k", "t", &base);
    let err = exec_no_ttl.place_order(req.clone()).await.unwrap_err();
    assert!(matches!(err, BrokerError::InvalidRequest(_)));
    assert!(err.to_string().contains("validity_ttl_minutes"));

    let zero_err = ZerodhaExecutor::with_base_url("k", "t", &base)
        .with_validity_ttl_minutes(0)
        .unwrap_err();
    assert!(matches!(zero_err, BrokerError::InvalidRequest(_)));

    let exec_ttl = ZerodhaExecutor::with_base_url("k", "t", &base)
        .with_validity_ttl_minutes(120)
        .unwrap();
    exec_ttl.place_order(req).await.expect("GTC with TTL ok");

    let forms = posted.lock().await;
    assert_eq!(forms.len(), 1);
    assert_eq!(forms[0]["validity"], "TTL");
    assert_eq!(forms[0]["validity_ttl"], "120");
}

#[test]
fn negative_algo_id_and_custom_instrument_spec_validation() {
    for bad in ["", "   ", "algo with space", &"a".repeat(33)] {
        let req = OrderRequest::with_id(
            uuid::Uuid::from_u128(10),
            InstrumentId::try_new(Exchange::Nse, "INFY").unwrap(),
            OrderSide::Buy,
            OrderType::Market,
            Quantity::from_u64(1),
            bad,
        );
        let err = ZerodhaExecutor::build_order_payload(&req, Product::Delivery).unwrap_err();
        assert!(
            matches!(err, BrokerError::InvalidRequest(_)),
            "expected InvalidRequest for algo_id {bad:?}, got {err:?}"
        );
    }

    let spec = InstrumentSpec::new(Decimal::new(10, 2), 25).unwrap();
    let mut bad_lot = sample_order();
    bad_lot.quantity = Quantity::from_u64(10);
    let err =
        ZerodhaExecutor::build_order_payload_with_spec(&bad_lot, Product::Delivery, &spec, None)
            .unwrap_err();
    assert!(matches!(err, BrokerError::InvalidRequest(_)));
    assert!(err.to_string().contains("lot size"));
}

#[tokio::test]
async fn place_validated_order_uses_custom_spec_and_rate_limited_preset_works() {
    let app = Router::new().route(
        "/orders/regular",
        post(|| async { Json(json!({"status": "success", "data": {"order_id": "VAL-1"}})) }),
    );
    let base = spawn_mock(app).await;
    let spec = InstrumentSpec::new(Decimal::new(5, 2), 5).unwrap();
    let exec = ZerodhaExecutor::with_base_url("k", "t", &base)
        .with_instrument_spec(InstrumentId::try_new(Exchange::Nse, "INFY").unwrap(), spec)
        .rate_limited()
        .expect("zerodha preset resolves");

    let validated = ValidatedOrder::validate(sample_order(), &spec).unwrap();
    let ack = exec.place_validated_order(validated).await.unwrap();
    assert_eq!(ack.order_id, "VAL-1");
}

#[test]
fn bounded_ws_channel_capacity_is_nonzero_and_bounded() {
    assert_eq!(WS_FRAME_CHANNEL_CAPACITY, 1024);
    let (tx, _rx) = tokio::sync::mpsc::channel::<String>(WS_FRAME_CHANNEL_CAPACITY);
    assert_eq!(tx.max_capacity(), WS_FRAME_CHANNEL_CAPACITY);
}
