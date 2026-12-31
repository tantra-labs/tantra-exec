//! Gap 0008 & 0011 contract tests for `tantra-exec-angelone`:
//! - Single-flight `TokenProvider` 401/403 refresh + one retry
//! - Refresh failure propagation as `BrokerError::Auth`
//! - WS handshake 401 invalidation + mid-stream disconnect picking rotated `feed_token`
//! - `TimeInForce::Gtc` fail-closed rejection
//! - `algo_id` rejection & custom `InstrumentSpec` validation
//! - `place_validated_order` + `RateLimitedBroker` preset + redacted `Debug`

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use axum::Json;
use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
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
use tantra_exec_angelone::ws::{
    FeedConnectConfig, WS_FRAME_CHANNEL_CAPACITY, spawn_order_updates_with_provider,
};
use tantra_exec_angelone::{AngelOneExecutor, build_order_payload, build_order_payload_with_spec};
use tantra_exec_auth::{AuthError, SessionTokens, TokenProvider};
use tantra_exec_core::{
    BrokerError, BrokerExecutionEvent, BrokerExecutor, ExecutionStream, InstrumentSpec,
    ValidatedOrder,
};

struct RotatingTestProvider {
    rest_tokens: Mutex<Vec<String>>,
    feed_tokens: Mutex<Vec<String>>,
    current_calls: AtomicUsize,
    refresh_calls: AtomicUsize,
    invalidate_calls: AtomicUsize,
    fail_refresh: bool,
}

impl RotatingTestProvider {
    fn new(rest_seq: Vec<&str>, feed_seq: Vec<&str>) -> Self {
        Self {
            rest_tokens: Mutex::new(rest_seq.into_iter().map(str::to_string).collect()),
            feed_tokens: Mutex::new(feed_seq.into_iter().map(str::to_string).collect()),
            current_calls: AtomicUsize::new(0),
            refresh_calls: AtomicUsize::new(0),
            invalidate_calls: AtomicUsize::new(0),
            fail_refresh: false,
        }
    }

    fn failing(initial: &str) -> Self {
        Self {
            rest_tokens: Mutex::new(vec![initial.to_string()]),
            feed_tokens: Mutex::new(vec![initial.to_string()]),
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
        let rest_guard = self.rest_tokens.lock().await;
        let feed_guard = self.feed_tokens.lock().await;
        let rest = rest_guard
            .get(idx)
            .or_else(|| rest_guard.last())
            .cloned()
            .unwrap_or_else(|| "rest-fallback".to_string());
        let feed = feed_guard
            .get(idx)
            .or_else(|| feed_guard.last())
            .cloned()
            .unwrap_or_else(|| "feed-fallback".to_string());
        Ok(SessionTokens {
            access_token: rest.into(),
            refresh_token: None,
            feed_token: Some(feed.into()),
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
            return Err(AuthError::Network("smartapi refresh denied".into()));
        }
        let guard = self.rest_tokens.lock().await;
        let next = guard
            .iter()
            .find(|t| t.as_str() != failed_token)
            .or_else(|| guard.last())
            .cloned()
            .unwrap_or_else(|| "rest-refreshed".to_string());
        Ok(SessionTokens {
            access_token: next.into(),
            refresh_token: None,
            feed_token: Some("feed-refreshed".into()),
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
        uuid::Uuid::from_u128(0x3001),
        InstrumentId::try_new(Exchange::Nse, "INFY")
            .unwrap()
            .with_token("1594"),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("1450.50").unwrap()),
        Quantity::from_u64(10),
        "ALGO-AO",
    )
}

fn identity() -> tantra_exec_angelone::AngelOneNetworkIdentity {
    tantra_exec_angelone::AngelOneNetworkIdentity::parse(
        "192.0.2.10",
        "192.0.2.10",
        "02:00:00:00:00:01",
    )
    .unwrap()
}

#[tokio::test]
async fn rest_401_and_403_trigger_single_refresh_and_retry_once() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route(
            "/rest/secure/angelbroking/user/v1/getProfile",
            get(
                |State(count): State<Arc<AtomicUsize>>, headers: HeaderMap| async move {
                    let n = count.fetch_add(1, Ordering::AcqRel);
                    let auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    if n == 0 {
                        assert_eq!(auth, "Bearer ao-stale");
                        (StatusCode::FORBIDDEN, "forbidden").into_response()
                    } else {
                        assert_eq!(auth, "Bearer ao-fresh");
                        Json(json!({
                            "status": true,
                            "message": "SUCCESS",
                            "errorcode": "0",
                            "data": {"clientcode": "AO999"}
                        }))
                        .into_response()
                    }
                },
            ),
        )
        .with_state(attempts.clone());

    let base = spawn_mock(app).await;
    let provider = Arc::new(RotatingTestProvider::new(
        vec!["ao-stale", "ao-fresh"],
        vec!["feed-1"],
    ));
    let exec = AngelOneExecutor::with_token_provider("client", "key", provider.clone(), identity())
        .with_base_url(base);

    let health = exec.health_check().await.expect("retry succeeds");
    assert!(health.session_valid);
    assert_eq!(health.authenticated_user.as_deref(), Some("AO999"));
    assert_eq!(attempts.load(Ordering::Acquire), 2);
    assert_eq!(provider.refresh_calls.load(Ordering::Acquire), 1);
}

#[tokio::test]
async fn rest_refresh_failure_surfaces_auth_error() {
    let app = Router::new().route(
        "/rest/secure/angelbroking/order/v1/placeOrder",
        post(|| async { (StatusCode::UNAUTHORIZED, "unauthorized") }),
    );
    let base = spawn_mock(app).await;
    let provider = Arc::new(RotatingTestProvider::failing("ao-dead"));
    let exec = AngelOneExecutor::with_token_provider("client", "key", provider.clone(), identity())
        .with_base_url(base);

    let err = exec.place_order(sample_order()).await.unwrap_err();
    assert!(matches!(err, BrokerError::Auth(_)), "got {err:?}");
    assert!(err.to_string().contains("smartapi refresh denied"));
    assert_eq!(provider.refresh_calls.load(Ordering::Acquire), 1);
}

#[tokio::test]
#[allow(clippy::result_large_err)]
async fn ws_handshake_401_invalidates_and_reconnect_picks_rotated_feed_token() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen_auth = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen_clone = seen_auth.clone();

    tokio::spawn(async move {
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

        if let Ok((tcp, _)) = listener.accept().await {
            let mut auth_hdr = String::new();
            let ws = tokio_tungstenite::accept_hdr_async(
                tcp,
                |req: &tokio_tungstenite::tungstenite::handshake::server::Request, resp| {
                    auth_hdr = req
                        .headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    Ok(resp)
                },
            )
            .await
            .expect("ws accept 2");
            seen_clone.lock().await.push(auth_hdr);
            let (mut write, _read) = futures::StreamExt::split(ws);
            let frame = json!({"orderid": "AO-RECONN-1", "status": "open"}).to_string();
            let _ = write.send(Message::Text(frame.into())).await;
            let _ = write.close().await;
        }

        if let Ok((tcp, _)) = listener.accept().await {
            let mut auth_hdr = String::new();
            let ws = tokio_tungstenite::accept_hdr_async(
                tcp,
                |req: &tokio_tungstenite::tungstenite::handshake::server::Request, resp| {
                    auth_hdr = req
                        .headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    Ok(resp)
                },
            )
            .await
            .expect("ws accept 3");
            seen_clone.lock().await.push(auth_hdr);
            let (mut write, _read) = futures::StreamExt::split(ws);
            let frame = json!({"orderid": "AO-RECONN-2", "status": "open"}).to_string();
            let _ = write.send(Message::Text(frame.into())).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });

    let provider = Arc::new(RotatingTestProvider::new(
        vec!["rest-1"],
        vec!["feed-bad-1", "feed-good-2", "feed-rotated-3"],
    ));
    let cfg = FeedConnectConfig {
        ws_url: format!("ws://{addr}/smartstream"),
        max_attempts: 4,
        backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(10),
        keepalive: Duration::from_secs(30),
        ..Default::default()
    };

    let mut stream = spawn_order_updates_with_provider(provider.clone(), cfg)
        .await
        .expect("stream connects after 401 invalidation");

    let ev1 = tokio::time::timeout(Duration::from_secs(3), stream.next_event())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        ev1,
        BrokerExecutionEvent::Unmatched(ref u) if u.order_id == "AO-RECONN-1"
    ));

    let ev2 = tokio::time::timeout(Duration::from_secs(3), stream.next_event())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        ev2,
        BrokerExecutionEvent::Unmatched(ref u) if u.order_id == "AO-RECONN-2"
    ));
    assert!(stream.take_reconnected());
    assert_eq!(provider.invalidate_calls.load(Ordering::Acquire), 1);

    let auths = seen_auth.lock().await;
    assert!(auths[0].contains("Bearer feed-bad-1"));
    assert_eq!(auths[1], "Bearer feed-good-2");
    assert_eq!(auths[2], "Bearer feed-rotated-3");
}

#[test]
fn gtc_fails_closed_and_bad_algo_id_and_spec_are_rejected() {
    let mut gtc = sample_order();
    gtc.tif = TimeInForce::Gtc;
    let err = build_order_payload(&gtc).unwrap_err();
    assert!(matches!(err, BrokerError::InvalidRequest(_)));
    assert!(err.to_string().contains("Gtc"));

    for bad in ["", "  ", "bad space", &"z".repeat(33)] {
        let req = OrderRequest::with_id(
            uuid::Uuid::from_u128(10),
            InstrumentId::try_new(Exchange::Nse, "INFY").unwrap(),
            OrderSide::Buy,
            OrderType::Market,
            Quantity::from_u64(1),
            bad,
        );
        let err = build_order_payload(&req).unwrap_err();
        assert!(matches!(err, BrokerError::InvalidRequest(_)));
    }

    let spec = InstrumentSpec::new(Decimal::new(10, 2), 25).unwrap();
    let err = build_order_payload_with_spec(&sample_order(), &spec).unwrap_err();
    assert!(matches!(err, BrokerError::InvalidRequest(_)));
    assert!(err.to_string().contains("lot size"));
}

#[tokio::test]
async fn place_validated_order_rate_limited_and_redacted_debug() {
    let app = Router::new().route(
        "/rest/secure/angelbroking/order/v1/placeOrder",
        post(|| async {
            Json(json!({
                "status": true,
                "message": "SUCCESS",
                "errorcode": "0",
                "data": {"orderid": "AO-VAL-1"}
            }))
        }),
    );
    let base = spawn_mock(app).await;
    let tokens = SessionTokens {
        access_token: "very-secret-ao-access".into(),
        refresh_token: None,
        feed_token: Some("very-secret-ao-feed".into()),
        issued_at: Utc::now(),
        expires_at: Utc::now() + chrono::Duration::hours(4),
    };
    let spec = InstrumentSpec::new(Decimal::new(5, 2), 5).unwrap();
    let raw_exec = AngelOneExecutor::new("c1", "k1", &tokens, identity())
        .with_base_url(base)
        .with_instrument_spec(
            InstrumentId::try_new(Exchange::Nse, "INFY")
                .unwrap()
                .with_token("1594"),
            spec,
        );
    let dbg = format!("{raw_exec:?}");
    assert!(!dbg.contains("very-secret-ao-access"));
    assert!(!dbg.contains("very-secret-ao-feed"));
    assert!(dbg.contains("[REDACTED]"));

    let exec = raw_exec.rate_limited().expect("angelone preset resolves");
    let validated = ValidatedOrder::validate(sample_order(), &spec).unwrap();
    let ack = exec.place_validated_order(validated).await.unwrap();
    assert_eq!(ack.order_id, "AO-VAL-1");
    assert_eq!(WS_FRAME_CHANNEL_CAPACITY, 1024);
}
