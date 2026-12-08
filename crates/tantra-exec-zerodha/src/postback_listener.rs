//! Axum-backed Zerodha postback listener (feature `postback-listener`).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use tantra_exec_core::{
    BrokerError, ChannelExecutionStream, ExecutionEventSink, OrderCorrelationStore,
};

use crate::postback::{PostbackConfig, decode_postback_payload};

#[derive(Clone)]
struct PostbackState {
    api_secret: tantra_core::SecretString,
    correlation: Option<(Arc<dyn OrderCorrelationStore>, String)>,
    events: ExecutionEventSink,
    /// cumulative filled quantity per broker order id (for UPDATE deltas)
    fills: Arc<Mutex<HashMap<String, u64>>>,
}

/// Zerodha postback listener: spawns an axum server and hands back a
/// push-ordered [`ExecutionStream`] of broker events.
pub struct PostbackListener;

impl PostbackListener {
    /// Bind the listener and start serving postbacks in a background task.
    ///
    /// Bind failures surface synchronously; serving continues in the spawned
    /// task for the process lifetime.
    pub async fn spawn(
        config: PostbackConfig,
    ) -> Result<(ChannelExecutionStream, SocketAddr), BrokerError> {
        let PostbackConfig {
            addr,
            path,
            api_secret,
            correlation,
        } = config;
        let listener = TcpListener::bind(addr)
            .await
            .map_err(|e| BrokerError::Transport(format!("postback bind failed: {e}")))?;
        let bound = listener
            .local_addr()
            .map_err(|e| BrokerError::Transport(format!("postback local addr: {e}")))?;
        let (stream, sink) = ChannelExecutionStream::channel(4096);
        let state = Arc::new(PostbackState {
            api_secret,
            correlation,
            events: sink,
            fills: Arc::new(Mutex::new(HashMap::new())),
        });
        let route_path = if path.starts_with('/') {
            path
        } else {
            format!("/{path}")
        };
        let app = Router::new()
            .route(
                &route_path,
                post(|state, body| async move { handle_postback(state, body).await }),
            )
            .route("/health", get(|| async { "ok" }))
            .with_state(state);
        tokio::spawn(async move {
            if let Err(err) = axum::serve(listener, app).await {
                tracing::error!("postback server exited: {err}");
            }
        });
        Ok((stream, bound))
    }
}

/// Axum handler: raw-body decode (single object or array of postbacks),
/// checksum verification, then event emission.
async fn handle_postback(State(state): State<Arc<PostbackState>>, body: Bytes) -> Response {
    let payload: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                format!("invalid postback json: {e}"),
            )
                .into_response();
        }
    };
    let mut fills = state.fills.lock().await;
    let correlation = state
        .correlation
        .as_ref()
        .map(|(store, account)| (store.as_ref(), account.as_str()));
    let mutations = decode_postback_payload(
        &payload,
        state.api_secret.expose_secret(),
        &mut fills,
        correlation,
    );
    let events = match mutations {
        Ok(events) => events,
        Err(BrokerError::InvalidRequest(msg)) => {
            return (StatusCode::BAD_REQUEST, msg).into_response();
        }
        Err(BrokerError::Auth(msg)) | Err(BrokerError::Rejected(msg)) => {
            return (StatusCode::FORBIDDEN, msg).into_response();
        }
        Err(other) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, other.to_string()).into_response();
        }
    };
    drop(fills);
    for event in events {
        if state.events.try_send(event).is_err() {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                "execution stream closed".to_string(),
            )
                .into_response();
        }
    }
    StatusCode::OK.into_response()
}
