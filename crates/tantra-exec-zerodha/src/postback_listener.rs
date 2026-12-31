//! Bounded Tokio HTTP/1.1 Zerodha postback listener (feature `postback-listener`).
//!
//! Serves Kite Connect webhooks without pulling an HTTP server framework
//! (`axum`/`tower`) into the execution connector crate (plan 0026 Phase 0.4).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, Semaphore};

use tantra_core::ports::FeeSchedulePort;
use tantra_exec_core::{
    BrokerError, ChannelExecutionStream, ExecutionEventSink, OrderCorrelationStore,
};

use crate::postback::{PostbackConfig, decode_postback_payload_with_fees};

const MAX_HEADER_LINES: usize = 64;
const MAX_LINE_BYTES: usize = 8 * 1024;
const MAX_BODY_BYTES: usize = 1024 * 1024;
const MAX_CONCURRENT_CONNS: usize = 64;
const CONN_IO_TIMEOUT: Duration = Duration::from_secs(5);

struct PostbackState {
    route_path: String,
    api_secret: tantra_core::SecretString,
    correlation: Option<(Arc<dyn OrderCorrelationStore>, String)>,
    fee_estimator: Option<Arc<dyn FeeSchedulePort>>,
    events: ExecutionEventSink,
    /// cumulative filled quantity per broker order id (for UPDATE deltas)
    fills: Mutex<HashMap<String, crate::postback::FillProgress>>,
}

/// Zerodha postback listener: spawns a bounded HTTP/1.1 webhook listener and
/// hands back a push-ordered [`ChannelExecutionStream`] of broker events.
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
            fee_estimator,
        } = config;
        let listener = TcpListener::bind(addr)
            .await
            .map_err(|e| BrokerError::Transport(format!("postback bind failed: {e}")))?;
        let bound = listener
            .local_addr()
            .map_err(|e| BrokerError::Transport(format!("postback local addr: {e}")))?;
        let (stream, sink) = ChannelExecutionStream::channel(4096);
        let route_path = if path.starts_with('/') {
            path
        } else {
            format!("/{path}")
        };
        let state = Arc::new(PostbackState {
            route_path,
            api_secret,
            correlation,
            fee_estimator,
            events: sink,
            fills: Mutex::new(HashMap::new()),
        });
        let sem = Arc::new(Semaphore::new(MAX_CONCURRENT_CONNS));
        tokio::spawn(async move {
            loop {
                let permit = match sem.clone().acquire_owned().await {
                    Ok(permit) => permit,
                    Err(_) => break,
                };
                match listener.accept().await {
                    Ok((socket, _peer)) => {
                        let st = Arc::clone(&state);
                        tokio::spawn(async move {
                            let _permit = permit;
                            if let Err(err) =
                                tokio::time::timeout(CONN_IO_TIMEOUT, handle_conn(socket, st)).await
                            {
                                tracing::warn!("postback connection timed out: {err}");
                            }
                        });
                    }
                    Err(err) => {
                        tracing::error!("postback accept error: {err}");
                        drop(permit);
                    }
                }
            }
        });
        Ok((stream, bound))
    }
}

async fn write_response(stream: &mut TcpStream, status: u16, reason: &str, body: &str) {
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(header.as_bytes()).await;
    if !body.is_empty() {
        let _ = stream.write_all(body.as_bytes()).await;
    }
    let _ = stream.shutdown().await;
}

async fn read_bounded_line<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<String>, &'static str> {
    let mut buf = Vec::with_capacity(256);
    loop {
        let available = reader.fill_buf().await.map_err(|_| "io error")?;
        if available.is_empty() {
            return if buf.is_empty() {
                Ok(None)
            } else {
                Err("unexpected eof")
            };
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            let take = pos + 1;
            if buf.len() + take > max_bytes {
                return Err("line too long");
            }
            buf.extend_from_slice(&available[..take]);
            reader.consume(take);
            while matches!(buf.last(), Some(b'\n' | b'\r')) {
                buf.pop();
            }
            let s = String::from_utf8(buf).map_err(|_| "non-utf8 header")?;
            return Ok(Some(s));
        }
        if buf.len() + available.len() > max_bytes {
            return Err("line too long");
        }
        let len = available.len();
        buf.extend_from_slice(available);
        reader.consume(len);
    }
}

async fn handle_conn(socket: TcpStream, state: Arc<PostbackState>) {
    let mut reader = BufReader::new(socket);
    let request_line = match read_bounded_line(&mut reader, MAX_LINE_BYTES).await {
        Ok(Some(line)) => line,
        Ok(None) => return,
        Err(msg) => {
            write_response(reader.get_mut(), 400, "Bad Request", msg).await;
            return;
        }
    };
    let mut parts = request_line.split_whitespace();
    let (Some(method), Some(raw_target), Some(version)) =
        (parts.next(), parts.next(), parts.next())
    else {
        write_response(
            reader.get_mut(),
            400,
            "Bad Request",
            "malformed request line",
        )
        .await;
        return;
    };
    if parts.next().is_some() || !version.starts_with("HTTP/1.") {
        write_response(
            reader.get_mut(),
            400,
            "Bad Request",
            "malformed request line",
        )
        .await;
        return;
    }
    let path = raw_target.split('?').next().unwrap_or(raw_target);

    let mut content_length: Option<usize> = None;
    let mut header_count = 0usize;
    loop {
        header_count += 1;
        if header_count > MAX_HEADER_LINES {
            write_response(
                reader.get_mut(),
                431,
                "Request Header Fields Too Large",
                "too many headers",
            )
            .await;
            return;
        }
        let line = match read_bounded_line(&mut reader, MAX_LINE_BYTES).await {
            Ok(Some(line)) => line,
            Ok(None) | Err(_) => {
                write_response(reader.get_mut(), 400, "Bad Request", "malformed headers").await;
                return;
            }
        };
        if line.is_empty() {
            break;
        }
        let Some((name, val)) = line.split_once(':') else {
            write_response(reader.get_mut(), 400, "Bad Request", "malformed header").await;
            return;
        };
        let header_name = name.trim();
        if header_name.eq_ignore_ascii_case("transfer-encoding") {
            write_response(
                reader.get_mut(),
                400,
                "Bad Request",
                "transfer-encoding not supported",
            )
            .await;
            return;
        }
        if header_name.eq_ignore_ascii_case("content-length") {
            let Ok(len) = val.trim().parse::<usize>() else {
                write_response(
                    reader.get_mut(),
                    400,
                    "Bad Request",
                    "invalid content-length",
                )
                .await;
                return;
            };
            if let Some(prev) = content_length
                && prev != len
            {
                write_response(
                    reader.get_mut(),
                    400,
                    "Bad Request",
                    "conflicting content-length",
                )
                .await;
                return;
            }
            content_length = Some(len);
        }
    }

    if path == "/health" {
        if method == "GET" {
            write_response(reader.get_mut(), 200, "OK", "ok").await;
        } else {
            write_response(
                reader.get_mut(),
                405,
                "Method Not Allowed",
                "method not allowed",
            )
            .await;
        }
        return;
    }

    if path != state.route_path {
        write_response(reader.get_mut(), 404, "Not Found", "not found").await;
        return;
    }

    if method != "POST" {
        write_response(
            reader.get_mut(),
            405,
            "Method Not Allowed",
            "method not allowed",
        )
        .await;
        return;
    }

    let len = match content_length {
        Some(len) if len <= MAX_BODY_BYTES => len,
        Some(_) => {
            write_response(
                reader.get_mut(),
                413,
                "Payload Too Large",
                "postback body exceeds limit",
            )
            .await;
            return;
        }
        None => {
            write_response(
                reader.get_mut(),
                411,
                "Length Required",
                "missing content-length",
            )
            .await;
            return;
        }
    };

    let mut body = vec![0u8; len];
    if let Err(e) = reader.read_exact(&mut body).await {
        write_response(
            reader.get_mut(),
            400,
            "Bad Request",
            &format!("incomplete body: {e}"),
        )
        .await;
        return;
    }

    let payload: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => {
            write_response(
                reader.get_mut(),
                400,
                "Bad Request",
                &format!("invalid postback json: {e}"),
            )
            .await;
            return;
        }
    };

    let mut fills = state.fills.lock().await;
    let correlation = state
        .correlation
        .as_ref()
        .map(|(store, account)| (store.as_ref(), account.as_str()));
    let mutations = decode_postback_payload_with_fees(
        &payload,
        state.api_secret.expose_secret(),
        &mut fills,
        correlation,
        state.fee_estimator.as_deref(),
    );
    let events = match mutations {
        Ok(events) => events,
        Err(BrokerError::InvalidRequest(msg)) => {
            write_response(reader.get_mut(), 400, "Bad Request", &msg).await;
            return;
        }
        Err(BrokerError::Auth(msg)) | Err(BrokerError::Rejected(msg)) => {
            write_response(reader.get_mut(), 403, "Forbidden", &msg).await;
            return;
        }
        Err(other) => {
            write_response(
                reader.get_mut(),
                500,
                "Internal Server Error",
                &other.to_string(),
            )
            .await;
            return;
        }
    };
    drop(fills);
    for event in events {
        if state.events.try_send(event).is_err() {
            write_response(
                reader.get_mut(),
                503,
                "Service Unavailable",
                "execution stream closed",
            )
            .await;
            return;
        }
    }
    write_response(reader.get_mut(), 200, "OK", "").await;
}
