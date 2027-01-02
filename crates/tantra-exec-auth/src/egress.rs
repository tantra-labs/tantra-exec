//! Outbound HTTP egress configuration and IP verification (Plan 0028 Phase B3 & B4).
//!
//! Centralizes all `reqwest::Client` construction so every broker adapter and
//! auth client respects [`EgressConfig`] (`bind_addr`, `proxy_url`, `no_proxy`).

use std::net::IpAddr;
use std::time::Duration;

use tantra_core::{EgressCheck, EgressConfig, EgressError};

/// Build a [`reqwest::Client`] enforcing [`EgressConfig`] and `timeout`.
pub fn build_http_client(
    config: &EgressConfig,
    timeout: Duration,
) -> Result<reqwest::Client, EgressError> {
    build_http_client_inner(config, timeout, false)
}

/// Build an HTTP/1.1-only [`reqwest::Client`] enforcing [`EgressConfig`] and `timeout`.
pub fn build_http1_client(
    config: &EgressConfig,
    timeout: Duration,
) -> Result<reqwest::Client, EgressError> {
    build_http_client_inner(config, timeout, true)
}

fn build_http_client_inner(
    config: &EgressConfig,
    timeout: Duration,
    http1_only: bool,
) -> Result<reqwest::Client, EgressError> {
    config.validate()?;

    let mut builder = reqwest::Client::builder()
        .timeout(timeout)
        .connect_timeout(timeout.min(Duration::from_secs(3)))
        .user_agent("tantra-exec/0.1");
    if http1_only {
        builder = builder.http1_only();
    }

    if let Some(addr) = config.bind_addr {
        builder = builder.local_address(addr);
    }

    if let Some(proxy_url) = &config.proxy_url {
        let mut proxy = reqwest::Proxy::all(proxy_url.expose_secret())
            .map_err(|e| EgressError::InvalidConfig(format!("invalid proxy_url: {e}")))?;
        if !config.no_proxy.is_empty() {
            let no_proxy = reqwest::NoProxy::from_string(&config.no_proxy.join(","));
            proxy = proxy.no_proxy(no_proxy);
        }
        builder = builder.proxy(proxy);
    } else {
        // Explicit EgressConfig is authoritative; ignore ambient HTTP_PROXY env vars.
        builder = builder.no_proxy();
    }

    builder
        .build()
        .map_err(|e| EgressError::CheckFailed(format!("failed to build HTTP client: {e}")))
}

/// [`EgressCheck`] implementation backed by either a known static IP or an HTTP
/// IP-echo endpoint.
#[derive(Debug, Clone)]
pub enum HttpEgressCheck {
    /// Deterministic static IP (useful for tests or pre-resolved environments).
    Static(IpAddr),
    /// Live HTTP endpoint returning the observed public IP as plain text.
    Endpoint {
        /// Configured HTTP client (built via [`build_http_client`]).
        client: reqwest::Client,
        /// IP-echo URL (e.g. `https://api.ipify.org`).
        url: String,
    },
}

impl HttpEgressCheck {
    /// Construct an [`HttpEgressCheck`] that reports a fixed `ip`.
    #[must_use]
    pub fn from_ip(ip: IpAddr) -> Self {
        Self::Static(ip)
    }

    /// Construct an [`HttpEgressCheck`] that queries `url` using `client`.
    #[must_use]
    pub fn with_endpoint(client: reqwest::Client, url: impl Into<String>) -> Self {
        Self::Endpoint {
            client,
            url: url.into(),
        }
    }

    /// Async helper to observe the egress IP without blocking a Tokio worker.
    pub async fn observe_ip_async(&self) -> Result<IpAddr, EgressError> {
        match self {
            Self::Static(ip) => Ok(*ip),
            Self::Endpoint { client, url } => fetch_ip_from_endpoint(client, url).await,
        }
    }
}

async fn fetch_ip_from_endpoint(
    client: &reqwest::Client,
    url: &str,
) -> Result<IpAddr, EgressError> {
    let resp = client
        .get(url)
        .send()
        .await
        .map_err(|e| EgressError::CheckFailed(format!("egress check request failed: {e}")))?;
    if !resp.status().is_success() {
        return Err(EgressError::CheckFailed(format!(
            "egress check endpoint returned HTTP {}",
            resp.status()
        )));
    }
    let body = resp
        .text()
        .await
        .map_err(|e| EgressError::CheckFailed(format!("failed to read egress response: {e}")))?;
    let trimmed = body.trim();
    trimmed
        .parse::<IpAddr>()
        .map_err(|e| EgressError::CheckFailed(format!("invalid IP in egress response: {e}")))
}

impl EgressCheck for HttpEgressCheck {
    fn observed_ip(&self) -> Result<IpAddr, EgressError> {
        match self {
            Self::Static(ip) => Ok(*ip),
            Self::Endpoint { client, url } => {
                // Never call `block_on` directly on a Tokio worker thread.
                let client = client.clone();
                let url = url.clone();
                std::thread::spawn(move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .map_err(|e| {
                            EgressError::CheckFailed(format!(
                                "failed to create egress check runtime: {e}"
                            ))
                        })?;
                    rt.block_on(fetch_ip_from_endpoint(&client, &url))
                })
                .join()
                .map_err(|_| EgressError::CheckFailed("egress check thread panicked".to_owned()))?
            }
        }
    }
}

/// Synchronously verify that the observed egress IP is in `allowed_ips`, failing closed.
pub fn verify_egress_ip(
    check: &dyn EgressCheck,
    allowed_ips: &[IpAddr],
) -> Result<IpAddr, EgressError> {
    let observed = check.observed_ip()?;
    if allowed_ips.contains(&observed) {
        Ok(observed)
    } else {
        Err(EgressError::IpMismatch {
            observed,
            allowed: allowed_ips.to_vec(),
        })
    }
}

/// Async startup helper verifying that [`HttpEgressCheck`] observes an allowlisted IP.
pub async fn verify_live_egress(
    check: &HttpEgressCheck,
    allowed_ips: &[IpAddr],
) -> Result<IpAddr, EgressError> {
    let observed = check.observe_ip_async().await?;
    if allowed_ips.contains(&observed) {
        Ok(observed)
    } else {
        Err(EgressError::IpMismatch {
            observed,
            allowed: allowed_ips.to_vec(),
        })
    }
}
