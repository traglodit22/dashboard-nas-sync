use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION};
use reqwest::{Client, Method, Response, StatusCode};
use serde::Serialize;

/// Installs the `ring` rustls CryptoProvider once per process (no PQ ClientHello,
/// matching `deploy/node-tls-curves.cjs` for Russian DPI compatibility).
pub fn install_crypto_provider() {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
}

/// Builds a shared rustls-backed HTTP client with sensible connect/read defaults.
pub fn build_http_client(connect_timeout: Duration, total_timeout: Option<Duration>) -> Result<Client> {
    install_crypto_provider();
    let mut builder = Client::builder()
        .connect_timeout(connect_timeout)
        .tcp_keepalive(Duration::from_secs(30))
        .pool_idle_timeout(Duration::from_secs(60));
    if let Some(t) = total_timeout {
        builder = builder.timeout(t);
    }
    builder.build().context("failed to build reqwest client")
}

#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    pub max_attempts: usize,
    pub base_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 6,
            base_delay: Duration::from_secs(2),
        }
    }
}

/// Executes a JSON/API request with exponential retry on transient network errors and 502/503/504/429.
pub async fn send_with_retry<B: Serialize + ?Sized>(
    client: &Client,
    method: Method,
    url: &str,
    bearer_token: &str,
    agent_id: Option<&str>,
    json_body: Option<&B>,
    policy: RetryPolicy,
) -> Result<Response> {
    let max_attempts = policy.max_attempts.max(1);
    let mut last_err: Option<anyhow::Error> = None;
    for attempt in 1..=max_attempts {
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {bearer_token}"))
                .context("invalid bearer token header value")?,
        );
        if let Some(id) = agent_id {
            if let Ok(v) = HeaderValue::from_str(id) {
                headers.insert("X-NAS-Agent-Id", v);
            }
        }

        let mut req = client.request(method.clone(), url).headers(headers);
        if let Some(body) = json_body {
            req = req.json(body);
        }

        match req.send().await {
            Ok(resp) => {
                let status = resp.status();
                if status.is_success() {
                    return Ok(resp);
                }
                let retryable = matches!(
                    status,
                    StatusCode::BAD_GATEWAY
                        | StatusCode::SERVICE_UNAVAILABLE
                        | StatusCode::GATEWAY_TIMEOUT
                        | StatusCode::TOO_MANY_REQUESTS
                        | StatusCode::INTERNAL_SERVER_ERROR
                );
                let text = resp.text().await.unwrap_or_default();
                let snippet: String = text.chars().take(200).collect();
                last_err = Some(anyhow!("HTTP {status} for {url}: {snippet}"));
                if !retryable || attempt == max_attempts {
                    break;
                }
            }
            Err(err) => {
                last_err = Some(anyhow!("request error for {url}: {err}"));
                if attempt == max_attempts {
                    break;
                }
            }
        }

        let sleep_for = policy.base_delay * (attempt as u32);
        tokio::time::sleep(sleep_for).await;
    }

    Err(last_err.unwrap_or_else(|| anyhow!("request failed for {url}")))
}
