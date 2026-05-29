use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tracing::{info, warn};

const HYPERLIQUID_INFO_URL: &str = "https://api.hyperliquid.xyz/info";
const HYPERLIQUID_SYMBOL: &str = "SOL";
const INFO_TIMEOUT_SECS: u64 = 5;
const DEFAULT_SOL_USD_PRICE: f64 = 140.0;
const PRICE_REFRESH_INTERVAL_SECS: u64 = 30;

#[derive(Debug, Deserialize, Serialize)]
struct HyperliquidRequest<'a> {
    #[serde(rename = "type")]
    pub req_type: &'a str,
}

/// Fetch SOL/USD price from Hyperliquid spot markets
/// Returns the current SOL price in USD, or an error if the fetch fails
pub async fn fetch_sol_price() -> Result<f64> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(INFO_TIMEOUT_SECS))
        .build()?;

    fetch_sol_price_with_client(&client, HYPERLIQUID_INFO_URL).await
}

async fn fetch_sol_price_with_client(client: &reqwest::Client, url: &str) -> Result<f64> {
    let response = client
        .post(url)
        .json(&HyperliquidRequest {
            req_type: "allMids",
        })
        .send()
        .await?;

    if !response.status().is_success() {
        anyhow::bail!(
            "Hyperliquid info endpoint returned status: {}",
            response.status()
        );
    }

    let mids: HashMap<String, String> = response.json().await?;
    let price_str = mids
        .get(HYPERLIQUID_SYMBOL)
        .ok_or_else(|| anyhow!("Hyperliquid response missing {HYPERLIQUID_SYMBOL} price entry"))?;

    let price = price_str.parse::<f64>()?;
    Ok(price)
}

/// Spawn a background task that periodically fetches the SOL price and updates the shared state
/// Returns the shared price reference that can be passed to SwapIndexer
pub fn spawn_price_updater() -> Arc<RwLock<f64>> {
    let price = Arc::new(RwLock::new(DEFAULT_SOL_USD_PRICE));
    let price_clone = price.clone();

    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(PRICE_REFRESH_INTERVAL_SECS));

        loop {
            interval.tick().await;

            match fetch_sol_price().await {
                Ok(new_price) => {
                    let mut guard = price_clone.write().await;
                    *guard = new_price;
                    info!(
                        source = "hyperliquid",
                        price = new_price,
                        "Updated SOL/USD price for indexer"
                    );
                }
                Err(e) => {
                    warn!(error = %e, "Failed to fetch SOL price for indexer, keeping previous value");
                }
            }
        }
    });

    price
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::thread;

    fn start_test_server(response_body: &'static str, status_line: &'static str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind test server");
        let addr = listener.local_addr().unwrap();

        thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                use std::io::{Read, Write};

                let mut _buf = [0u8; 1024];
                let _ = stream.read(&mut _buf);

                let response = format!(
                    "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                    response_body.len(),
                    response_body
                );
                let _ = stream.write_all(response.as_bytes());
                let _ = stream.flush();
            }
        });

        format!("http://{}", addr)
    }

    #[tokio::test]
    async fn fetch_sol_price_with_client_parses_valid_response() {
        let body = r#"{"SOL":"150.5","BTC":"100000.0"}"#;
        let base_url = start_test_server(body, "HTTP/1.1 200 OK");

        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(INFO_TIMEOUT_SECS))
            .build()
            .unwrap();

        let price = fetch_sol_price_with_client(&client, &base_url)
            .await
            .expect("price should parse");

        assert!((price - 150.5).abs() < f64::EPSILON);
    }

    #[tokio::test]
    async fn fetch_sol_price_with_client_errors_on_missing_symbol() {
        let body = r#"{"OTHER":"1.0"}"#;
        let base_url = start_test_server(body, "HTTP/1.1 200 OK");

        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(INFO_TIMEOUT_SECS))
            .build()
            .unwrap();

        let err = fetch_sol_price_with_client(&client, &base_url)
            .await
            .expect_err("missing SOL entry should error");

        let msg = format!("{err}");
        assert!(msg.contains("Hyperliquid response missing"));
    }

    #[tokio::test]
    async fn spawn_price_updater_initializes_with_default_price() {
        let price = spawn_price_updater();
        let value = *price.read().await;
        assert!((value - DEFAULT_SOL_USD_PRICE).abs() < f64::EPSILON);
    }
}
