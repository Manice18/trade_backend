use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::Duration;

const PYTH_HERMES_BASE_URL: &str = "https://hermes.pyth.network";
const PYTH_SOL_USD_FEED_ID: &str =
    "ef0d8b6fda2ceba41da15d4095d1da392a0d2f8ed0c6c7bc0f4cfac8c280b56d";
const PYTH_MAX_STALENESS_SECS: i64 = 90;
const HYPERLIQUID_INFO_URL: &str = "https://api.hyperliquid.xyz/info";
const HYPERLIQUID_SYMBOL: &str = "SOL";
const INFO_TIMEOUT_SECS: u64 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SolPriceSource {
    Pyth,
    HyperliquidFallback,
}

impl SolPriceSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pyth => "pyth",
            Self::HyperliquidFallback => "hyperliquid_fallback",
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
struct HyperliquidRequest<'a> {
    #[serde(rename = "type")]
    pub req_type: &'a str,
}

#[derive(Debug, Deserialize)]
struct PythLatestPriceFeed {
    price: PythPrice,
}

#[derive(Debug, Deserialize)]
struct PythPrice {
    price: String,
    expo: i32,
    publish_time: i64,
}

fn build_price_http_client() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(INFO_TIMEOUT_SECS))
        .build()
        .context("failed to build SOL price HTTP client")
}

fn validate_sol_price(price: f64, source: &str) -> Result<f64> {
    if !price.is_finite() || price <= 0.0 {
        anyhow::bail!("{source} returned invalid SOL price: {price}");
    }

    Ok(price)
}

fn parse_pyth_price(feed: &PythLatestPriceFeed, now_ts: i64) -> Result<f64> {
    let age_secs = now_ts.saturating_sub(feed.price.publish_time);
    if age_secs > PYTH_MAX_STALENESS_SECS {
        anyhow::bail!(
            "Pyth SOL/USD price is stale: age={}s max={}s",
            age_secs,
            PYTH_MAX_STALENESS_SECS
        );
    }

    let mantissa = feed
        .price
        .price
        .parse::<f64>()
        .context("failed to parse Pyth price mantissa")?;
    let price = mantissa * 10_f64.powi(feed.price.expo);
    validate_sol_price(price, "Pyth")
}

async fn fetch_sol_price_from_pyth_hermes_with(
    client: &reqwest::Client,
    base_url: &str,
    now_ts: i64,
) -> Result<f64> {
    let url = format!(
        "{base_url}/api/latest_price_feeds?ids[]={}",
        PYTH_SOL_USD_FEED_ID
    );
    let response = client.get(&url).send().await?;

    if !response.status().is_success() {
        anyhow::bail!(
            "Pyth Hermes endpoint returned status: {}",
            response.status()
        );
    }

    let feeds = response.json::<Vec<PythLatestPriceFeed>>().await?;
    let feed = feeds
        .first()
        .ok_or_else(|| anyhow!("Pyth Hermes response missing SOL/USD feed"))?;
    parse_pyth_price(feed, now_ts)
}

async fn fetch_sol_price_from_hyperliquid_with(client: &reqwest::Client, url: &str) -> Result<f64> {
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
    validate_sol_price(price, "Hyperliquid")
}

async fn fetch_sol_price_with_fallback_with(
    client: &reqwest::Client,
    pyth_base_url: &str,
    hyperliquid_url: &str,
    now_ts: i64,
) -> Result<(f64, SolPriceSource)> {
    match fetch_sol_price_from_pyth_hermes_with(client, pyth_base_url, now_ts).await {
        Ok(price) => Ok((price, SolPriceSource::Pyth)),
        Err(pyth_error) => {
            tracing::warn!(
                error = %pyth_error,
                "Pyth SOL/USD fetch failed; falling back to Hyperliquid"
            );
            let price = fetch_sol_price_from_hyperliquid_with(client, hyperliquid_url).await?;
            Ok((price, SolPriceSource::HyperliquidFallback))
        }
    }
}

#[allow(dead_code)]
pub async fn fetch_sol_price_from_pyth_hermes() -> Result<f64> {
    let client = build_price_http_client()?;
    fetch_sol_price_from_pyth_hermes_with(&client, PYTH_HERMES_BASE_URL, Utc::now().timestamp())
        .await
}

/// Fetch SOL/USD price from Hyperliquid spot markets.
#[allow(dead_code)]
pub async fn fetch_sol_price_from_hyperliquid() -> Result<f64> {
    let client = build_price_http_client()?;
    fetch_sol_price_from_hyperliquid_with(&client, HYPERLIQUID_INFO_URL).await
}

/// Fetch SOL/USD price from Pyth Core Hermes, falling back to Hyperliquid.
pub async fn fetch_sol_price_with_fallback() -> Result<(f64, SolPriceSource)> {
    let client = build_price_http_client()?;
    fetch_sol_price_with_fallback_with(
        &client,
        PYTH_HERMES_BASE_URL,
        HYPERLIQUID_INFO_URL,
        Utc::now().timestamp(),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::{
        build_price_http_client, fetch_sol_price_with_fallback_with, parse_pyth_price,
        SolPriceSource, PYTH_SOL_USD_FEED_ID,
    };
    use httpmock::prelude::*;
    use serde_json::json;

    fn approx_eq(left: f64, right: f64) {
        assert!(
            (left - right).abs() < 1e-9,
            "expected {left} to equal {right} within tolerance"
        );
    }

    #[test]
    fn parse_pyth_price_rejects_stale_payloads() {
        let now_ts = 1_700_000_100;
        let stale_feed = super::PythLatestPriceFeed {
            price: super::PythPrice {
                price: "8209121450".to_string(),
                expo: -8,
                publish_time: now_ts - 120,
            },
        };

        let error = parse_pyth_price(&stale_feed, now_ts).unwrap_err();
        assert!(error.to_string().contains("stale"));
    }

    #[tokio::test]
    async fn fetch_sol_price_with_fallback_prefers_pyth() {
        let server = MockServer::start_async().await;
        let pyth_mock = server
            .mock_async(|when, then| {
                when.method(GET).path("/api/latest_price_feeds");
                then.status(200).json_body(json!([{
                    "id": PYTH_SOL_USD_FEED_ID,
                    "price": {
                        "price": "8209121450",
                        "expo": -8,
                        "publish_time": 1_700_000_000
                    }
                }]));
            })
            .await;
        let hyper_mock = server
            .mock_async(|when, then| {
                when.method(POST).path("/info");
                then.status(200).json_body(json!({ "SOL": "81.50" }));
            })
            .await;

        let client = build_price_http_client().unwrap();
        let (price, source) = fetch_sol_price_with_fallback_with(
            &client,
            &server.base_url(),
            &format!("{}/info", server.base_url()),
            1_700_000_010,
        )
        .await
        .unwrap();

        approx_eq(price, 82.0912145);
        assert_eq!(source, SolPriceSource::Pyth);
        pyth_mock.assert_async().await;
        assert_eq!(hyper_mock.hits_async().await, 0);
    }

    #[tokio::test]
    async fn fetch_sol_price_with_fallback_uses_hyperliquid_on_pyth_error() {
        let server = MockServer::start_async().await;
        let pyth_mock = server
            .mock_async(|when, then| {
                when.method(GET).path("/api/latest_price_feeds");
                then.status(500);
            })
            .await;
        let hyper_mock = server
            .mock_async(|when, then| {
                when.method(POST).path("/info");
                then.status(200).json_body(json!({ "SOL": "81.75" }));
            })
            .await;

        let client = build_price_http_client().unwrap();
        let (price, source) = fetch_sol_price_with_fallback_with(
            &client,
            &server.base_url(),
            &format!("{}/info", server.base_url()),
            1_700_000_010,
        )
        .await
        .unwrap();

        approx_eq(price, 81.75);
        assert_eq!(source, SolPriceSource::HyperliquidFallback);
        pyth_mock.assert_async().await;
        hyper_mock.assert_async().await;
    }

    #[tokio::test]
    async fn fetch_sol_price_with_fallback_uses_hyperliquid_on_invalid_pyth_payload() {
        let server = MockServer::start_async().await;
        let pyth_mock = server
            .mock_async(|when, then| {
                when.method(GET).path("/api/latest_price_feeds");
                then.status(200).json_body(json!([{
                    "id": PYTH_SOL_USD_FEED_ID,
                    "price": {
                        "price": "0",
                        "expo": -8,
                        "publish_time": 1_700_000_000
                    }
                }]));
            })
            .await;
        let hyper_mock = server
            .mock_async(|when, then| {
                when.method(POST).path("/info");
                then.status(200).json_body(json!({ "SOL": "82.00" }));
            })
            .await;

        let client = build_price_http_client().unwrap();
        let (price, source) = fetch_sol_price_with_fallback_with(
            &client,
            &server.base_url(),
            &format!("{}/info", server.base_url()),
            1_700_000_010,
        )
        .await
        .unwrap();

        approx_eq(price, 82.0);
        assert_eq!(source, SolPriceSource::HyperliquidFallback);
        pyth_mock.assert_async().await;
        hyper_mock.assert_async().await;
    }

    #[tokio::test]
    async fn fetch_sol_price_with_fallback_errors_when_all_sources_fail() {
        let server = MockServer::start_async().await;
        let pyth_mock = server
            .mock_async(|when, then| {
                when.method(GET).path("/api/latest_price_feeds");
                then.status(500);
            })
            .await;
        let hyper_mock = server
            .mock_async(|when, then| {
                when.method(POST).path("/info");
                then.status(500);
            })
            .await;

        let client = build_price_http_client().unwrap();
        let error = fetch_sol_price_with_fallback_with(
            &client,
            &server.base_url(),
            &format!("{}/info", server.base_url()),
            1_700_000_010,
        )
        .await
        .unwrap_err();

        assert!(error.to_string().contains("Hyperliquid"));
        pyth_mock.assert_async().await;
        hyper_mock.assert_async().await;
    }
}
