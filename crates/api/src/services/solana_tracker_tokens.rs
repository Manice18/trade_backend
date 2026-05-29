use std::time::Duration;

use cache::CacheClient;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;

const TRACKER_TOKEN_LOOKUP_CACHE_TTL_SECS: u64 = 300;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SolanaTrackerTokenRecord {
    pub token_mint: String,
    pub name: Option<String>,
    pub symbol: Option<String>,
    pub image_url: Option<String>,
    pub decimals: Option<u8>,
    pub price_usd: Option<f64>,
    pub market_cap_usd: Option<f64>,
    pub price_change_pct_24h: Option<f64>,
    pub updated_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SolanaTrackerAthRecord {
    pub highest_price: Option<f64>,
    pub highest_market_cap: Option<f64>,
    pub timestamp_ms: Option<i64>,
    pub pool_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ExactTokenLookupCacheEntry {
    token: Option<SolanaTrackerTokenRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TokenAthLookupCacheEntry {
    ath: Option<SolanaTrackerAthRecord>,
}

fn token_lookup_cache_key(token_mint: &str) -> String {
    format!("solana_tracker:token_lookup:{token_mint}")
}

fn token_ath_cache_key(token_mint: &str) -> String {
    format!("solana_tracker:token_ath:{token_mint}")
}

fn token_search_tracker_base_url() -> String {
    std::env::var("SOLANA_TRACKER_BASE_URL")
        .or_else(|_| std::env::var("SOLANA_TRACKER_HTTP_BASE_URL"))
        .unwrap_or_else(|_| "https://data.solanatracker.io".to_string())
}

fn json_value_to_non_empty_string(value: &Value) -> Option<String> {
    value
        .as_str()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
}

fn json_value_to_f64(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_i64().map(|value| value as f64))
        .or_else(|| value.as_u64().map(|value| value as f64))
        .or_else(|| value.as_str().and_then(|value| value.parse::<f64>().ok()))
        .filter(|value| value.is_finite())
}

fn tracker_search_change_24h(value: &Value) -> Option<f64> {
    value
        .get("events")
        .and_then(|events| events.get("24h"))
        .and_then(|value| {
            value
                .get("priceChangePercentage")
                .or_else(|| value.get("price_change_percentage"))
        })
        .and_then(json_value_to_f64)
        .or_else(|| value.get("priceChange24h").and_then(json_value_to_f64))
        .or_else(|| value.get("price_change_24h").and_then(json_value_to_f64))
        .or_else(|| {
            value
                .get("priceChanges")
                .and_then(|changes| changes.get("24h"))
                .and_then(json_value_to_f64)
        })
        .or_else(|| {
            value
                .get("priceChange")
                .and_then(|changes| changes.get("24h"))
                .and_then(json_value_to_f64)
        })
}

fn tracker_search_updated_at_ms(value: &Value) -> Option<i64> {
    value
        .get("lastUpdated")
        .or_else(|| value.get("createdAt"))
        .and_then(json_value_to_f64)
        .map(|value| value as i64)
}

fn tracker_search_candidate_from_value(value: &Value) -> Option<SolanaTrackerTokenRecord> {
    let token_mint = value
        .get("mint")
        .and_then(json_value_to_non_empty_string)
        .or_else(|| value.get("id").and_then(json_value_to_non_empty_string))?;

    let decimals = value
        .get("decimals")
        .and_then(Value::as_u64)
        .and_then(|value| u8::try_from(value).ok());

    Some(SolanaTrackerTokenRecord {
        token_mint,
        name: value.get("name").and_then(json_value_to_non_empty_string),
        symbol: value.get("symbol").and_then(json_value_to_non_empty_string),
        image_url: value.get("image").and_then(json_value_to_non_empty_string),
        decimals,
        price_usd: value
            .get("priceUsd")
            .and_then(json_value_to_f64)
            .filter(|value| *value > 0.0),
        market_cap_usd: value
            .get("marketCapUsd")
            .and_then(json_value_to_f64)
            .or_else(|| {
                value
                    .get("marketCap")
                    .and_then(|market_cap| market_cap.get("usd"))
                    .and_then(json_value_to_f64)
            })
            .filter(|value| *value > 0.0),
        price_change_pct_24h: tracker_search_change_24h(value),
        updated_at_ms: tracker_search_updated_at_ms(value),
    })
}

pub(crate) fn parse_exact_tracker_search_response(
    payload: Value,
    token_mint: &str,
) -> Option<SolanaTrackerTokenRecord> {
    payload
        .get("data")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(tracker_search_candidate_from_value)
        .find(|candidate| candidate.token_mint == token_mint)
}

pub(crate) fn parse_tracker_ath_response(payload: Value) -> Option<SolanaTrackerAthRecord> {
    let highest_price = payload.get("highest_price").and_then(json_value_to_f64);
    let highest_market_cap = payload
        .get("highest_market_cap")
        .and_then(json_value_to_f64);
    let timestamp_ms = payload
        .get("timestamp")
        .and_then(json_value_to_f64)
        .map(|value| value as i64);
    let pool_id = payload
        .get("pool_id")
        .and_then(json_value_to_non_empty_string);

    if highest_price.is_none() && highest_market_cap.is_none() && timestamp_ms.is_none() {
        return None;
    }

    Some(SolanaTrackerAthRecord {
        highest_price: highest_price.filter(|value| *value > 0.0),
        highest_market_cap: highest_market_cap.filter(|value| *value > 0.0),
        timestamp_ms,
        pool_id,
    })
}

pub async fn fetch_exact_tracker_token(
    client: &Client,
    cache_client: Option<&CacheClient>,
    token_mint: &str,
) -> Option<SolanaTrackerTokenRecord> {
    let cache_key = token_lookup_cache_key(token_mint);

    if let Some(cache_client) = cache_client {
        if let Ok(Some(cached)) = cache_client
            .get::<ExactTokenLookupCacheEntry>(&cache_key)
            .await
        {
            return cached.token;
        }
    }

    let url = format!(
        "{}/search",
        token_search_tracker_base_url().trim_end_matches('/')
    );
    let mut request = client.get(url).query(&[
        ("query", token_mint.to_string()),
        ("limit", "10".to_string()),
        ("showPriceChanges", "true".to_string()),
    ]);

    if let Ok(api_key) = std::env::var("SOLANA_TRACKER_API_KEY") {
        if !api_key.trim().is_empty() {
            request = request.header("x-api-key", api_key.trim());
        }
    }

    let token = match request.send().await {
        Ok(response) => match response.json::<Value>().await {
            Ok(payload) => parse_exact_tracker_search_response(payload, token_mint),
            Err(error) => {
                tracing::debug!(
                    token_mint = %token_mint,
                    error = %error,
                    "Failed to parse Solana Tracker token search response"
                );
                None
            }
        },
        Err(error) => {
            tracing::debug!(
                token_mint = %token_mint,
                error = %error,
                "Failed to query Solana Tracker token search"
            );
            None
        }
    };

    if let Some(cache_client) = cache_client {
        let cache_value = ExactTokenLookupCacheEntry {
            token: token.clone(),
        };
        let _ = cache_client
            .set(
                &cache_key,
                &cache_value,
                Duration::from_secs(TRACKER_TOKEN_LOOKUP_CACHE_TTL_SECS),
            )
            .await;
    }

    token
}

pub async fn fetch_tracker_token_ath(
    client: &Client,
    cache_client: Option<&CacheClient>,
    token_mint: &str,
) -> Option<SolanaTrackerAthRecord> {
    let cache_key = token_ath_cache_key(token_mint);

    if let Some(cache_client) = cache_client {
        if let Ok(Some(cached)) = cache_client
            .get::<TokenAthLookupCacheEntry>(&cache_key)
            .await
        {
            return cached.ath;
        }
    }

    let url = format!(
        "{}/tokens/{token_mint}/ath",
        token_search_tracker_base_url().trim_end_matches('/')
    );
    let mut request = client.get(url);

    if let Ok(api_key) = std::env::var("SOLANA_TRACKER_API_KEY") {
        if !api_key.trim().is_empty() {
            request = request.header("x-api-key", api_key.trim());
        }
    }

    let ath = match request.send().await {
        Ok(response) => match response.json::<Value>().await {
            Ok(payload) => parse_tracker_ath_response(payload),
            Err(error) => {
                tracing::debug!(
                    token_mint = %token_mint,
                    error = %error,
                    "Failed to parse Solana Tracker token ATH response"
                );
                None
            }
        },
        Err(error) => {
            tracing::debug!(
                token_mint = %token_mint,
                error = %error,
                "Failed to query Solana Tracker token ATH"
            );
            None
        }
    };

    if let Some(cache_client) = cache_client {
        let cache_value = TokenAthLookupCacheEntry { ath: ath.clone() };
        let _ = cache_client
            .set(
                &cache_key,
                &cache_value,
                Duration::from_secs(TRACKER_TOKEN_LOOKUP_CACHE_TTL_SECS),
            )
            .await;
    }

    ath
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parse_exact_tracker_search_response_returns_exact_match() {
        let payload = json!({
            "data": [
                {
                    "mint": "OtherMint111111111111111111111111111111111111",
                    "symbol": "OT",
                    "name": "Other Token",
                    "decimals": 6,
                    "priceUsd": 1.25,
                    "marketCapUsd": 10.5
                },
                {
                    "mint": "ExactMint111111111111111111111111111111111111",
                    "symbol": "WBTC",
                    "name": "Wrapped Bitcoin",
                    "decimals": 8,
                    "priceUsd": 88000.12,
                    "marketCapUsd": 1720000000.5,
                    "image": "https://example.com/wbtc.png"
                }
            ]
        });

        let parsed = parse_exact_tracker_search_response(
            payload,
            "ExactMint111111111111111111111111111111111111",
        )
        .expect("exact token should parse");

        assert_eq!(
            parsed.token_mint,
            "ExactMint111111111111111111111111111111111111"
        );
        assert_eq!(parsed.symbol.as_deref(), Some("WBTC"));
        assert_eq!(parsed.name.as_deref(), Some("Wrapped Bitcoin"));
        assert_eq!(parsed.decimals, Some(8));
        assert_eq!(parsed.price_usd, Some(88000.12));
        assert_eq!(parsed.market_cap_usd, Some(1720000000.5));
    }

    #[test]
    fn parse_exact_tracker_search_response_rejects_partial_or_fuzzy_matches() {
        let payload = json!({
            "data": [
                {
                    "mint": "ExactMint111111111111111111111111111111111111x",
                    "symbol": "WBTC",
                    "name": "Wrapped Bitcoin",
                    "decimals": 8,
                    "priceUsd": 88000.12,
                    "marketCap": { "usd": 1720000000.5 }
                }
            ]
        });

        assert!(parse_exact_tracker_search_response(
            payload,
            "ExactMint111111111111111111111111111111111111"
        )
        .is_none());
    }

    #[test]
    fn parse_exact_tracker_search_response_accepts_nested_market_cap_usd() {
        let payload = json!({
            "data": [
                {
                    "mint": "ExactMint111111111111111111111111111111111111",
                    "symbol": "WBTC",
                    "name": "Wrapped Bitcoin",
                    "decimals": 8,
                    "priceUsd": 88000.12,
                    "marketCap": {
                        "usd": 1720000000.5
                    }
                }
            ]
        });

        let parsed = parse_exact_tracker_search_response(
            payload,
            "ExactMint111111111111111111111111111111111111",
        )
        .expect("exact token should parse");

        assert_eq!(parsed.market_cap_usd, Some(1720000000.5));
    }

    #[test]
    fn parse_tracker_ath_response_extracts_fields() {
        let payload = json!({
            "highest_price": 2.6710420828327996,
            "highest_market_cap": 2670996289.82,
            "timestamp": 1737327537255_i64,
            "pool_id": "pool"
        });

        let parsed = parse_tracker_ath_response(payload).expect("ath response should parse");

        assert_eq!(parsed.highest_price, Some(2.6710420828327996));
        assert_eq!(parsed.highest_market_cap, Some(2670996289.82));
        assert_eq!(parsed.timestamp_ms, Some(1737327537255));
        assert_eq!(parsed.pool_id.as_deref(), Some("pool"));
    }
}
