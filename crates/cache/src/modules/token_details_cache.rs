//! Token Details Cache Module
//!
//! Provides caching and pub/sub for real-time token details updates
//! (price, market cap, 24h change).

use crate::constants::{
    cluster_scoped_prefix, KEY_ACTIVE_TOKENS, PREFIX_TOKEN_DETAILS, PREFIX_TOKEN_PRICE_REF,
    TTL_TOKEN_DETAILS, TTL_TOKEN_PRICE_REF,
};
use crate::RedisHandle;
use anyhow::Result;
use redis::aio::PubSub;
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use tracing::{debug, instrument};

/// Cached token details for WebSocket updates
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedTokenDetails {
    pub token_mint: String,
    pub price_sol: String,
    pub price_usd: String,
    pub market_cap_usd: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ath_usd: Option<String>,
    pub price_change_pct_24h: String,
    pub updated_at: i64,
}

/// 24h reference price for calculating price change percentage
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenPriceReference {
    pub token_mint: String,
    pub price_sol_24h_ago: String,
    pub fetched_at: i64,
}

#[derive(Clone)]
pub struct TokenDetailsCache {
    handle: RedisHandle,
}

impl TokenDetailsCache {
    pub fn new(handle: RedisHandle) -> Self {
        Self { handle }
    }

    /// Key format for token details: token_details:{token_mint}
    fn key(token_mint: &str) -> String {
        format!(
            "{}:{token_mint}",
            cluster_scoped_prefix(PREFIX_TOKEN_DETAILS)
        )
    }

    /// Key format for price reference: token_price_ref:{token_mint}
    fn price_ref_key(token_mint: &str) -> String {
        format!(
            "{}:{token_mint}",
            cluster_scoped_prefix(PREFIX_TOKEN_PRICE_REF)
        )
    }

    /// Get the pub/sub channel name for a token
    pub fn channel_name(token_mint: &str) -> String {
        format!(
            "{}:{token_mint}",
            cluster_scoped_prefix(PREFIX_TOKEN_DETAILS)
        )
    }

    fn active_tokens_key() -> String {
        cluster_scoped_prefix(KEY_ACTIVE_TOKENS)
    }

    /// Store token details with TTL and publish to subscribers
    #[instrument(skip(self, details), fields(token_mint = %details.token_mint))]
    pub async fn set_and_publish(&self, details: &CachedTokenDetails) -> Result<()> {
        let key = Self::key(&details.token_mint);
        let channel = Self::channel_name(&details.token_mint);
        let mut conn = self.handle.get_connection().await?;

        let json = serde_json::to_string(details)?;
        let existing: Option<String> = conn.get(&key).await?;
        if existing.as_deref() == Some(json.as_str()) {
            return Ok(());
        }

        // Set with TTL and publish in a pipeline
        let _: () = redis::pipe()
            .set(&key, &json)
            .expire(&key, TTL_TOKEN_DETAILS as i64)
            .publish(&channel, &json)
            .query_async(&mut conn)
            .await?;

        debug!("Set and published token details");
        Ok(())
    }

    /// Store token details with TTL without publishing.
    #[instrument(skip(self, details), fields(token_mint = %details.token_mint))]
    pub async fn set(&self, details: &CachedTokenDetails) -> Result<()> {
        let key = Self::key(&details.token_mint);
        let mut conn = self.handle.get_connection().await?;

        let json = serde_json::to_string(details)?;
        let existing: Option<String> = conn.get(&key).await?;
        if existing.as_deref() == Some(json.as_str()) {
            return Ok(());
        }

        let _: () = redis::pipe()
            .set(&key, &json)
            .expire(&key, TTL_TOKEN_DETAILS as i64)
            .query_async(&mut conn)
            .await?;

        debug!("Set token details without publish");
        Ok(())
    }

    /// Get cached token details
    #[instrument(skip(self), fields(token_mint))]
    pub async fn get(&self, token_mint: &str) -> Result<Option<CachedTokenDetails>> {
        let key = Self::key(token_mint);
        let mut conn = self.handle.get_connection().await?;

        let json: Option<String> = conn.get(&key).await?;

        match json {
            Some(j) => {
                let details: CachedTokenDetails = serde_json::from_str(&j)?;
                debug!(token_mint = %details.token_mint, "Retrieved token details");
                Ok(Some(details))
            }
            None => {
                debug!("No token details found");
                Ok(None)
            }
        }
    }

    /// Subscribe to token details updates via Redis pub/sub
    pub async fn subscribe(&self, token_mint: &str) -> Result<PubSub> {
        let channel = Self::channel_name(token_mint);
        let mut pubsub = self.handle.get_pubsub().await?;
        pubsub.subscribe(&channel).await?;
        debug!(channel = %channel, "Subscribed to token details updates");
        Ok(pubsub)
    }

    /// Set 24h reference price for a token
    #[instrument(skip(self), fields(token_mint))]
    pub async fn set_price_reference(&self, token_mint: &str, price_sol: &str) -> Result<()> {
        let key = Self::price_ref_key(token_mint);
        let mut conn = self.handle.get_connection().await?;

        let reference = TokenPriceReference {
            token_mint: token_mint.to_string(),
            price_sol_24h_ago: price_sol.to_string(),
            fetched_at: chrono::Utc::now().timestamp_millis(),
        };

        let json = serde_json::to_string(&reference)?;

        let _: () = redis::pipe()
            .set(&key, &json)
            .expire(&key, TTL_TOKEN_PRICE_REF as i64)
            .query_async(&mut conn)
            .await?;

        debug!("Set 24h price reference");
        Ok(())
    }

    /// Get 24h reference price for a token
    #[instrument(skip(self), fields(token_mint))]
    pub async fn get_price_reference(
        &self,
        token_mint: &str,
    ) -> Result<Option<TokenPriceReference>> {
        let key = Self::price_ref_key(token_mint);
        let mut conn = self.handle.get_connection().await?;

        let json: Option<String> = conn.get(&key).await?;

        match json {
            Some(j) => {
                let reference: TokenPriceReference = serde_json::from_str(&j)?;
                debug!(token_mint = %reference.token_mint, "Retrieved 24h price reference");
                Ok(Some(reference))
            }
            None => {
                debug!("No 24h price reference found");
                Ok(None)
            }
        }
    }

    /// Mark a token as active (traded recently) using ZSET with timestamp score.
    /// Used by the 24h price reference refresh job to know which tokens need updates.
    #[instrument(skip(self), fields(token_mint))]
    pub async fn mark_token_active(&self, token_mint: &str) -> Result<()> {
        let mut conn = self.handle.get_connection().await?;
        let now_ms = chrono::Utc::now().timestamp_millis() as f64;
        let _: () = conn
            .zadd(Self::active_tokens_key(), token_mint, now_ms)
            .await?;
        debug!("Marked token as active");
        Ok(())
    }

    /// Get active tokens (traded within max_age_ms), cleaning up old entries first.
    /// Returns a list of token mints that have been traded recently.
    #[instrument(skip(self), fields(max_age_ms))]
    pub async fn get_active_tokens(&self, max_age_ms: i64) -> Result<Vec<String>> {
        let mut conn = self.handle.get_connection().await?;
        let cutoff = (chrono::Utc::now().timestamp_millis() - max_age_ms) as f64;
        let active_tokens_key = Self::active_tokens_key();

        // Remove entries older than cutoff (using explicit command for redis crate compatibility)
        let _: () = redis::cmd("ZREMRANGEBYSCORE")
            .arg(&active_tokens_key)
            .arg(f64::NEG_INFINITY)
            .arg(cutoff)
            .query_async(&mut conn)
            .await?;

        // Get remaining members
        let tokens: Vec<String> = conn.zrange(&active_tokens_key, 0, -1).await?;
        debug!(token_count = tokens.len(), "Retrieved active tokens");
        Ok(tokens)
    }

    /// Check if Redis is responsive
    pub async fn health_check(&self) -> Result<()> {
        let mut conn = self.handle.get_connection().await?;
        redis::cmd("PING").query_async::<String>(&mut conn).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::CachedTokenDetails;

    #[test]
    fn cached_token_details_deserializes_legacy_payload_without_ath() {
        let json = r#"{
            "token_mint": "mint",
            "price_sol": "0.001",
            "price_usd": "0.1",
            "market_cap_usd": "1000",
            "price_change_pct_24h": "0",
            "updated_at": 123
        }"#;

        let details: CachedTokenDetails =
            serde_json::from_str(json).expect("deserialize legacy cached payload");
        assert_eq!(details.ath_usd, None);
    }

    #[test]
    fn cached_token_details_serializes_ath_when_present() {
        let details = CachedTokenDetails {
            token_mint: "mint".to_string(),
            price_sol: "0.001".to_string(),
            price_usd: "0.1".to_string(),
            market_cap_usd: "1000".to_string(),
            ath_usd: Some("0.2".to_string()),
            price_change_pct_24h: "0".to_string(),
            updated_at: 123,
        };

        let value = serde_json::to_value(details).expect("serialize cached payload");
        assert_eq!(value.get("ath_usd").and_then(|v| v.as_str()), Some("0.2"));
    }

    #[tokio::test]
    #[ignore] // Requires Redis instance
    async fn test_token_details_cache_lifecycle() {
        // This test would verify token details cache storage and retrieval
    }
}
