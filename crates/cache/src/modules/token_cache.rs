use crate::{constants::*, RedisHandle};
use anyhow::Result;
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};

/// Token API response cache module
///
/// Caches responses for:
/// - /api/token/new
/// - /api/token/top-traders
/// - /api/token/trending
///
/// TTL: 10 minutes (600 seconds)
pub struct TokenCache {
    handle: RedisHandle,
}

impl TokenCache {
    pub fn new(handle: RedisHandle) -> Self {
        Self { handle }
    }

    fn new_tokens_key(limit: i64) -> String {
        format!("{}:{limit}", cluster_scoped_prefix(TOKEN_NEW))
    }

    fn top_traders_key(timeframe: &str, cursor: Option<&str>, limit: i64) -> String {
        let cursor_part = cursor.unwrap_or("");
        format!(
            "{}:{timeframe}:{cursor_part}:{limit}",
            cluster_scoped_prefix(TOKEN_TOP_TRADERS)
        )
    }

    fn trending_key(timeframe: &str, limit: i64) -> String {
        format!(
            "{}:{timeframe}:{limit}",
            cluster_scoped_prefix(TOKEN_TRENDING)
        )
    }

    fn token_details_key(token_mint: &str) -> String {
        format!(
            "{}:{token_mint}",
            cluster_scoped_prefix(PREFIX_TOKEN_API_DETAILS)
        )
    }

    fn token_vesting_key(token_mint: &str) -> String {
        format!(
            "{}:{token_mint}",
            cluster_scoped_prefix(PREFIX_TOKEN_VESTING)
        )
    }

    // === New Tokens ===

    /// Cache new tokens response
    ///
    /// Cache key: token_new:{limit}
    pub async fn cache_new_tokens<T>(&self, limit: i64, response: &T) -> Result<()>
    where
        T: Serialize,
    {
        let key = Self::new_tokens_key(limit);
        let serialized = serde_json::to_string(response)?;
        let mut conn = self.handle.get_connection().await?;
        conn.set_ex::<_, _, ()>(&key, serialized, TTL_TOKEN_API)
            .await?;

        tracing::debug!(
            cache_key = %key,
            ttl = TTL_TOKEN_API,
            "Cached new tokens response"
        );
        Ok(())
    }

    /// Get cached new tokens response
    pub async fn get_new_tokens<T>(&self, limit: i64) -> Result<Option<T>>
    where
        T: for<'de> Deserialize<'de>,
    {
        let key = Self::new_tokens_key(limit);
        let mut conn = self.handle.get_connection().await?;
        let result: Option<String> = conn.get(&key).await?;

        match result {
            Some(serialized) => {
                tracing::debug!(cache_key = %key, "Cache hit for new tokens");
                let response = serde_json::from_str(&serialized)?;
                Ok(Some(response))
            }
            None => {
                tracing::debug!(cache_key = %key, "Cache miss for new tokens");
                Ok(None)
            }
        }
    }

    // === Top Traders ===

    /// Cache top traders response
    ///
    /// Cache key: token_top_traders:{timeframe}:{cursor}:{limit}
    /// Empty cursor is normalized to empty string for consistent keys
    pub async fn cache_top_traders<T>(
        &self,
        timeframe: &str,
        cursor: Option<&str>,
        limit: i64,
        response: &T,
    ) -> Result<()>
    where
        T: Serialize,
    {
        let key = Self::top_traders_key(timeframe, cursor, limit);
        let serialized = serde_json::to_string(response)?;
        let mut conn = self.handle.get_connection().await?;
        conn.set_ex::<_, _, ()>(&key, serialized, TTL_TOKEN_API)
            .await?;

        tracing::debug!(
            cache_key = %key,
            ttl = TTL_TOKEN_API,
            "Cached top traders response"
        );
        Ok(())
    }

    /// Get cached top traders response
    pub async fn get_top_traders<T>(
        &self,
        timeframe: &str,
        cursor: Option<&str>,
        limit: i64,
    ) -> Result<Option<T>>
    where
        T: for<'de> Deserialize<'de>,
    {
        let key = Self::top_traders_key(timeframe, cursor, limit);
        let mut conn = self.handle.get_connection().await?;
        let result: Option<String> = conn.get(&key).await?;

        match result {
            Some(serialized) => {
                tracing::debug!(cache_key = %key, "Cache hit for top traders");
                let response = serde_json::from_str(&serialized)?;
                Ok(Some(response))
            }
            None => {
                tracing::debug!(cache_key = %key, "Cache miss for top traders");
                Ok(None)
            }
        }
    }

    // === Trending Tokens ===

    /// Cache trending tokens response
    ///
    /// Cache key: token_trending:{timeframe}:{limit}
    /// Timeframe values: "1hr", "6hr", "24hr", "all"
    pub async fn cache_trending<T>(&self, timeframe: &str, limit: i64, response: &T) -> Result<()>
    where
        T: Serialize,
    {
        let key = Self::trending_key(timeframe, limit);
        let serialized = serde_json::to_string(response)?;
        let mut conn = self.handle.get_connection().await?;
        conn.set_ex::<_, _, ()>(&key, serialized, TTL_TOKEN_API)
            .await?;

        tracing::debug!(
            cache_key = %key,
            ttl = TTL_TOKEN_API,
            "Cached trending tokens response"
        );
        Ok(())
    }

    /// Get cached trending tokens response
    pub async fn get_trending<T>(&self, timeframe: &str, limit: i64) -> Result<Option<T>>
    where
        T: for<'de> Deserialize<'de>,
    {
        let key = Self::trending_key(timeframe, limit);
        let mut conn = self.handle.get_connection().await?;
        let result: Option<String> = conn.get(&key).await?;

        match result {
            Some(serialized) => {
                tracing::debug!(cache_key = %key, "Cache hit for trending tokens");
                let response = serde_json::from_str(&serialized)?;
                Ok(Some(response))
            }
            None => {
                tracing::debug!(cache_key = %key, "Cache miss for trending tokens");
                Ok(None)
            }
        }
    }

    // === Token Details (60-second TTL) ===

    /// Cache token details response
    ///
    /// Cache key: token_api_details:{token_mint}
    /// TTL: 60 seconds (TTL_TOKEN_DETAILS) - shorter than other token APIs for accurate pricing
    pub async fn cache_token_details<T>(&self, token_mint: &str, response: &T) -> Result<()>
    where
        T: Serialize,
    {
        let key = Self::token_details_key(token_mint);
        let serialized = serde_json::to_string(response)?;
        let mut conn = self.handle.get_connection().await?;
        conn.set_ex::<_, _, ()>(&key, serialized, TTL_TOKEN_DETAILS)
            .await?;

        tracing::debug!(
            cache_key = %key,
            ttl = TTL_TOKEN_DETAILS,
            "Cached token details response"
        );
        Ok(())
    }

    /// Get cached token details response
    pub async fn get_token_details<T>(&self, token_mint: &str) -> Result<Option<T>>
    where
        T: for<'de> Deserialize<'de>,
    {
        let key = Self::token_details_key(token_mint);
        let mut conn = self.handle.get_connection().await?;
        let result: Option<String> = conn.get(&key).await?;

        match result {
            Some(serialized) => {
                tracing::debug!(cache_key = %key, "Cache hit for token details");
                let response = serde_json::from_str(&serialized)?;
                Ok(Some(response))
            }
            None => {
                tracing::debug!(cache_key = %key, "Cache miss for token details");
                Ok(None)
            }
        }
    }

    // === Token Vesting Info (60-second TTL) ===

    /// Cache token vesting info response
    ///
    /// Cache key: token_vesting:{token_mint}
    /// TTL: 60 seconds (TTL_TOKEN_DETAILS) - same as token details for consistency
    pub async fn cache_token_vesting<T>(&self, token_mint: &str, response: &T) -> Result<()>
    where
        T: Serialize,
    {
        let key = Self::token_vesting_key(token_mint);
        let serialized = serde_json::to_string(response)?;
        let mut conn = self.handle.get_connection().await?;
        conn.set_ex::<_, _, ()>(&key, serialized, TTL_TOKEN_DETAILS)
            .await?;

        tracing::debug!(
            cache_key = %key,
            ttl = TTL_TOKEN_DETAILS,
            "Cached token vesting info response"
        );
        Ok(())
    }

    /// Get cached token vesting info response
    pub async fn get_token_vesting<T>(&self, token_mint: &str) -> Result<Option<T>>
    where
        T: for<'de> Deserialize<'de>,
    {
        let key = Self::token_vesting_key(token_mint);
        let mut conn = self.handle.get_connection().await?;
        let result: Option<String> = conn.get(&key).await?;

        match result {
            Some(serialized) => {
                tracing::debug!(cache_key = %key, "Cache hit for token vesting info");
                let response = serde_json::from_str(&serialized)?;
                Ok(Some(response))
            }
            None => {
                tracing::debug!(cache_key = %key, "Cache miss for token vesting info");
                Ok(None)
            }
        }
    }

    // === Creator Trading Fees (60-second TTL) ===

    /// Cache creator trading fees response
    ///
    /// Cache key: creator_trading_fees:{creator_address}
    /// TTL: 60 seconds (TTL_TOKEN_DETAILS) - hot-ish data but not ultra-volatile
    pub async fn cache_creator_trading_fees<T>(
        &self,
        creator_address: &str,
        response: &T,
    ) -> Result<()>
    where
        T: Serialize,
    {
        let key = format!("{PREFIX_CREATOR_TRADING_FEES}:{creator_address}");
        let serialized = serde_json::to_string(response)?;
        let mut conn = self.handle.get_connection().await?;
        conn.set_ex::<_, _, ()>(&key, serialized, TTL_TOKEN_DETAILS)
            .await?;

        tracing::debug!(
            cache_key = %key,
            ttl = TTL_TOKEN_DETAILS,
            "Cached creator trading fees response"
        );
        Ok(())
    }

    /// Cache creator trading fees response for a specific token
    ///
    /// Cache key: creator_trading_fees:{creator_address}:{token_mint}
    /// TTL: 60 seconds (TTL_TOKEN_DETAILS)
    pub async fn cache_creator_trading_fees_for_token<T>(
        &self,
        creator_address: &str,
        token_mint: &str,
        response: &T,
    ) -> Result<()>
    where
        T: Serialize,
    {
        let key = format!("{PREFIX_CREATOR_TRADING_FEES}:{creator_address}:{token_mint}");
        let serialized = serde_json::to_string(response)?;
        let mut conn = self.handle.get_connection().await?;
        conn.set_ex::<_, _, ()>(&key, serialized, TTL_TOKEN_DETAILS)
            .await?;

        tracing::debug!(
            cache_key = %key,
            ttl = TTL_TOKEN_DETAILS,
            "Cached creator trading fees (token-scoped) response"
        );
        Ok(())
    }

    /// Get cached creator trading fees response
    pub async fn get_creator_trading_fees<T>(&self, creator_address: &str) -> Result<Option<T>>
    where
        T: for<'de> Deserialize<'de>,
    {
        let key = format!("{PREFIX_CREATOR_TRADING_FEES}:{creator_address}");
        let mut conn = self.handle.get_connection().await?;
        let result: Option<String> = conn.get(&key).await?;

        match result {
            Some(serialized) => {
                tracing::debug!(cache_key = %key, "Cache hit for creator trading fees");
                let response = serde_json::from_str(&serialized)?;
                Ok(Some(response))
            }
            None => {
                tracing::debug!(cache_key = %key, "Cache miss for creator trading fees");
                Ok(None)
            }
        }
    }

    /// Get cached creator trading fees response for a specific token
    pub async fn get_creator_trading_fees_for_token<T>(
        &self,
        creator_address: &str,
        token_mint: &str,
    ) -> Result<Option<T>>
    where
        T: for<'de> Deserialize<'de>,
    {
        let key = format!("{PREFIX_CREATOR_TRADING_FEES}:{creator_address}:{token_mint}");
        let mut conn = self.handle.get_connection().await?;
        let result: Option<String> = conn.get(&key).await?;

        match result {
            Some(serialized) => {
                tracing::debug!(
                    cache_key = %key,
                    "Cache hit for creator trading fees (token-scoped)"
                );
                let response = serde_json::from_str(&serialized)?;
                Ok(Some(response))
            }
            None => {
                tracing::debug!(
                    cache_key = %key,
                    "Cache miss for creator trading fees (token-scoped)"
                );
                Ok(None)
            }
        }
    }

    /// Invalidate creator trading fees cache for a creator
    pub async fn invalidate_creator_trading_fees(&self, creator_address: &str) -> Result<()> {
        let key = format!("{PREFIX_CREATOR_TRADING_FEES}:{creator_address}");
        let mut conn = self.handle.get_connection().await?;
        conn.del::<_, ()>(&key).await?;
        tracing::debug!(
            cache_key = %key,
            "Invalidated creator trading fees cache"
        );
        Ok(())
    }

    /// Invalidate creator trading fees cache for a creator + token
    pub async fn invalidate_creator_trading_fees_for_token(
        &self,
        creator_address: &str,
        token_mint: &str,
    ) -> Result<()> {
        let key = format!("{PREFIX_CREATOR_TRADING_FEES}:{creator_address}:{token_mint}");
        let mut conn = self.handle.get_connection().await?;
        conn.del::<_, ()>(&key).await?;
        tracing::debug!(
            cache_key = %key,
            "Invalidated creator trading fees (token-scoped) cache"
        );
        Ok(())
    }

    // === Invalidation ===

    /// Invalidate token discovery caches.
    ///
    /// Removes:
    /// - token_new:*
    /// - token_trending:*
    /// - token_top_traders:*
    ///
    /// Returns the number of keys deleted.
    pub async fn invalidate_discovery_caches(&self) -> Result<u64> {
        let mut total_deleted = 0u64;
        total_deleted += self
            .scan_and_delete(&format!("{}:*", cluster_scoped_prefix(TOKEN_NEW)))
            .await?;
        total_deleted += self
            .scan_and_delete(&format!("{}:*", cluster_scoped_prefix(TOKEN_TRENDING)))
            .await?;
        total_deleted += self
            .scan_and_delete(&format!("{}:*", cluster_scoped_prefix(TOKEN_TOP_TRADERS)))
            .await?;

        tracing::debug!(
            deleted = total_deleted,
            "Invalidated token discovery caches"
        );

        Ok(total_deleted)
    }

    /// Invalidate all token cache entries using SCAN
    ///
    /// Useful for cache clear operations and testing.
    /// Returns the number of keys deleted.
    pub async fn invalidate_all(&self) -> Result<u64> {
        let mut total_deleted = 0u64;

        for prefix in [PREFIX_CREATOR_TRADING_FEES] {
            let pattern = format!("{prefix}:*");
            total_deleted += self.scan_and_delete(&pattern).await?;
        }

        for prefix in [
            TOKEN_NEW,
            TOKEN_TOP_TRADERS,
            TOKEN_TRENDING,
            PREFIX_TOKEN_API_DETAILS,
            PREFIX_TOKEN_VESTING,
        ] {
            let pattern = format!("{}:*", cluster_scoped_prefix(prefix));
            total_deleted += self.scan_and_delete(&pattern).await?;
        }

        tracing::debug!(
            deleted = total_deleted,
            "Invalidated all token cache entries"
        );
        Ok(total_deleted)
    }

    /// SCAN-based key deletion (non-blocking)
    async fn scan_and_delete(&self, pattern: &str) -> Result<u64> {
        let mut conn = self.handle.get_connection().await?;
        let mut cursor = 0u64;
        let mut deleted = 0u64;

        loop {
            let (new_cursor, keys): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(pattern)
                .arg("COUNT")
                .arg(SCAN_COUNT)
                .query_async(&mut *conn)
                .await?;

            if !keys.is_empty() {
                deleted += conn.del::<_, u64>(&keys).await?;
            }

            cursor = new_cursor;
            if cursor == 0 {
                break;
            }
        }

        Ok(deleted)
    }
}

#[cfg(test)]
mod tests {
    use crate::constants::{PREFIX_TOKEN_API_DETAILS, PREFIX_TOKEN_DETAILS};

    #[test]
    fn token_api_details_prefix_does_not_collide_with_realtime_prefix() {
        assert_ne!(PREFIX_TOKEN_API_DETAILS, PREFIX_TOKEN_DETAILS);
    }

    #[tokio::test]
    #[ignore] // Requires Redis instance
    async fn test_token_cache_lifecycle() {
        // This test would verify token cache storage and retrieval
    }

    #[tokio::test]
    #[ignore]
    async fn test_token_cache_expiration() {
        // This test would verify 10-minute TTL
    }
}
