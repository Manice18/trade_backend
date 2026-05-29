use crate::constants::{
    cluster_cache_namespace, cluster_scoped_prefix, PREFIX_OHLC, SCAN_COUNT, TTL_OHLC_CANDLE,
};
use crate::RedisHandle;
use anyhow::Result;
use redis::aio::PubSub;
use redis::AsyncCommands;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::str::FromStr;
use tracing::{debug, instrument};

/// Prefix for current candle storage (single candle per token/interval)
const PREFIX_CURRENT_CANDLE: &str = "current_candle";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedOhlcCandle {
    pub bucket_ts: i64,
    pub open: String, // Store as string to preserve precision
    pub high: String,
    pub low: String,
    pub close: String,
    pub volume: String,
    pub vwap: String,
    pub trade_count: u32,
    // Phase 2 rollback support fields (unused in Phase 1)
    // These track pending/optimistic trade contributions for potential rollback
    #[serde(default)]
    pub pending_volume: String,
    #[serde(default)]
    pub pending_trade_count: u32,
}

impl CachedOhlcCandle {
    /// Parse pending_volume as Decimal for arithmetic operations
    /// Returns Decimal::ZERO if the string is empty or invalid
    pub fn pending_volume_decimal(&self) -> Decimal {
        if self.pending_volume.is_empty() {
            return Decimal::ZERO;
        }
        Decimal::from_str(&self.pending_volume).unwrap_or(Decimal::ZERO)
    }

    /// Add to pending volume (Phase 2: for optimistic updates)
    pub fn add_pending_volume(&mut self, volume: Decimal) {
        let current = self.pending_volume_decimal();
        self.pending_volume = (current + volume).to_string();
    }

    /// Subtract from pending volume (Phase 2: for rollback on failed trades)
    /// Clamps to zero to prevent negative pending volume
    pub fn subtract_pending_volume(&mut self, volume: Decimal) {
        let current = self.pending_volume_decimal();
        let result = current - volume;
        self.pending_volume = if result < Decimal::ZERO {
            Decimal::ZERO.to_string()
        } else {
            result.to_string()
        };
    }

    /// Add pending trade count (Phase 2: for optimistic updates)
    pub fn add_pending_trade(&mut self) {
        self.pending_trade_count = self.pending_trade_count.saturating_add(1);
    }

    /// Remove pending trade count (Phase 2: for rollback on failed trades)
    pub fn remove_pending_trade(&mut self) {
        self.pending_trade_count = self.pending_trade_count.saturating_sub(1);
    }

    /// Reset pending fields (Phase 2: after confirming pending trades)
    pub fn reset_pending(&mut self) {
        self.pending_volume = String::new();
        self.pending_trade_count = 0;
    }
}

#[derive(Debug, Clone)]
pub struct CurrentCandleEntry {
    pub token_mint: String,
    pub interval_ms: i64,
    pub candle: CachedOhlcCandle,
}

#[derive(Clone)]
pub struct OhlcCache {
    handle: RedisHandle,
}

impl OhlcCache {
    pub fn new(handle: RedisHandle) -> Self {
        Self { handle }
    }

    /// Key format for ZSET (historical candles): ohlc:{token_mint}:{interval_ms}
    fn key(token_mint: &str, interval_ms: i64) -> String {
        format!(
            "{}:{token_mint}:{interval_ms}",
            cluster_scoped_prefix(PREFIX_OHLC)
        )
    }

    /// Key format for current candle (single candle): current_candle:{token_mint}:{interval_ms}
    fn current_candle_key(token_mint: &str, interval_ms: i64) -> String {
        format!(
            "{}:{token_mint}:{interval_ms}",
            cluster_scoped_prefix(PREFIX_CURRENT_CANDLE)
        )
    }

    fn parse_current_candle_key(key: &str) -> Option<(String, i64)> {
        let mut parts = key.splitn(4, ':');
        let prefix = parts.next()?;
        let cluster = parts.next()?;
        let token_mint = parts.next()?;
        let interval_ms = parts.next()?;
        if prefix != PREFIX_CURRENT_CANDLE {
            return None;
        }
        if cluster != cluster_cache_namespace() {
            return None;
        }

        let interval_ms = interval_ms.parse().ok()?;
        Some((token_mint.to_string(), interval_ms))
    }

    /// Set the current (in-progress) candle for a token/interval
    /// This uses simple key-value storage instead of ZSET
    #[instrument(skip(self, candle), fields(token_mint, interval_ms, bucket_ts = candle.bucket_ts))]
    pub async fn set_current_candle(
        &self,
        token_mint: &str,
        interval_ms: i64,
        candle: &CachedOhlcCandle,
    ) -> Result<()> {
        let key = Self::current_candle_key(token_mint, interval_ms);
        let mut conn = self.handle.get_connection().await?;

        let json = serde_json::to_string(candle)?;
        let existing: Option<String> = conn.get(&key).await?;
        if existing.as_deref() == Some(json.as_str()) {
            return Ok(());
        }

        // TTL is 2x the interval (e.g., 2 minutes for 1m candles)
        // This ensures the current candle is always available during the interval
        let ttl_seconds = (interval_ms * 2 / 1000).max(60);

        let _: () = redis::pipe()
            .set(&key, &json)
            .expire(&key, ttl_seconds)
            .query_async(&mut conn)
            .await?;

        // Publish update for WebSocket subscribers
        let channel = Self::channel_name(token_mint, interval_ms);
        let _: () = conn.publish(&channel, &json).await?;

        debug!("Set current candle");
        Ok(())
    }

    /// Get the current (in-progress) candle for a token/interval
    #[instrument(skip(self), fields(token_mint, interval_ms))]
    pub async fn get_current_candle(
        &self,
        token_mint: &str,
        interval_ms: i64,
    ) -> Result<Option<CachedOhlcCandle>> {
        let key = Self::current_candle_key(token_mint, interval_ms);
        let mut conn = self.handle.get_connection().await?;

        let json: Option<String> = conn.get(&key).await?;

        match json {
            Some(j) => {
                let candle: CachedOhlcCandle = serde_json::from_str(&j)?;
                debug!(bucket_ts = candle.bucket_ts, "Retrieved current candle");
                Ok(Some(candle))
            }
            None => {
                debug!("No current candle found");
                Ok(None)
            }
        }
    }

    /// Enumerate persisted current candles across all token/interval pairs.
    ///
    /// Intended for startup rehydration of in-memory OHLC accumulators.
    /// Malformed keys or payloads are skipped with warnings.
    pub async fn list_current_candles(&self) -> Result<Vec<CurrentCandleEntry>> {
        let pattern = format!("{}:*", cluster_scoped_prefix(PREFIX_CURRENT_CANDLE));
        let mut conn = self.handle.get_connection().await?;
        let mut cursor = 0u64;
        let mut entries = Vec::new();

        loop {
            let (new_cursor, keys): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(&pattern)
                .arg("COUNT")
                .arg(SCAN_COUNT)
                .query_async(&mut *conn)
                .await?;

            for key in keys {
                let Some((token_mint, interval_ms)) = Self::parse_current_candle_key(&key) else {
                    tracing::warn!(key = %key, "Skipping malformed current candle key");
                    continue;
                };

                let value: Option<String> = conn.get(&key).await?;
                let Some(value) = value else {
                    continue;
                };

                match serde_json::from_str::<CachedOhlcCandle>(&value) {
                    Ok(candle) => entries.push(CurrentCandleEntry {
                        token_mint,
                        interval_ms,
                        candle,
                    }),
                    Err(error) => {
                        tracing::warn!(
                            error = %error,
                            key = %key,
                            "Skipping malformed current candle payload"
                        );
                    }
                }
            }

            cursor = new_cursor;
            if cursor == 0 {
                break;
            }
        }

        debug!(
            count = entries.len(),
            "Enumerated persisted current candles"
        );
        Ok(entries)
    }

    /// Get candles for a token/interval (most recent first)
    #[instrument(skip(self), fields(token_mint, interval_ms, limit))]
    pub async fn get_candles(
        &self,
        token_mint: &str,
        interval_ms: i64,
        limit: isize,
    ) -> Result<Vec<CachedOhlcCandle>> {
        let key = Self::key(token_mint, interval_ms);
        let mut conn = self.handle.get_connection().await?;

        // ZREVRANGE to get most recent candles (highest score = most recent)
        let raw: Vec<(String, f64)> = conn.zrevrange_withscores(&key, 0, limit - 1).await?;

        let candles: Vec<CachedOhlcCandle> = raw
            .into_iter()
            .filter_map(|(json, _score)| serde_json::from_str(&json).ok())
            .collect();

        debug!(count = candles.len(), "Retrieved OHLC candles");
        Ok(candles)
    }

    /// Get the latest candle for a token/interval
    pub async fn get_latest_candle(
        &self,
        token_mint: &str,
        interval_ms: i64,
    ) -> Result<Option<CachedOhlcCandle>> {
        let candles = self.get_candles(token_mint, interval_ms, 1).await?;
        Ok(candles.into_iter().next())
    }

    /// Add or update a candle (upsert by bucket_ts score)
    #[instrument(skip(self, candle), fields(token_mint, interval_ms, bucket_ts = candle.bucket_ts))]
    pub async fn upsert_candle(
        &self,
        token_mint: &str,
        interval_ms: i64,
        candle: &CachedOhlcCandle,
    ) -> Result<()> {
        let key = Self::key(token_mint, interval_ms);
        let mut conn = self.handle.get_connection().await?;

        let json = serde_json::to_string(candle)?;
        let score = candle.bucket_ts as f64;

        // Remove existing candle with same bucket_ts first (if any)
        // This ensures we update rather than duplicate
        let _: () = redis::pipe()
            .zrembyscore(&key, score, score)
            .zadd(&key, &json, score)
            .expire(&key, TTL_OHLC_CANDLE as i64)
            .query_async(&mut conn)
            .await?;

        // Publish update for WebSocket subscribers
        let channel = Self::channel_name(token_mint, interval_ms);
        let _: () = conn.publish(&channel, &json).await?;

        debug!("Upserted OHLC candle");
        Ok(())
    }

    /// Batch upsert multiple candles using Redis pipeline
    ///
    /// This is much more efficient than calling upsert_candle() in a loop.
    /// Uses a single Redis pipeline for all writes, reducing round trips from N to 1.
    #[instrument(skip(self, candles), fields(token_mint, interval_ms, count = candles.len()))]
    pub async fn batch_upsert_candles(
        &self,
        token_mint: &str,
        interval_ms: i64,
        candles: &[CachedOhlcCandle],
    ) -> Result<usize> {
        if candles.is_empty() {
            return Ok(0);
        }

        let key = Self::key(token_mint, interval_ms);
        let mut conn = self.handle.get_connection().await?;

        // Build a single pipeline for all candles
        let mut pipe = redis::pipe();

        for candle in candles {
            let json = serde_json::to_string(candle)?;
            let score = candle.bucket_ts as f64;

            // Remove existing candle with same bucket_ts and add new one
            pipe.zrembyscore(&key, score, score).ignore();
            pipe.zadd(&key, &json, score).ignore();
        }

        // Set expiry once for the key
        pipe.expire(&key, TTL_OHLC_CANDLE as i64).ignore();

        // Execute the pipeline in a single round trip
        let _: () = pipe.query_async(&mut conn).await?;

        debug!(count = candles.len(), "Batch upserted OHLC candles");
        Ok(candles.len())
    }

    /// Trim old candles to keep memory bounded
    pub async fn trim_old_candles(
        &self,
        token_mint: &str,
        interval_ms: i64,
        max_candles: isize,
    ) -> Result<u64> {
        let key = Self::key(token_mint, interval_ms);
        let mut conn = self.handle.get_connection().await?;

        // Remove all but the most recent max_candles
        let removed: u64 = conn.zremrangebyrank(&key, 0, -(max_candles + 1)).await?;
        Ok(removed)
    }

    /// Get candles in a time range with optional limit
    ///
    /// # Arguments
    /// * `token_mint` - The token mint address
    /// * `interval_ms` - The candle interval in milliseconds
    /// * `start_ts` - Start timestamp (inclusive)
    /// * `end_ts` - End timestamp (inclusive)
    /// * `limit` - Maximum number of candles to return (None for no limit, capped at 1000)
    #[instrument(skip(self), fields(token_mint, interval_ms, start_ts, end_ts, limit))]
    pub async fn get_candles_in_range(
        &self,
        token_mint: &str,
        interval_ms: i64,
        start_ts: i64,
        end_ts: i64,
        limit: Option<usize>,
    ) -> Result<Vec<CachedOhlcCandle>> {
        let key = Self::key(token_mint, interval_ms);
        let mut conn = self.handle.get_connection().await?;

        // Cap limit at 1000 to prevent unbounded queries
        let effective_limit = limit.map(|l| l.min(1000)).unwrap_or(1000);

        // Use raw command to support LIMIT clause
        // ZRANGEBYSCORE key min max [WITHSCORES] [LIMIT offset count]
        let raw: Vec<(String, f64)> = redis::cmd("ZRANGEBYSCORE")
            .arg(&key)
            .arg(start_ts as f64)
            .arg(end_ts as f64)
            .arg("WITHSCORES")
            .arg("LIMIT")
            .arg(0)
            .arg(effective_limit)
            .query_async(&mut conn)
            .await?;

        // Parse scores with values (WITHSCORES returns alternating value, score)
        let candles: Vec<CachedOhlcCandle> = raw
            .into_iter()
            .filter_map(|(json, _score)| serde_json::from_str(&json).ok())
            .collect();

        debug!(
            count = candles.len(),
            effective_limit, "Retrieved OHLC candles in range"
        );
        Ok(candles)
    }

    /// Subscribe to OHLC updates for a token/interval via Redis pub/sub
    pub async fn subscribe(&self, token_mint: &str, interval_ms: i64) -> Result<PubSub> {
        let channel = Self::channel_name(token_mint, interval_ms);
        let mut pubsub = self.handle.get_pubsub().await?;
        pubsub.subscribe(&channel).await?;
        debug!(channel = %channel, "Subscribed to OHLC updates");
        Ok(pubsub)
    }

    /// Get the pub/sub channel name for a token/interval
    pub fn channel_name(token_mint: &str, interval_ms: i64) -> String {
        format!(
            "{}:{token_mint}:{interval_ms}",
            cluster_scoped_prefix(PREFIX_OHLC)
        )
    }

    /// Publish candle update to WebSocket subscribers (without cache write)
    ///
    /// Use this when you want to broadcast an update without modifying the cache.
    /// Useful for re-broadcasting or batch scenarios where cache write is separate.
    #[instrument(skip(self, candle), fields(token_mint, interval_ms, bucket_ts = candle.bucket_ts))]
    pub async fn publish_update(
        &self,
        token_mint: &str,
        interval_ms: i64,
        candle: &CachedOhlcCandle,
    ) -> Result<()> {
        let channel = Self::channel_name(token_mint, interval_ms);
        let json = serde_json::to_string(candle)?;
        let mut conn = self.handle.get_connection().await?;
        let _: () = conn.publish(&channel, &json).await?;
        debug!("Published candle update");
        Ok(())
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
    use crate::constants::cluster_cache_namespace;

    use super::OhlcCache;

    #[test]
    fn parse_current_candle_key_accepts_valid_format() {
        let key = format!(
            "current_candle:{}:mint12345678901234567890123456789012:60000",
            cluster_cache_namespace()
        );
        let parsed = OhlcCache::parse_current_candle_key(&key);

        assert_eq!(
            parsed,
            Some(("mint12345678901234567890123456789012".to_string(), 60_000))
        );
    }

    #[test]
    fn parse_current_candle_key_rejects_invalid_format() {
        assert!(OhlcCache::parse_current_candle_key("ohlc:mint:60000").is_none());
        assert!(OhlcCache::parse_current_candle_key("current_candle:mint").is_none());
        assert!(OhlcCache::parse_current_candle_key("current_candle:mint:not-a-number").is_none());
        let wrong_cluster = if cluster_cache_namespace() == "mainnet" {
            "current_candle:devnet:mint:60000"
        } else {
            "current_candle:mainnet:mint:60000"
        };
        assert!(OhlcCache::parse_current_candle_key(wrong_cluster).is_none());
    }

    #[tokio::test]
    #[ignore] // Requires Redis instance
    async fn test_ohlc_cache_lifecycle() {
        // This test would verify OHLC cache storage and retrieval
    }
}
