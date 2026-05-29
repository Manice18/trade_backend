use crate::constants::{
    cluster_scoped_prefix, PREFIX_EXTERNAL_CURRENT_CANDLE_V2, PREFIX_EXTERNAL_OHLC_V2, PREFIX_OHLC,
    TTL_OHLC_CANDLE,
};
use crate::modules::ohlc_cache::CachedOhlcCandle;
use crate::RedisHandle;
use anyhow::Result;
use redis::AsyncCommands;
use tracing::{debug, instrument};

#[derive(Clone)]
pub struct ExternalOhlcCache {
    handle: RedisHandle,
}

impl ExternalOhlcCache {
    pub fn new(handle: RedisHandle) -> Self {
        Self { handle }
    }

    fn key(token_mint: &str, interval_ms: i64) -> String {
        format!(
            "{}:{token_mint}:{interval_ms}",
            cluster_scoped_prefix(PREFIX_EXTERNAL_OHLC_V2)
        )
    }

    fn current_candle_key(token_mint: &str, interval_ms: i64) -> String {
        format!(
            "{}:{token_mint}:{interval_ms}",
            cluster_scoped_prefix(PREFIX_EXTERNAL_CURRENT_CANDLE_V2)
        )
    }

    pub fn channel_name(token_mint: &str, interval_ms: i64) -> String {
        format!(
            "{}:{token_mint}:{interval_ms}",
            cluster_scoped_prefix(PREFIX_OHLC)
        )
    }

    #[instrument(skip(self, candle), fields(token_mint, interval_ms, bucket_ts = candle.bucket_ts))]
    pub async fn set_current_candle(
        &self,
        token_mint: &str,
        interval_ms: i64,
        candle: &CachedOhlcCandle,
    ) -> Result<()> {
        let key = Self::current_candle_key(token_mint, interval_ms);
        let json = serde_json::to_string(candle)?;
        let ttl_seconds = (interval_ms * 2 / 1000).max(60);
        let mut conn = self.handle.get_connection().await?;
        let _: () = redis::pipe()
            .set(&key, &json)
            .expire(&key, ttl_seconds)
            .publish(Self::channel_name(token_mint, interval_ms), &json)
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    pub async fn get_current_candle(
        &self,
        token_mint: &str,
        interval_ms: i64,
    ) -> Result<Option<CachedOhlcCandle>> {
        let key = Self::current_candle_key(token_mint, interval_ms);
        let mut conn = self.handle.get_connection().await?;
        let json: Option<String> = conn.get(&key).await?;
        match json {
            Some(value) => Ok(serde_json::from_str(&value).ok()),
            None => Ok(None),
        }
    }

    pub async fn delete_interval(&self, token_mint: &str, interval_ms: i64) -> Result<()> {
        let history_key = Self::key(token_mint, interval_ms);
        let current_key = Self::current_candle_key(token_mint, interval_ms);
        let mut conn = self.handle.get_connection().await?;
        let _: () = redis::pipe()
            .del(&history_key)
            .del(&current_key)
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    pub async fn set_history(
        &self,
        token_mint: &str,
        interval_ms: i64,
        candles: &[CachedOhlcCandle],
    ) -> Result<()> {
        let key = Self::key(token_mint, interval_ms);
        let mut conn = self.handle.get_connection().await?;
        let mut pipe = redis::pipe();
        pipe.del(&key);
        for candle in candles {
            let json = serde_json::to_string(candle)?;
            pipe.zadd(&key, json, candle.bucket_ts as f64);
        }
        pipe.expire(&key, TTL_OHLC_CANDLE as i64);
        let _: () = pipe.query_async(&mut conn).await?;
        debug!(
            count = candles.len(),
            token_mint, interval_ms, "Seeded external OHLC history"
        );
        Ok(())
    }

    #[instrument(skip(self, candle), fields(token_mint, interval_ms, bucket_ts = candle.bucket_ts))]
    pub async fn upsert_history_candle(
        &self,
        token_mint: &str,
        interval_ms: i64,
        candle: &CachedOhlcCandle,
    ) -> Result<()> {
        let key = Self::key(token_mint, interval_ms);
        let json = serde_json::to_string(candle)?;
        let score = candle.bucket_ts as f64;
        let mut conn = self.handle.get_connection().await?;
        let _: () = redis::pipe()
            .zrembyscore(&key, score, score)
            .zadd(&key, &json, score)
            .expire(&key, TTL_OHLC_CANDLE as i64)
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    pub async fn get_candles(
        &self,
        token_mint: &str,
        interval_ms: i64,
        limit: isize,
    ) -> Result<Vec<CachedOhlcCandle>> {
        let key = Self::key(token_mint, interval_ms);
        let mut conn = self.handle.get_connection().await?;
        let raw: Vec<(String, f64)> = conn.zrevrange_withscores(&key, 0, limit - 1).await?;
        Ok(raw
            .into_iter()
            .filter_map(|(json, _)| serde_json::from_str(&json).ok())
            .collect())
    }
}
