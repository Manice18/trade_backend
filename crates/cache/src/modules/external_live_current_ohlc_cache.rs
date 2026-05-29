use crate::constants::{
    cluster_scoped_prefix, PREFIX_EXTERNAL_LIVE_CURRENT_CANDLE_V1,
    PREFIX_EXTERNAL_LIVE_OHLC_CHANNEL,
};
use crate::modules::ohlc_cache::CachedOhlcCandle;
use crate::RedisHandle;
use anyhow::Result;
use redis::AsyncCommands;
use tracing::instrument;

#[derive(Clone)]
pub struct ExternalLiveCurrentOhlcCache {
    handle: RedisHandle,
}

impl ExternalLiveCurrentOhlcCache {
    pub fn new(handle: RedisHandle) -> Self {
        Self { handle }
    }

    fn current_candle_key(token_mint: &str, interval_ms: i64) -> String {
        format!(
            "{}:{token_mint}:{interval_ms}",
            cluster_scoped_prefix(PREFIX_EXTERNAL_LIVE_CURRENT_CANDLE_V1)
        )
    }

    pub fn channel_name(token_mint: &str, interval_ms: i64) -> String {
        format!(
            "{}:{token_mint}:{interval_ms}",
            cluster_scoped_prefix(PREFIX_EXTERNAL_LIVE_OHLC_CHANNEL)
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
        let channel = Self::channel_name(token_mint, interval_ms);
        let json = serde_json::to_string(candle)?;
        let ttl_seconds = (interval_ms * 2 / 1000).max(60);
        let mut conn = self.handle.get_connection().await?;
        let _: () = redis::pipe()
            .set(&key, &json)
            .expire(&key, ttl_seconds)
            .publish(&channel, &json)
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
        let key = Self::current_candle_key(token_mint, interval_ms);
        let mut conn = self.handle.get_connection().await?;
        let _: () = conn.del(&key).await?;
        Ok(())
    }
}
