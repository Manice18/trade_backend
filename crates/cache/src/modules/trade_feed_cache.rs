use crate::constants::{cluster_scoped_prefix, PREFIX_TRADES, TTL_RECENT_TRADES};
use crate::RedisHandle;
use anyhow::Result;
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use tracing::{debug, instrument};

const MAX_TRADES_PER_TOKEN: isize = 100;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedTrade {
    /// Frontend-generated order ID for correlation (optional for backward compat)
    #[serde(default)]
    pub order_id: Option<String>,
    pub transaction_hash: String,
    pub transaction_type: String, // "buy" or "sell"
    /// Trade status: "pending" | "confirmed" | "failed"
    #[serde(default = "default_status")]
    pub status: String,
    pub price_sol: String,
    pub amount_sol: String,
    pub amount_token: String,
    pub user_address: String,
    pub timestamp_ms: i64,
}

fn default_status() -> String {
    "confirmed".to_string()
}

pub struct TradeFeedCache {
    handle: RedisHandle,
}

impl TradeFeedCache {
    pub fn new(handle: RedisHandle) -> Self {
        Self { handle }
    }

    fn key(token_mint: &str) -> String {
        format!("{}:{token_mint}", cluster_scoped_prefix(PREFIX_TRADES))
    }

    /// Get recent trades for a token
    #[instrument(skip(self), fields(token_mint, limit))]
    pub async fn get_recent_trades(
        &self,
        token_mint: &str,
        limit: isize,
    ) -> Result<Vec<CachedTrade>> {
        let key = Self::key(token_mint);
        let mut conn = self.handle.get_connection().await?;

        let raw: Vec<String> = conn.lrange(&key, 0, limit - 1).await?;

        let trades: Vec<CachedTrade> = raw
            .into_iter()
            .filter_map(|json| serde_json::from_str(&json).ok())
            .collect();

        debug!(count = trades.len(), "Retrieved recent trades");
        Ok(trades)
    }

    /// Push a new trade (LPUSH + LTRIM to cap at MAX_TRADES_PER_TOKEN)
    #[instrument(skip(self, trade), fields(token_mint, tx_hash = %trade.transaction_hash))]
    pub async fn push_trade(&self, token_mint: &str, trade: &CachedTrade) -> Result<()> {
        let key = Self::key(token_mint);
        let mut conn = self.handle.get_connection().await?;

        let json = serde_json::to_string(trade)?;

        let _: () = redis::pipe()
            .lpush(&key, &json)
            .ltrim(&key, 0, MAX_TRADES_PER_TOKEN - 1)
            .expire(&key, TTL_RECENT_TRADES as i64)
            .query_async(&mut conn)
            .await?;

        debug!("Pushed trade to feed");
        Ok(())
    }

    /// Get trade count for a token
    pub async fn get_trade_count(&self, token_mint: &str) -> Result<i64> {
        let key = Self::key(token_mint);
        let mut conn = self.handle.get_connection().await?;
        let count: i64 = conn.llen(&key).await?;
        Ok(count)
    }

    /// Publish trade for real-time WebSocket subscribers
    pub async fn publish_trade(&self, token_mint: &str, trade: &CachedTrade) -> Result<()> {
        let mut conn = self.handle.get_connection().await?;
        let channel = Self::channel_name(token_mint);
        let json = serde_json::to_string(trade)?;
        let _: () = conn.publish(&channel, &json).await?;
        Ok(())
    }

    /// Subscribe to trade updates for a token via Redis pub/sub
    pub async fn subscribe(&self, token_mint: &str) -> Result<redis::aio::PubSub> {
        let channel = Self::channel_name(token_mint);
        let mut pubsub = self.handle.get_pubsub().await?;
        pubsub.subscribe(&channel).await?;
        debug!(channel = %channel, "Subscribed to trade updates");
        Ok(pubsub)
    }

    /// Get the pub/sub channel name for a token
    pub fn channel_name(token_mint: &str) -> String {
        format!("{}:{token_mint}", cluster_scoped_prefix(PREFIX_TRADES))
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    #[ignore] // Requires Redis instance
    async fn test_trade_feed_cache_lifecycle() {
        // This test would verify trade feed storage and retrieval
    }
}
