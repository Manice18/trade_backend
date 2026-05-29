use crate::constants::{
    cluster_scoped_prefix, PREFIX_TOKEN_METRICS, PREFIX_TOP_TRADERS, PREFIX_TRADE_STATS,
    PREFIX_TRENDING, PREFIX_USER_PNL, TTL_TOKEN_METRICS, TTL_TOP_TRADERS, TTL_TRENDING,
    TTL_USER_PNL,
};
use crate::RedisHandle;
use anyhow::Result;
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use tracing::{debug, instrument};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedTokenMetrics {
    pub price_sol: String,
    pub price_usd: String,
    pub vol_5m: String,
    pub vol_1h: String,
    pub vol_6h: String,
    pub vol_24h: String,
    pub pnl_5m: String,
    pub pnl_1h: String,
    pub pnl_6h: String,
    pub pnl_24h: String,
    pub holders: i64,
    pub market_cap: String,
    pub bonding_progress: String,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedTrendingToken {
    pub token_mint: String,
    pub volume_usd: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedTrader {
    pub user_address: String,
    pub pnl_sol: f64,
    pub pnl_usd: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedUserPnl {
    pub total_sol_invested: String,
    pub total_token_value: String,
    pub realized_pnl: String,
    pub unrealized_pnl: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedTradeStats {
    pub total_volume_usd: String,
    pub unique_traders: i64,
    pub total_launched_tokens: i64,
    pub updated_at: String,
}

pub struct AggregationCache {
    handle: RedisHandle,
}

impl AggregationCache {
    pub fn new(handle: RedisHandle) -> Self {
        Self { handle }
    }

    // ========== Token Metrics ==========

    fn token_metrics_key(token_mint: &str) -> String {
        format!(
            "{}:{token_mint}",
            cluster_scoped_prefix(PREFIX_TOKEN_METRICS)
        )
    }

    #[instrument(skip(self), fields(token_mint))]
    pub async fn get_token_metrics(&self, token_mint: &str) -> Result<Option<CachedTokenMetrics>> {
        let key = Self::token_metrics_key(token_mint);
        let mut conn = self.handle.get_connection().await?;

        let result: Option<String> = conn.get(&key).await?;

        match result {
            Some(json) => {
                let metrics: CachedTokenMetrics = serde_json::from_str(&json)?;
                Ok(Some(metrics))
            }
            None => Ok(None),
        }
    }

    #[instrument(skip(self, metrics), fields(token_mint))]
    pub async fn set_token_metrics(
        &self,
        token_mint: &str,
        metrics: &CachedTokenMetrics,
    ) -> Result<()> {
        let key = Self::token_metrics_key(token_mint);
        let mut conn = self.handle.get_connection().await?;

        let json = serde_json::to_string(metrics)?;
        let _: () = conn.set_ex(&key, &json, TTL_TOKEN_METRICS).await?;

        debug!("Set token metrics");
        Ok(())
    }

    // ========== Trending Tokens ==========

    fn trending_key(timeframe: &str) -> String {
        format!("{}:{timeframe}", cluster_scoped_prefix(PREFIX_TRENDING))
    }

    fn top_traders_key() -> String {
        cluster_scoped_prefix(PREFIX_TOP_TRADERS)
    }

    #[instrument(skip(self), fields(timeframe, limit))]
    pub async fn get_trending(
        &self,
        timeframe: &str,
        limit: isize,
    ) -> Result<Vec<CachedTrendingToken>> {
        let key = Self::trending_key(timeframe);
        let mut conn = self.handle.get_connection().await?;

        // ZREVRANGE to get highest volume tokens
        let raw: Vec<(String, f64)> = conn.zrevrange_withscores(&key, 0, limit - 1).await?;

        let tokens: Vec<CachedTrendingToken> = raw
            .into_iter()
            .map(|(token_mint, volume_usd)| CachedTrendingToken {
                token_mint,
                volume_usd,
            })
            .collect();

        debug!(count = tokens.len(), "Retrieved trending tokens");
        Ok(tokens)
    }

    #[instrument(skip(self), fields(timeframe, token_mint, volume_usd))]
    pub async fn update_trending(
        &self,
        timeframe: &str,
        token_mint: &str,
        volume_usd: f64,
    ) -> Result<()> {
        let key = Self::trending_key(timeframe);
        let mut conn = self.handle.get_connection().await?;

        let _: () = redis::pipe()
            .zadd(&key, token_mint, volume_usd)
            .expire(&key, TTL_TRENDING as i64)
            .query_async(&mut conn)
            .await?;

        debug!("Updated trending");
        Ok(())
    }

    /// Batch update trending (more efficient)
    pub async fn batch_update_trending(
        &self,
        timeframe: &str,
        updates: &[(String, f64)], // (token_mint, volume_usd)
    ) -> Result<()> {
        let key = Self::trending_key(timeframe);
        let mut conn = self.handle.get_connection().await?;

        let mut pipe = redis::pipe();
        for (token_mint, volume_usd) in updates {
            pipe.zadd(&key, token_mint.as_str(), *volume_usd);
        }
        pipe.expire(&key, TTL_TRENDING as i64);

        let _: () = pipe.query_async(&mut conn).await?;
        Ok(())
    }

    // ========== Top Traders ==========

    #[instrument(skip(self), fields(limit))]
    pub async fn get_top_traders(&self, limit: isize) -> Result<Vec<CachedTrader>> {
        let mut conn = self.handle.get_connection().await?;

        // ZREVRANGE to get highest PnL traders
        let raw: Vec<(String, f64)> = conn
            .zrevrange_withscores(Self::top_traders_key(), 0, limit - 1)
            .await?;

        // We need to fetch full trader data (includes pnl_usd)
        let mut traders = Vec::with_capacity(raw.len());
        for (data, pnl_sol) in raw {
            // Data might be JSON or just address
            if let Ok(trader) = serde_json::from_str::<CachedTrader>(&data) {
                traders.push(trader);
            } else {
                // Fallback: data is just the address
                traders.push(CachedTrader {
                    user_address: data,
                    pnl_sol,
                    pnl_usd: 0.0, // Will be enriched at API layer
                });
            }
        }

        debug!(count = traders.len(), "Retrieved top traders");
        Ok(traders)
    }

    pub async fn update_top_trader(&self, trader: &CachedTrader) -> Result<()> {
        let mut conn = self.handle.get_connection().await?;

        let json = serde_json::to_string(trader)?;
        let key = Self::top_traders_key();
        let _: () = redis::pipe()
            .zadd(&key, &json, trader.pnl_sol)
            .expire(&key, TTL_TOP_TRADERS as i64)
            .query_async(&mut conn)
            .await?;

        Ok(())
    }

    /// Batch update top traders
    pub async fn batch_update_top_traders(&self, traders: &[CachedTrader]) -> Result<()> {
        let mut conn = self.handle.get_connection().await?;
        let key = Self::top_traders_key();

        let mut pipe = redis::pipe();
        for trader in traders {
            let json = serde_json::to_string(trader)?;
            pipe.zadd(&key, &json, trader.pnl_sol);
        }
        pipe.expire(&key, TTL_TOP_TRADERS as i64);

        let _: () = pipe.query_async(&mut conn).await?;
        Ok(())
    }

    // ========== User PnL ==========

    fn user_pnl_key(user_address: &str) -> String {
        format!("{}:{user_address}", cluster_scoped_prefix(PREFIX_USER_PNL))
    }

    pub async fn get_user_pnl(&self, user_address: &str) -> Result<Option<CachedUserPnl>> {
        let key = Self::user_pnl_key(user_address);
        let mut conn = self.handle.get_connection().await?;

        let result: Option<String> = conn.get(&key).await?;

        match result {
            Some(json) => {
                let pnl: CachedUserPnl = serde_json::from_str(&json)?;
                Ok(Some(pnl))
            }
            None => Ok(None),
        }
    }

    pub async fn set_user_pnl(&self, user_address: &str, pnl: &CachedUserPnl) -> Result<()> {
        let key = Self::user_pnl_key(user_address);
        let mut conn = self.handle.get_connection().await?;

        let json = serde_json::to_string(pnl)?;
        let _: () = conn.set_ex(&key, &json, TTL_USER_PNL).await?;

        Ok(())
    }

    // ========== Trade Stats (Launchpad) ==========

    fn trade_stats_key(timeframe: &str) -> String {
        format!("{}:{timeframe}", cluster_scoped_prefix(PREFIX_TRADE_STATS))
    }

    pub async fn get_trade_stats(&self, timeframe: &str) -> Result<Option<CachedTradeStats>> {
        let key = Self::trade_stats_key(timeframe);
        let mut conn = self.handle.get_connection().await?;

        let result: Option<String> = conn.get(&key).await?;

        match result {
            Some(json) => {
                let stats: CachedTradeStats = serde_json::from_str(&json)?;
                Ok(Some(stats))
            }
            None => Ok(None),
        }
    }

    pub async fn set_trade_stats(
        &self,
        timeframe: &str,
        stats: &CachedTradeStats,
        ttl_seconds: u64,
    ) -> Result<()> {
        let key = Self::trade_stats_key(timeframe);
        let mut conn = self.handle.get_connection().await?;

        let json = serde_json::to_string(stats)?;
        let _: () = conn.set_ex(&key, &json, ttl_seconds).await?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    #[ignore] // Requires Redis instance
    async fn test_aggregation_cache_lifecycle() {
        // This test would verify aggregation cache storage and retrieval
    }
}
