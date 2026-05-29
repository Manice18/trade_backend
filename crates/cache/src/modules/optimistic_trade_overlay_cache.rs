use crate::constants::{
    PREFIX_OPTIMISTIC_OHLC_CHANNEL, PREFIX_OPTIMISTIC_TRADE_CHANNEL, PREFIX_OPTIMISTIC_TRADE_ORDER,
    PREFIX_OPTIMISTIC_TRADE_TOKEN, PREFIX_OPTIMISTIC_TRADE_TOMBSTONE,
};
use crate::modules::trade_feed_cache::CachedTrade;
use crate::RedisHandle;
use anyhow::Result;
use redis::aio::PubSub;
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use tracing::debug;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OptimisticTradeLifecycleState {
    Pending,
    AwaitingCanonical,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OptimisticTradeOverlay {
    pub order_id: String,
    pub token_mint: String,
    pub side: String,
    pub price: String,
    pub amount_sol: String,
    pub amount_token: String,
    pub user_address: String,
    pub timestamp_ms: i64,
    pub signature: String,
    pub state: OptimisticTradeLifecycleState,
}

impl OptimisticTradeOverlay {
    pub fn as_cached_trade(&self) -> CachedTrade {
        CachedTrade {
            order_id: Some(self.order_id.clone()),
            transaction_hash: self.signature.clone(),
            transaction_type: self.side.clone(),
            status: "pending".to_string(),
            price_sol: self.price.clone(),
            amount_sol: self.amount_sol.clone(),
            amount_token: self.amount_token.clone(),
            user_address: self.user_address.clone(),
            timestamp_ms: self.timestamp_ms,
        }
    }
}

#[derive(Clone)]
pub struct OptimisticTradeOverlayCache {
    handle: RedisHandle,
}

impl OptimisticTradeOverlayCache {
    pub fn new(handle: RedisHandle) -> Self {
        Self { handle }
    }

    fn order_key(order_id: &str) -> String {
        format!("{PREFIX_OPTIMISTIC_TRADE_ORDER}:{order_id}")
    }

    fn token_key(token_mint: &str) -> String {
        format!("{PREFIX_OPTIMISTIC_TRADE_TOKEN}:{token_mint}")
    }

    fn tombstone_key(order_id: &str) -> String {
        format!("{PREFIX_OPTIMISTIC_TRADE_TOMBSTONE}:{order_id}")
    }

    pub fn trade_channel_name(token_mint: &str) -> String {
        format!("{PREFIX_OPTIMISTIC_TRADE_CHANNEL}:{token_mint}")
    }

    pub fn ohlc_channel_name(token_mint: &str, interval_ms: i64) -> String {
        format!("{PREFIX_OPTIMISTIC_OHLC_CHANNEL}:{token_mint}:{interval_ms}")
    }

    async fn store_overlay(
        &self,
        overlay: &OptimisticTradeOverlay,
        ttl_seconds: u64,
    ) -> Result<()> {
        let key = Self::order_key(&overlay.order_id);
        let token_key = Self::token_key(&overlay.token_mint);
        let mut conn = self.handle.get_connection().await?;
        let json = serde_json::to_string(overlay)?;
        let ttl = ttl_seconds.max(1) as i64;
        let _: () = redis::pipe()
            .cmd("SET")
            .arg(&key)
            .arg(json)
            .arg("EX")
            .arg(ttl)
            .ignore()
            .cmd("ZADD")
            .arg(&token_key)
            .arg(overlay.timestamp_ms)
            .arg(&overlay.order_id)
            .ignore()
            .cmd("EXPIRE")
            .arg(&token_key)
            .arg(ttl.max(60))
            .ignore()
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    async fn remove_overlay(&self, overlay: &OptimisticTradeOverlay) -> Result<()> {
        let key = Self::order_key(&overlay.order_id);
        let token_key = Self::token_key(&overlay.token_mint);
        let mut conn = self.handle.get_connection().await?;
        let _: () = redis::pipe()
            .del(&key)
            .zrem(&token_key, &overlay.order_id)
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    pub async fn write_tombstone(&self, order_id: &str, ttl_seconds: u64) -> Result<()> {
        let key = Self::tombstone_key(order_id);
        let mut conn = self.handle.get_connection().await?;
        let _: () = conn.set_ex(key, "1", ttl_seconds.max(1)).await?;
        Ok(())
    }

    pub async fn tombstone_exists(&self, order_id: &str) -> Result<bool> {
        let key = Self::tombstone_key(order_id);
        let mut conn = self.handle.get_connection().await?;
        let exists: bool = conn.exists(key).await?;
        Ok(exists)
    }

    pub async fn upsert_pending(
        &self,
        overlay: &OptimisticTradeOverlay,
        ttl_seconds: u64,
    ) -> Result<bool> {
        if self.tombstone_exists(&overlay.order_id).await? {
            return Ok(false);
        }

        if let Some(existing) = self.get_order(&overlay.order_id).await? {
            if existing.state == OptimisticTradeLifecycleState::AwaitingCanonical {
                return Ok(false);
            }
        }

        self.store_overlay(overlay, ttl_seconds).await?;
        Ok(true)
    }

    pub async fn get_order(&self, order_id: &str) -> Result<Option<OptimisticTradeOverlay>> {
        let key = Self::order_key(order_id);
        let mut conn = self.handle.get_connection().await?;
        let value: Option<String> = conn.get(key).await?;
        Ok(value.and_then(|json| serde_json::from_str(&json).ok()))
    }

    pub async fn mark_awaiting_canonical(
        &self,
        order_id: &str,
        ttl_seconds: u64,
    ) -> Result<Option<OptimisticTradeOverlay>> {
        match self.get_order(order_id).await? {
            Some(mut overlay) => {
                overlay.state = OptimisticTradeLifecycleState::AwaitingCanonical;
                self.store_overlay(&overlay, ttl_seconds).await?;
                Ok(Some(overlay))
            }
            None => {
                self.write_tombstone(order_id, ttl_seconds).await?;
                Ok(None)
            }
        }
    }

    pub async fn fail_order(
        &self,
        order_id: &str,
        tombstone_ttl_seconds: u64,
    ) -> Result<Option<OptimisticTradeOverlay>> {
        let overlay = self.get_order(order_id).await?;
        if let Some(ref overlay) = overlay {
            self.remove_overlay(overlay).await?;
        }
        self.write_tombstone(order_id, tombstone_ttl_seconds)
            .await?;
        Ok(overlay)
    }

    pub async fn clear_on_canonical(
        &self,
        order_id: &str,
        tombstone_ttl_seconds: u64,
    ) -> Result<Option<OptimisticTradeOverlay>> {
        let overlay = self.get_order(order_id).await?;
        if let Some(ref overlay) = overlay {
            self.remove_overlay(overlay).await?;
        }
        self.write_tombstone(order_id, tombstone_ttl_seconds)
            .await?;
        Ok(overlay)
    }

    pub async fn list_active_by_token(
        &self,
        token_mint: &str,
        limit: isize,
    ) -> Result<Vec<OptimisticTradeOverlay>> {
        let token_key = Self::token_key(token_mint);
        let mut conn = self.handle.get_connection().await?;
        let order_ids: Vec<String> = conn.zrevrange(&token_key, 0, limit - 1).await?;
        drop(conn);

        let mut overlays = Vec::with_capacity(order_ids.len());
        let mut stale_ids = Vec::new();
        for order_id in order_ids {
            match self.get_order(&order_id).await? {
                Some(overlay) => overlays.push(overlay),
                None => stale_ids.push(order_id),
            }
        }

        if !stale_ids.is_empty() {
            let mut conn = self.handle.get_connection().await?;
            let _: () = conn.zrem(&token_key, stale_ids).await?;
        }

        Ok(overlays)
    }

    pub async fn publish_trade_update(&self, token_mint: &str, trade: &CachedTrade) -> Result<()> {
        let channel = Self::trade_channel_name(token_mint);
        let json = serde_json::to_string(trade)?;
        let mut conn = self.handle.get_connection().await?;
        let _: () = conn.publish(&channel, &json).await?;
        debug!(channel = %channel, "Published optimistic trade update");
        Ok(())
    }

    pub async fn publish_ohlc_update<T: Serialize>(
        &self,
        token_mint: &str,
        interval_ms: i64,
        payload: &T,
    ) -> Result<()> {
        let channel = Self::ohlc_channel_name(token_mint, interval_ms);
        let json = serde_json::to_string(payload)?;
        let mut conn = self.handle.get_connection().await?;
        let _: () = conn.publish(&channel, &json).await?;
        debug!(channel = %channel, interval_ms, "Published optimistic OHLC update");
        Ok(())
    }

    pub async fn subscribe_trade(&self, token_mint: &str) -> Result<PubSub> {
        let channel = Self::trade_channel_name(token_mint);
        let mut pubsub = self.handle.get_pubsub().await?;
        pubsub.subscribe(&channel).await?;
        Ok(pubsub)
    }

    pub async fn subscribe_ohlc(&self, token_mint: &str, interval_ms: i64) -> Result<PubSub> {
        let channel = Self::ohlc_channel_name(token_mint, interval_ms);
        let mut pubsub = self.handle.get_pubsub().await?;
        pubsub.subscribe(&channel).await?;
        Ok(pubsub)
    }
}
