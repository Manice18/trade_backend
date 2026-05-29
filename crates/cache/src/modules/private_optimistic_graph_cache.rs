use crate::RedisHandle;
use anyhow::Result;
use redis::aio::PubSub;
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use tracing::debug;

const PREFIX_PRIVATE_OPTIMISTIC_GRAPH: &str = "private_optimistic_graph";
const PREFIX_PRIVATE_OPTIMISTIC_USER_TOKEN: &str = "private_optimistic_user_token";
const PREFIX_PRIVATE_OPTIMISTIC_ORDER: &str = "private_optimistic_order";
const PREFIX_PRIVATE_OPTIMISTIC_TRADE_CHANNEL: &str = "private_optimistic_trade_channel";
const PREFIX_PRIVATE_OPTIMISTIC_OHLC_CHANNEL: &str = "private_optimistic_ohlc_channel";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrivateOptimisticOverlayState {
    Prepared,
    Sending,
    Submitted,
    Pending,
    Confirmed,
    RolledBack,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrivateOptimisticGraphOverlay {
    pub overlay_id: String,
    pub order_id: Option<String>,
    pub user_id: String,
    pub token_mint: String,
    pub side: String,
    pub price: String,
    pub amount_sol: String,
    pub amount_token: String,
    pub signature: Option<String>,
    pub state: PrivateOptimisticOverlayState,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub expires_at_ms: i64,
}

#[derive(Clone)]
pub struct PrivateOptimisticGraphCache {
    handle: RedisHandle,
}

impl PrivateOptimisticGraphCache {
    pub fn new(handle: RedisHandle) -> Self {
        Self { handle }
    }

    fn overlay_key(overlay_id: &str) -> String {
        format!("{PREFIX_PRIVATE_OPTIMISTIC_GRAPH}:{overlay_id}")
    }

    fn user_token_key(user_id: &str, token_mint: &str) -> String {
        format!("{PREFIX_PRIVATE_OPTIMISTIC_USER_TOKEN}:{user_id}:{token_mint}")
    }

    fn order_key(order_id: &str) -> String {
        format!("{PREFIX_PRIVATE_OPTIMISTIC_ORDER}:{order_id}")
    }

    pub fn trade_channel_name(user_id: &str, token_mint: &str) -> String {
        format!("{PREFIX_PRIVATE_OPTIMISTIC_TRADE_CHANNEL}:{user_id}:{token_mint}")
    }

    pub fn ohlc_channel_name(user_id: &str, token_mint: &str, interval_ms: i64) -> String {
        format!("{PREFIX_PRIVATE_OPTIMISTIC_OHLC_CHANNEL}:{user_id}:{token_mint}:{interval_ms}")
    }

    pub async fn store_overlay(
        &self,
        overlay: &PrivateOptimisticGraphOverlay,
        ttl_seconds: u64,
    ) -> Result<()> {
        let overlay_key = Self::overlay_key(&overlay.overlay_id);
        let user_token_key = Self::user_token_key(&overlay.user_id, &overlay.token_mint);
        let ttl = ttl_seconds.max(1) as i64;
        let mut conn = self.handle.get_connection().await?;
        let json = serde_json::to_string(overlay)?;

        let mut pipe = redis::pipe();
        pipe.cmd("SET")
            .arg(&overlay_key)
            .arg(json)
            .arg("EX")
            .arg(ttl)
            .ignore()
            .cmd("ZADD")
            .arg(&user_token_key)
            .arg(overlay.updated_at_ms)
            .arg(&overlay.overlay_id)
            .ignore()
            .cmd("EXPIRE")
            .arg(&user_token_key)
            .arg(ttl.max(60))
            .ignore();

        if let Some(order_id) = overlay.order_id.as_deref() {
            pipe.cmd("SET")
                .arg(Self::order_key(order_id))
                .arg(&overlay.overlay_id)
                .arg("EX")
                .arg(ttl)
                .ignore();
        }

        let _: () = pipe.query_async(&mut conn).await?;
        Ok(())
    }

    pub async fn get_overlay(
        &self,
        overlay_id: &str,
    ) -> Result<Option<PrivateOptimisticGraphOverlay>> {
        let key = Self::overlay_key(overlay_id);
        let mut conn = self.handle.get_connection().await?;
        let value: Option<String> = conn.get(key).await?;
        Ok(value.and_then(|json| serde_json::from_str(&json).ok()))
    }

    pub async fn get_overlay_by_order(
        &self,
        order_id: &str,
    ) -> Result<Option<PrivateOptimisticGraphOverlay>> {
        let mut conn = self.handle.get_connection().await?;
        let overlay_id: Option<String> = conn.get(Self::order_key(order_id)).await?;
        drop(conn);
        match overlay_id {
            Some(id) => self.get_overlay(&id).await,
            None => Ok(None),
        }
    }

    pub async fn remove_overlay(
        &self,
        overlay_id: &str,
        user_id: &str,
        token_mint: &str,
        order_id: Option<&str>,
    ) -> Result<()> {
        let overlay_key = Self::overlay_key(overlay_id);
        let user_token_key = Self::user_token_key(user_id, token_mint);
        let mut conn = self.handle.get_connection().await?;
        let mut pipe = redis::pipe();
        pipe.del(&overlay_key).zrem(&user_token_key, overlay_id);
        if let Some(order_id) = order_id {
            pipe.del(Self::order_key(order_id));
        }
        let _: () = pipe.query_async(&mut conn).await?;
        Ok(())
    }

    pub async fn list_active_by_user_token(
        &self,
        user_id: &str,
        token_mint: &str,
        limit: isize,
    ) -> Result<Vec<PrivateOptimisticGraphOverlay>> {
        let user_token_key = Self::user_token_key(user_id, token_mint);
        let mut conn = self.handle.get_connection().await?;
        let overlay_ids: Vec<String> = conn.zrevrange(&user_token_key, 0, limit - 1).await?;
        drop(conn);

        let mut overlays = Vec::with_capacity(overlay_ids.len());
        let mut stale_ids = Vec::new();
        for overlay_id in overlay_ids {
            match self.get_overlay(&overlay_id).await? {
                Some(overlay) => overlays.push(overlay),
                None => stale_ids.push(overlay_id),
            }
        }

        if !stale_ids.is_empty() {
            let mut conn = self.handle.get_connection().await?;
            let _: () = conn.zrem(&user_token_key, stale_ids).await?;
        }

        Ok(overlays)
    }

    pub async fn publish_trade_update<T: Serialize>(
        &self,
        user_id: &str,
        token_mint: &str,
        payload: &T,
    ) -> Result<()> {
        let channel = Self::trade_channel_name(user_id, token_mint);
        let json = serde_json::to_string(payload)?;
        let mut conn = self.handle.get_connection().await?;
        let _: () = conn.publish(&channel, &json).await?;
        debug!(channel = %channel, "Published private optimistic trade update");
        Ok(())
    }

    pub async fn publish_ohlc_update<T: Serialize>(
        &self,
        user_id: &str,
        token_mint: &str,
        interval_ms: i64,
        payload: &T,
    ) -> Result<()> {
        let channel = Self::ohlc_channel_name(user_id, token_mint, interval_ms);
        let json = serde_json::to_string(payload)?;
        let mut conn = self.handle.get_connection().await?;
        let _: () = conn.publish(&channel, &json).await?;
        debug!(channel = %channel, interval_ms, "Published private optimistic OHLC update");
        Ok(())
    }

    pub async fn subscribe_trade(&self, user_id: &str, token_mint: &str) -> Result<PubSub> {
        let channel = Self::trade_channel_name(user_id, token_mint);
        let mut pubsub = self.handle.get_pubsub().await?;
        pubsub.subscribe(&channel).await?;
        Ok(pubsub)
    }

    pub async fn subscribe_ohlc(
        &self,
        user_id: &str,
        token_mint: &str,
        interval_ms: i64,
    ) -> Result<PubSub> {
        let channel = Self::ohlc_channel_name(user_id, token_mint, interval_ms);
        let mut pubsub = self.handle.get_pubsub().await?;
        pubsub.subscribe(&channel).await?;
        Ok(pubsub)
    }
}
