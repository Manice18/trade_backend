use anyhow::Result;
use redis::aio::PubSub;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::broadcast;
use uuid::Uuid;

// Re-export for convenience
pub use shared;

// Import all modules
use crate::constants::{SCAN_COUNT, USER_PROFILE};
use crate::modules::trading_cache::TradingCache;
use crate::modules::*;

#[derive(Clone)]
pub struct DistributedCacheService {
    handle: crate::RedisHandle,
    publisher: Option<broadcast::Sender<String>>,

    // Module aggregation - each module provides focused APIs
    pub rate_limit_store: Arc<RateLimitStore>,
    pub session_store: Arc<SessionStore>,
    pub job_queue: Arc<JobQueue>,
    pub profile_cache: Arc<ProfileCache>,
    pub token_cache: Arc<TokenCache>,
    pub jwt_blacklist: Arc<JwtBlacklistStore>,
}

impl DistributedCacheService {
    /// Unified constructor - creates service with all modules initialized
    pub fn from_handle(handle: crate::RedisHandle) -> Self {
        Self {
            rate_limit_store: Arc::new(RateLimitStore::new(handle.clone())),
            session_store: Arc::new(SessionStore::new(handle.clone())),
            job_queue: Arc::new(JobQueue::new(handle.clone())),
            profile_cache: Arc::new(ProfileCache::new(handle.clone())),
            token_cache: Arc::new(TokenCache::new(handle.clone())),
            jwt_blacklist: Arc::new(JwtBlacklistStore::new(handle.clone())),
            publisher: None,
            handle,
        }
    }

    pub fn with_publisher(mut self, publisher: broadcast::Sender<String>) -> Self {
        self.publisher = Some(publisher);
        self
    }

    /// Create a CacheClient instance for specialized caching needs
    ///
    /// Use this when you need direct key-value operations not covered by modules.
    /// The returned CacheClient inherits circuit breaker protection from RedisHandle.
    ///
    /// Example: SOL price caching in job processor
    pub fn create_cache_client(&self) -> crate::CacheClient {
        crate::CacheClient::from_handle(self.handle.clone())
    }

    /// Create a TradingCache instance for trading-related cache operations
    ///
    /// Provides access to OHLC candles, recent trades, token metrics, trending tokens,
    /// top traders, user PnL, and transaction idempotency tracking.
    pub fn trading_cache(&self) -> TradingCache {
        TradingCache::new(self.handle.clone())
    }

    // === UTILITY METHODS - Specialized patterns not fitting module structure ===
    // These methods use specialized patterns that don't fit into the module structure

    /// WebSocket message broadcasting via Redis pub/sub
    pub async fn broadcast_websocket_message(&self, channel: &str, message: &str) -> Result<()> {
        use redis::AsyncCommands;
        let mut conn = self.handle.get_connection().await?;
        conn.publish::<_, _, ()>(channel, message).await?;
        Ok(())
    }

    /// Subscribe to WebSocket messages via Redis pub/sub
    pub async fn subscribe_to_websocket_messages(&self, channels: Vec<String>) -> Result<PubSub> {
        let mut pubsub_handle = self.handle.manager().pubsub().await?;
        let channel_refs: Vec<String> = channels.clone();
        pubsub_handle.subscribe(&channel_refs).await?;
        Ok(pubsub_handle.into_inner())
    }

    /// Username to UUID mapping cache (temporary, should move to user module in future)
    pub async fn cache_username_to_user_id(&self, username: &str, user_id: Uuid) -> Result<()> {
        use redis::AsyncCommands;
        let username_lower = username.to_lowercase();
        let key = format!("username_to_id:{username_lower}");
        let mut conn = self.handle.get_connection().await?;
        conn.set_ex::<_, _, ()>(&key, user_id.to_string(), 1800)
            .await?;

        tracing::debug!(
            username = %username,
            user_id = %user_id,
            "Cached username→UUID mapping"
        );

        Ok(())
    }

    pub async fn get_user_id_by_username(&self, username: &str) -> Result<Option<Uuid>> {
        use redis::AsyncCommands;
        let username_lower = username.to_lowercase();
        let key = format!("username_to_id:{username_lower}");
        let mut conn = self.handle.get_connection().await?;
        let result: Option<String> = conn.get(&key).await?;

        match result {
            Some(id_str) => {
                let user_id = Uuid::parse_str(&id_str)?;
                tracing::debug!(
                    username = %username,
                    user_id = %user_id,
                    "Cache hit for username→UUID mapping"
                );
                Ok(Some(user_id))
            }
            None => {
                tracing::debug!(
                    username = %username,
                    "Cache miss for username→UUID mapping"
                );
                Ok(None)
            }
        }
    }

    pub async fn invalidate_username_cache(&self, username: &str) -> Result<()> {
        use redis::AsyncCommands;
        let username_lower = username.to_lowercase();
        let key = format!("username_to_id:{username_lower}");
        let mut conn = self.handle.get_connection().await?;
        conn.del::<_, ()>(&key).await?;

        tracing::debug!(
            username = %username,
            "Invalidated username→UUID cache"
        );

        Ok(())
    }

    /// User profile response caching (complex pagination, needs special handling)
    pub async fn cache_user_profile_response(
        &self,
        user_id: Uuid,
        tokens_cursor: &str,
        tokens_limit: i64,
        response: &serde_json::Value,
        ttl_seconds: u64,
    ) -> Result<()> {
        use redis::AsyncCommands;
        let cache_key = format!("user_profile:{user_id}:{tokens_cursor}:{tokens_limit}");

        let serialized = serde_json::to_string(response)?;
        let mut conn = self.handle.get_connection().await?;
        conn.set_ex::<_, _, ()>(&cache_key, serialized, ttl_seconds)
            .await?;

        tracing::debug!(
            cache_key = %cache_key,
            ttl = ttl_seconds,
            "Cached user profile response"
        );

        Ok(())
    }

    pub async fn get_cached_user_profile_response(
        &self,
        user_id: Uuid,
        tokens_cursor: &str,
        tokens_limit: i64,
    ) -> Result<Option<serde_json::Value>> {
        use redis::AsyncCommands;
        let cache_key = format!("user_profile:{user_id}:{tokens_cursor}:{tokens_limit}");

        let mut conn = self.handle.get_connection().await?;
        match conn.get::<_, Option<String>>(&cache_key).await? {
            Some(cached) => {
                tracing::debug!(cache_key = %cache_key, "Cache hit for user profile");
                let response: serde_json::Value = serde_json::from_str(&cached)?;
                Ok(Some(response))
            }
            None => {
                tracing::debug!(cache_key = %cache_key, "Cache miss for user profile");
                Ok(None)
            }
        }
    }

    /// Invalidate paginated user profile responses.
    pub async fn invalidate_user_profile_responses(&self, user_id: Uuid) -> Result<u64> {
        let pattern = format!("{USER_PROFILE}:{user_id}:*");
        let deleted = self.scan_and_delete(&pattern).await?;

        tracing::debug!(
            user_id = %user_id,
            pattern = %pattern,
            deleted = deleted,
            "Invalidated paginated user profile response cache"
        );

        Ok(deleted)
    }

    pub async fn increment_counter(&self, key: &str, amount: i64) -> Result<i64> {
        use redis::AsyncCommands;
        let mut conn = self.handle.get_connection().await?;
        let count: i64 = conn.incr(key, amount).await?;
        Ok(count)
    }

    pub async fn get_str(&self, key: &str) -> Result<Option<String>> {
        use redis::AsyncCommands;
        let mut conn = self.handle.get_connection().await?;
        let value: Option<String> = conn.get(key).await?;
        Ok(value)
    }

    /// Health check using RedisHandle
    pub async fn health_check(&self) -> Result<bool> {
        let mut conn = self.handle.get_connection().await?;
        let result: String = redis::cmd("PING").query_async(&mut *conn).await?;
        Ok(result == "PONG")
    }

    /// SCAN-based key deletion (non-blocking).
    async fn scan_and_delete(&self, pattern: &str) -> Result<u64> {
        use redis::AsyncCommands;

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

// Rate limiting configurations
pub struct RateLimitConfig {
    pub api_requests_per_minute: i64,
    pub websocket_connections_per_minute: i64,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            api_requests_per_minute: 100,
            websocket_connections_per_minute: 20,
        }
    }
}
