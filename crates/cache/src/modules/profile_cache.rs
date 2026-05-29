use crate::{constants::*, RedisHandle};
use anyhow::Result;
use redis::AsyncCommands;
use uuid::Uuid;

/// User profile cache module
///
/// Manages user profile caching with:
/// - Typed profile data storage
/// - Configurable TTL (default 180s)
/// - SCAN-based invalidation (replaces blocking KEYS at distributed.rs:599)
pub struct ProfileCache {
    handle: RedisHandle,
}

impl ProfileCache {
    pub fn new(handle: RedisHandle) -> Self {
        Self { handle }
    }

    /// Cache user profile data
    ///
    /// TTL: 3 minutes (180 seconds)
    pub async fn cache_user_profile<T>(&self, user_id: Uuid, profile: &T) -> Result<()>
    where
        T: serde::Serialize,
    {
        let key = format!("{USER_PROFILE}:{user_id}");
        let serialized = serde_json::to_string(profile)?;
        let mut conn = self.handle.get_connection().await?;
        conn.set_ex::<_, _, ()>(&key, serialized, TTL_USER_PROFILE)
            .await?;
        Ok(())
    }

    /// Get cached user profile
    pub async fn get_user_profile<T>(&self, user_id: Uuid) -> Result<Option<T>>
    where
        T: for<'de> serde::Deserialize<'de>,
    {
        let key = format!("{USER_PROFILE}:{user_id}");
        let mut conn = self.handle.get_connection().await?;
        let result: Option<String> = conn.get(&key).await?;

        match result {
            Some(serialized) => {
                let profile = serde_json::from_str(&serialized)?;
                Ok(Some(profile))
            }
            None => Ok(None),
        }
    }

    /// Invalidate cached profile for a specific user
    pub async fn invalidate_for_user(&self, user_id: Uuid) -> Result<bool> {
        let key = format!("{USER_PROFILE}:{user_id}");
        let mut conn = self.handle.get_connection().await?;
        let deleted: u64 = conn.del(&key).await?;
        Ok(deleted > 0)
    }

    /// Invalidate all cached profiles using SCAN
    ///
    /// This replaces the blocking KEYS command (distributed.rs:599) with SCAN iteration.
    /// Returns the number of keys deleted.
    ///
    /// Useful for:
    /// - Cache clear operations
    /// - Mass profile updates
    /// - Testing
    pub async fn invalidate_all(&self) -> Result<u64> {
        let pattern = format!("{USER_PROFILE}:*");
        self.scan_and_delete(&pattern).await
    }

    /// SCAN-based key deletion (non-blocking)
    ///
    /// Iterates through keys matching the pattern and deletes them in batches.
    /// Uses SCAN with COUNT=100 for efficient iteration without blocking Redis.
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
                .arg(100)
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
