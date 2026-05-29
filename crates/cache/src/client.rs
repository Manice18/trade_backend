use anyhow::Result;
use deadpool_redis::Connection;
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use std::time::Duration;

pub struct CacheClient {
    handle: crate::RedisHandle,
}

impl CacheClient {
    /// Create CacheClient from RedisHandle (unified mode - circuit breaker enabled)
    pub fn from_handle(handle: crate::RedisHandle) -> Self {
        Self { handle }
    }

    pub async fn get_connection(&self) -> Result<Connection> {
        self.handle.get_connection().await
    }

    pub async fn set<T>(&self, key: &str, value: &T, ttl: Duration) -> Result<()>
    where
        T: Serialize,
    {
        let mut conn = self.get_connection().await?;
        let serialized = serde_json::to_string(value)?;

        redis::cmd("SETEX")
            .arg(key)
            .arg(ttl.as_secs())
            .arg(serialized)
            .query_async::<()>(&mut conn)
            .await?;

        Ok(())
    }

    pub async fn get<T>(&self, key: &str) -> Result<Option<T>>
    where
        T: for<'de> Deserialize<'de>,
    {
        let mut conn = self.get_connection().await?;

        let result: Option<String> = redis::cmd("GET").arg(key).query_async(&mut conn).await?;

        match result {
            Some(serialized) => {
                let value = serde_json::from_str(&serialized)?;
                Ok(Some(value))
            }
            None => Ok(None),
        }
    }

    pub async fn delete(&self, key: &str) -> Result<bool> {
        let mut conn = self.get_connection().await?;

        let result: u32 = redis::cmd("DEL").arg(key).query_async(&mut conn).await?;

        Ok(result > 0)
    }

    pub async fn scan_delete(&self, pattern: &str, count: u64) -> Result<u64> {
        let mut conn = self.get_connection().await?;
        let mut cursor = 0u64;
        let mut deleted = 0u64;

        loop {
            let (new_cursor, keys): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(pattern)
                .arg("COUNT")
                .arg(count.max(1))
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

    /// Set a key only if it does not exist (SETNX with TTL).
    /// Returns true if the key was set, false if it already existed.
    /// Uses SET NX EX pattern for atomic lock acquisition.
    pub async fn set_nx(&self, key: &str, value: &str, ttl: Duration) -> Result<bool> {
        let mut conn = self.get_connection().await?;

        // SET key value NX EX seconds - atomic setnx with expiry
        let result: Option<String> = redis::cmd("SET")
            .arg(key)
            .arg(value)
            .arg("NX")
            .arg("EX")
            .arg(ttl.as_secs())
            .query_async(&mut conn)
            .await?;

        // SET with NX returns "OK" if set, nil if key exists
        Ok(result.is_some())
    }

    pub async fn exists(&self, key: &str) -> Result<bool> {
        let mut conn = self.get_connection().await?;

        let result: u32 = redis::cmd("EXISTS").arg(key).query_async(&mut conn).await?;

        Ok(result > 0)
    }

    pub async fn increment(&self, key: &str, amount: i64) -> Result<i64> {
        let mut conn = self.get_connection().await?;

        let result: i64 = redis::cmd("INCRBY")
            .arg(key)
            .arg(amount)
            .query_async(&mut conn)
            .await?;

        Ok(result)
    }

    // Rate limiting support
    pub async fn rate_limit_check(
        &self,
        key: &str,
        limit: i64,
        window_seconds: u64,
    ) -> Result<bool> {
        let mut conn = self.get_connection().await?;
        let count: i64 = conn.incr(key, 1).await?;

        if count == 1 {
            conn.expire::<_, ()>(key, window_seconds as i64).await?;
        }

        Ok(count <= limit)
    }

    // Pub/Sub support
    pub async fn publish(&self, channel: &str, message: &str) -> Result<()> {
        let mut conn = self.get_connection().await?;
        conn.publish::<_, _, ()>(channel, message).await?;
        Ok(())
    }

    pub async fn subscribe(&self, channels: Vec<String>) -> Result<()> {
        // Note: Simplified version - full pub/sub requires separate connection
        tracing::info!("Would subscribe to channels: {:?}", channels);
        Ok(())
    }

    // Hash operations for complex data
    pub async fn hset<T>(&self, key: &str, field: &str, value: &T) -> Result<()>
    where
        T: Serialize,
    {
        let mut conn = self.get_connection().await?;
        let serialized = serde_json::to_string(value)?;
        conn.hset::<_, _, _, ()>(key, field, serialized).await?;
        Ok(())
    }

    pub async fn hget<T>(&self, key: &str, field: &str) -> Result<Option<T>>
    where
        T: for<'de> Deserialize<'de>,
    {
        let mut conn = self.get_connection().await?;
        let result: Option<String> = conn.hget(key, field).await?;

        match result {
            Some(serialized) => {
                let value = serde_json::from_str(&serialized)?;
                Ok(Some(value))
            }
            None => Ok(None),
        }
    }

    // List operations for job queues
    pub async fn lpush(&self, key: &str, value: &str) -> Result<()> {
        let mut conn = self.get_connection().await?;
        conn.lpush::<_, _, ()>(key, value).await?;
        Ok(())
    }

    pub async fn brpop(&self, key: &str, timeout: usize) -> Result<Option<String>> {
        let mut conn = self.get_connection().await?;
        let result: Option<(String, String)> = conn.brpop(key, timeout as f64).await?;
        Ok(result.map(|(_, value)| value))
    }

    // Set operations
    pub async fn sadd(&self, key: &str, member: &str) -> Result<()> {
        let mut conn = self.get_connection().await?;
        conn.sadd::<_, _, ()>(key, member).await?;
        Ok(())
    }

    pub async fn srem(&self, key: &str, member: &str) -> Result<()> {
        let mut conn = self.get_connection().await?;
        conn.srem::<_, _, ()>(key, member).await?;
        Ok(())
    }

    pub async fn smembers(&self, key: &str) -> Result<Vec<String>> {
        let mut conn = self.get_connection().await?;
        let result: Vec<String> = conn.smembers(key).await?;
        Ok(result)
    }

    // Utility functions
    pub async fn expire(&self, key: &str, seconds: usize) -> Result<()> {
        let mut conn = self.get_connection().await?;
        conn.expire::<_, ()>(key, seconds as i64).await?;
        Ok(())
    }

    pub async fn ping(&self) -> Result<String> {
        let mut conn = self.get_connection().await?;
        let result: String = redis::cmd("PING").query_async(&mut *conn).await?;
        Ok(result)
    }

    // Privy session management
    /// Store a Privy session token for a user
    /// TTL is set to 24 hours by default
    pub async fn store_privy_session(&self, user_id: &str, privy_token: &str) -> Result<()> {
        let key = format!("privy_session:{user_id}");
        let ttl = Duration::from_secs(24 * 60 * 60); // 24 hours
        self.set(&key, &privy_token, ttl).await
    }

    /// Retrieve a Privy session token for a user
    pub async fn get_privy_session(&self, user_id: &str) -> Result<Option<String>> {
        let key = format!("privy_session:{user_id}");
        self.get(&key).await
    }

    /// Delete a Privy session token for a user
    pub async fn delete_privy_session(&self, user_id: &str) -> Result<bool> {
        let key = format!("privy_session:{user_id}");
        self.delete(&key).await
    }

    /// Store a serialized Privy OAuth completion payload referenced by a session token
    pub async fn store_privy_oauth_session<T>(&self, session_token: &str, payload: &T) -> Result<()>
    where
        T: Serialize,
    {
        let key = format!("privy_oauth_session:{session_token}");
        let ttl = Duration::from_secs(10 * 60); // 10 minutes
        self.set(&key, payload, ttl).await
    }

    /// Atomically consume a Privy OAuth completion payload
    pub async fn consume_privy_oauth_session<T>(&self, session_token: &str) -> Result<Option<T>>
    where
        T: for<'de> Deserialize<'de>,
    {
        let key = format!("privy_oauth_session:{session_token}");
        let mut conn = self.get_connection().await?;

        let (serialized, _): (Option<String>, u32) = redis::pipe()
            .atomic()
            .cmd("GET")
            .arg(&key)
            .cmd("DEL")
            .arg(&key)
            .query_async(&mut conn)
            .await?;

        match serialized {
            Some(data) => {
                let value = serde_json::from_str(&data)?;
                Ok(Some(value))
            }
            None => Ok(None),
        }
    }
}
