use crate::{constants::*, RedisHandle};
use anyhow::Result;
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};

/// Rate limit result with detailed information
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RateLimitResult {
    /// Whether the request is allowed (within limit)
    pub allowed: bool,
    /// Current count within the window
    pub current_count: i64,
    /// Maximum allowed count
    pub limit: i64,
    /// Window duration in seconds
    pub window_seconds: u64,
    /// Unix timestamp when the limit will reset
    pub reset_at_secs: u64,
}

/// Rate limiting module
///
/// Implements distributed rate limiting with:
/// - Sliding window counters using Redis INCR + EXPIRE
/// - Atomic increment with window expiration
/// - Detailed rate limit information for API responses
pub struct RateLimitStore {
    handle: RedisHandle,
}

impl RateLimitStore {
    pub fn new(handle: RedisHandle) -> Self {
        Self { handle }
    }

    /// Check rate limit and increment counter atomically
    ///
    /// This implements a simple sliding window rate limiter:
    /// 1. Increment the counter for the key
    /// 2. Set expiration on first increment
    /// 3. Check if count exceeds limit
    ///
    /// Returns detailed rate limit information including whether
    /// the request is allowed and when the limit will reset.
    pub async fn check_and_increment(
        &self,
        identifier: &str,
        endpoint: &str,
        limit: i64,
        window_seconds: u64,
    ) -> Result<RateLimitResult> {
        let key = format!("{RATE_LIMIT}:{endpoint}:{identifier}");
        let mut conn = self.handle.get_connection().await?;

        // Atomically increment counter
        let count: i64 = conn.incr(&key, 1).await?;

        // Set expiration on first increment
        if count == 1 {
            conn.expire::<_, ()>(&key, window_seconds as i64).await?;
        }

        // Get TTL to calculate reset time
        let ttl: i64 = conn.ttl(&key).await?;
        let reset_at_secs = (std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_secs() as i64)
            + ttl;

        Ok(RateLimitResult {
            allowed: count <= limit,
            current_count: count,
            limit,
            window_seconds,
            reset_at_secs: reset_at_secs as u64,
        })
    }

    /// Reset rate limit for a specific identifier and endpoint
    ///
    /// Useful for:
    /// - Administrative reset
    /// - Testing
    /// - User-requested limit reset
    ///
    /// Returns true if a key was deleted, false if it didn't exist.
    pub async fn reset(&self, identifier: &str, endpoint: &str) -> Result<bool> {
        let key = format!("{RATE_LIMIT}:{endpoint}:{identifier}");
        let mut conn = self.handle.get_connection().await?;
        let deleted: u64 = conn.del(&key).await?;
        Ok(deleted > 0)
    }

    /// Get current rate limit status without incrementing
    ///
    /// Useful for checking limit status before performing expensive operations.
    pub async fn check_status(
        &self,
        identifier: &str,
        endpoint: &str,
        limit: i64,
        window_seconds: u64,
    ) -> Result<RateLimitResult> {
        let key = format!("{RATE_LIMIT}:{endpoint}:{identifier}");
        let mut conn = self.handle.get_connection().await?;

        let count: i64 = conn.get(&key).await.unwrap_or(0);
        let ttl: i64 = conn.ttl(&key).await.unwrap_or(window_seconds as i64);

        let reset_at_secs = (std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_secs() as i64)
            + ttl;

        Ok(RateLimitResult {
            allowed: count < limit,
            current_count: count,
            limit,
            window_seconds,
            reset_at_secs: reset_at_secs as u64,
        })
    }
}
