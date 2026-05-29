//! JWT Blacklist Store
//!
//! Manages blacklisted JWT tokens for logout functionality.
//! Tokens are stored with TTL matching their remaining validity period,
//! ensuring automatic cleanup when the token would have expired anyway.

use crate::RedisHandle;
use anyhow::Result;
use redis::AsyncCommands;
use sha2::{Digest, Sha256};

/// Key prefix for blacklisted JWT tokens
pub const JWT_BLACKLIST_PREFIX: &str = "jwt_blacklist";

/// JWT Blacklist Store
///
/// Provides Redis-backed token blacklisting for secure logout.
/// Uses SHA256 hash of the token as the key to avoid storing
/// the actual token in Redis.
pub struct JwtBlacklistStore {
    handle: RedisHandle,
}

impl JwtBlacklistStore {
    pub fn new(handle: RedisHandle) -> Self {
        Self { handle }
    }

    /// Add a token to the blacklist
    ///
    /// # Arguments
    /// * `token` - The JWT token to blacklist
    /// * `ttl_secs` - Time-to-live in seconds (should match token's remaining validity)
    ///
    /// # Returns
    /// Ok(()) on success
    pub async fn add_to_blacklist(&self, token: &str, ttl_secs: u64) -> Result<()> {
        let token_hash = Self::hash_token(token);
        let key = format!("{JWT_BLACKLIST_PREFIX}:{token_hash}");

        let mut conn = self.handle.get_connection().await?;
        // Store "1" as the value - we only care about key existence
        conn.set_ex::<_, _, ()>(&key, "1", ttl_secs).await?;

        tracing::debug!(
            token_hash = %token_hash,
            ttl_secs = ttl_secs,
            "Added token to blacklist"
        );

        Ok(())
    }

    /// Check if a token is blacklisted
    ///
    /// # Arguments
    /// * `token` - The JWT token to check
    ///
    /// # Returns
    /// Ok(true) if blacklisted, Ok(false) if not
    pub async fn is_blacklisted(&self, token: &str) -> Result<bool> {
        let token_hash = Self::hash_token(token);
        let key = format!("{JWT_BLACKLIST_PREFIX}:{token_hash}");

        let mut conn = self.handle.get_connection().await?;
        let exists: bool = conn.exists(&key).await?;

        if exists {
            tracing::debug!(token_hash = %token_hash, "Token is blacklisted");
        }

        Ok(exists)
    }

    /// Remove a token from the blacklist (if needed for admin purposes)
    ///
    /// # Arguments
    /// * `token` - The JWT token to remove from blacklist
    ///
    /// # Returns
    /// Ok(true) if token was removed, Ok(false) if it wasn't blacklisted
    pub async fn remove_from_blacklist(&self, token: &str) -> Result<bool> {
        let token_hash = Self::hash_token(token);
        let key = format!("{JWT_BLACKLIST_PREFIX}:{token_hash}");

        let mut conn = self.handle.get_connection().await?;
        let deleted: u64 = conn.del(&key).await?;

        if deleted > 0 {
            tracing::debug!(token_hash = %token_hash, "Removed token from blacklist");
        }

        Ok(deleted > 0)
    }

    /// Hash a token using SHA256
    ///
    /// We store the hash instead of the actual token for security.
    /// This prevents token leakage if Redis is compromised.
    fn hash_token(token: &str) -> String {
        let mut hasher = Sha256::new();
        hasher.update(token.as_bytes());
        let result = hasher.finalize();
        hex::encode(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hash_token_consistency() {
        let token = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.test";
        let hash1 = JwtBlacklistStore::hash_token(token);
        let hash2 = JwtBlacklistStore::hash_token(token);
        assert_eq!(hash1, hash2, "Same token should produce same hash");
    }

    #[test]
    fn test_hash_token_different_tokens() {
        let token1 = "token1";
        let token2 = "token2";
        let hash1 = JwtBlacklistStore::hash_token(token1);
        let hash2 = JwtBlacklistStore::hash_token(token2);
        assert_ne!(
            hash1, hash2,
            "Different tokens should produce different hashes"
        );
    }

    #[tokio::test]
    #[ignore] // Requires Redis instance
    async fn test_blacklist_lifecycle() {
        // This test would verify add/check/remove operations
    }
}
