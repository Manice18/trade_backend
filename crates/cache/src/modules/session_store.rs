use crate::{constants::*, RedisHandle};
use anyhow::Result;
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};

/// Session storage module
///
/// Manages different types of user sessions:
/// - Privy session tokens (24h TTL)
/// - Privy OAuth completion payloads (10min TTL, atomic consume)
/// - User session data (configurable TTL)
pub struct SessionStore {
    handle: RedisHandle,
}

impl SessionStore {
    pub fn new(handle: RedisHandle) -> Self {
        Self { handle }
    }

    // Privy session management

    /// Store a Privy session token for a user
    ///
    /// TTL: 24 hours
    pub async fn store_privy_session(&self, user_id: &str, privy_token: &str) -> Result<()> {
        let key = format!("{PRIVY_SESSION}:{user_id}");
        let mut conn = self.handle.get_connection().await?;
        conn.set_ex::<_, _, ()>(&key, privy_token, TTL_PRIVY_SESSION)
            .await?;
        Ok(())
    }

    /// Retrieve a Privy session token for a user
    pub async fn get_privy_session(&self, user_id: &str) -> Result<Option<String>> {
        let key = format!("{PRIVY_SESSION}:{user_id}");
        let mut conn = self.handle.get_connection().await?;
        Ok(conn.get(&key).await?)
    }

    /// Delete a Privy session token for a user
    ///
    /// Returns true if the session was deleted, false if it didn't exist.
    pub async fn delete_privy_session(&self, user_id: &str) -> Result<bool> {
        let key = format!("{PRIVY_SESSION}:{user_id}");
        let mut conn = self.handle.get_connection().await?;
        let deleted: u64 = conn.del(&key).await?;
        Ok(deleted > 0)
    }

    // Privy OAuth session management

    /// Store a serialized Privy OAuth completion payload
    ///
    /// Referenced by a session token.
    /// TTL: 10 minutes (short-lived for OAuth flow)
    pub async fn store_privy_oauth_session<T>(&self, session_token: &str, payload: &T) -> Result<()>
    where
        T: Serialize,
    {
        let key = format!("{PRIVY_OAUTH_SESSION}:{session_token}");
        let serialized = serde_json::to_string(payload)?;
        let mut conn = self.handle.get_connection().await?;
        conn.set_ex::<_, _, ()>(&key, serialized, TTL_PRIVY_OAUTH_SESSION)
            .await?;
        Ok(())
    }

    /// Atomically consume a Privy OAuth completion payload
    ///
    /// This operation:
    /// 1. Retrieves the payload
    /// 2. Deletes the key
    ///
    /// Both operations are atomic (pipelined), ensuring the payload
    /// can only be consumed once.
    pub async fn consume_privy_oauth_session<T>(&self, session_token: &str) -> Result<Option<T>>
    where
        T: for<'de> Deserialize<'de>,
    {
        let key = format!("{PRIVY_OAUTH_SESSION}:{session_token}");
        let mut conn = self.handle.get_connection().await?;

        // Use pipeline for atomic get+del
        let (serialized, _): (Option<String>, u32) = redis::pipe()
            .atomic()
            .cmd("GET")
            .arg(&key)
            .cmd("DEL")
            .arg(&key)
            .query_async(&mut *conn)
            .await?;

        match serialized {
            Some(data) => {
                let value = serde_json::from_str(&data)?;
                Ok(Some(value))
            }
            None => Ok(None),
        }
    }

    // General user session management

    /// Cache arbitrary user session data
    pub async fn cache_user_session<T>(&self, user_id: &str, session_data: &T) -> Result<()>
    where
        T: Serialize,
    {
        let key = format!("{SESSION}:{user_id}");
        let serialized = serde_json::to_string(session_data)?;
        let mut conn = self.handle.get_connection().await?;
        conn.set_ex::<_, _, ()>(&key, serialized, TTL_SESSION)
            .await?;
        Ok(())
    }

    /// Retrieve user session data
    pub async fn get_user_session<T>(&self, user_id: &str) -> Result<Option<T>>
    where
        T: for<'de> Deserialize<'de>,
    {
        let key = format!("{SESSION}:{user_id}");
        let mut conn = self.handle.get_connection().await?;
        let result: Option<String> = conn.get(&key).await?;

        match result {
            Some(serialized) => {
                let value = serde_json::from_str(&serialized)?;
                Ok(Some(value))
            }
            None => Ok(None),
        }
    }

    /// Delete user session data
    pub async fn delete_user_session(&self, user_id: &str) -> Result<bool> {
        let key = format!("{SESSION}:{user_id}");
        let mut conn = self.handle.get_connection().await?;
        let deleted: u64 = conn.del(&key).await?;
        Ok(deleted > 0)
    }
}
