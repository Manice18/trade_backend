use anyhow::Result;
use chrono::{DateTime, Utc};
use sqlx::Row;
use uuid::Uuid;

use crate::config::DatabaseManager;

#[derive(Debug, Clone)]
pub struct BlockedUserRecord {
    pub user_id: Uuid,
    pub username: String,
    pub avatar_url: Option<String>,
    pub blocked_at: DateTime<Utc>,
}

#[derive(Clone)]
pub struct BlockedUsersQueries {
    db_manager: DatabaseManager,
}

impl BlockedUsersQueries {
    pub fn new(db_manager: DatabaseManager) -> Self {
        Self { db_manager }
    }

    /// Add a block. Idempotent (ignore if already blocked).
    pub async fn block(&self, blocker_id: Uuid, blocked_user_id: Uuid) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO blocked_users (blocker_id, blocked_user_id, blocked_at)
            VALUES ($1, $2, NOW())
            ON CONFLICT (blocker_id, blocked_user_id) DO NOTHING
            "#,
        )
        .bind(blocker_id)
        .bind(blocked_user_id)
        .execute(self.db_manager.write_pool())
        .await?;
        Ok(())
    }

    /// Remove a block.
    pub async fn unblock(&self, blocker_id: Uuid, blocked_user_id: Uuid) -> Result<bool> {
        let result = sqlx::query(
            r#"
            DELETE FROM blocked_users
            WHERE blocker_id = $1 AND blocked_user_id = $2
            "#,
        )
        .bind(blocker_id)
        .bind(blocked_user_id)
        .execute(self.db_manager.write_pool())
        .await?;
        Ok(result.rows_affected() > 0)
    }

    /// List blocked users with profile info for a blocker.
    pub async fn list_blocked(&self, blocker_id: Uuid) -> Result<Vec<BlockedUserRecord>> {
        let rows = sqlx::query(
            r#"
            SELECT u.id AS user_id, u.username, up.avatar_url, b.blocked_at
            FROM blocked_users b
            INNER JOIN users u ON u.id = b.blocked_user_id AND u.deleted_at IS NULL
            LEFT JOIN user_profiles up ON up.user_id = u.id
            WHERE b.blocker_id = $1
            ORDER BY b.blocked_at DESC
            "#,
        )
        .bind(blocker_id)
        .fetch_all(self.db_manager.read_pool())
        .await?;

        Ok(rows
            .into_iter()
            .map(|r| BlockedUserRecord {
                user_id: r.get("user_id"),
                username: r.get("username"),
                avatar_url: r.get("avatar_url"),
                blocked_at: r.get("blocked_at"),
            })
            .collect())
    }

    /// List user IDs that this user has blocked (for filtering feeds).
    pub async fn list_blocked_user_ids(&self, blocker_id: Uuid) -> Result<Vec<Uuid>> {
        let rows = sqlx::query(
            r#"
            SELECT blocked_user_id FROM blocked_users WHERE blocker_id = $1
            "#,
        )
        .bind(blocker_id)
        .fetch_all(self.db_manager.read_pool())
        .await?;
        Ok(rows.into_iter().map(|r| r.get("blocked_user_id")).collect())
    }

    /// Check if blocker has blocked blocked_user_id.
    pub async fn is_blocked(&self, blocker_id: Uuid, blocked_user_id: Uuid) -> Result<bool> {
        let row = sqlx::query(
            r#"
            SELECT 1 FROM blocked_users WHERE blocker_id = $1 AND blocked_user_id = $2 LIMIT 1
            "#,
        )
        .bind(blocker_id)
        .bind(blocked_user_id)
        .fetch_optional(self.db_manager.read_pool())
        .await?;
        Ok(row.is_some())
    }
}
