use anyhow::Result;
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::config::DatabaseManager;

/// Watchlist item with token details
#[derive(Debug, Clone)]
pub struct WatchlistItem {
    pub id: Uuid,
    pub user_id: Uuid,
    pub token_mint: String,
    pub added_at: DateTime<Utc>,
    // Joined from indexed_tokens (nullable if not yet indexed)
    pub token_name: Option<String>,
    pub token_symbol: Option<String>,
    pub creator_address: Option<String>,
    pub virtual_pool_address: Option<String>,
}

#[derive(Clone)]
pub struct WatchlistQueries {
    db_manager: DatabaseManager,
}

impl WatchlistQueries {
    pub fn new(db_manager: DatabaseManager) -> Self {
        Self { db_manager }
    }

    /// Add token to user's watchlist (idempotent)
    pub async fn add_token(&self, user_id: Uuid, token_mint: &str) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO token_watchlist (user_id, token_mint, added_at)
            VALUES ($1, $2, NOW())
            ON CONFLICT (user_id, token_mint) DO NOTHING
            "#,
        )
        .bind(user_id)
        .bind(token_mint)
        .execute(self.db_manager.write_pool())
        .await?;

        Ok(())
    }

    /// Remove token from user's watchlist
    pub async fn remove_token(&self, user_id: Uuid, token_mint: &str) -> Result<bool> {
        let result = sqlx::query(
            r#"
            DELETE FROM token_watchlist
            WHERE user_id = $1 AND token_mint = $2
            "#,
        )
        .bind(user_id)
        .bind(token_mint)
        .execute(self.db_manager.write_pool())
        .await?;

        Ok(result.rows_affected() > 0)
    }

    /// Check if token is in user's watchlist
    pub async fn is_in_watchlist(&self, user_id: Uuid, token_mint: &str) -> Result<bool> {
        let count: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*) FROM token_watchlist
            WHERE user_id = $1 AND token_mint = $2
            "#,
        )
        .bind(user_id)
        .bind(token_mint)
        .fetch_one(self.db_manager.read_pool())
        .await?;

        Ok(count > 0)
    }

    /// Get all token mints from user's watchlist ordered by added_at DESC
    pub async fn get_watchlist_mints(&self, user_id: Uuid) -> Result<Vec<String>> {
        let mints: Vec<String> = sqlx::query_scalar(
            r#"
            SELECT token_mint FROM token_watchlist
            WHERE user_id = $1
            ORDER BY added_at DESC, id DESC
            "#,
        )
        .bind(user_id)
        .fetch_all(self.db_manager.read_pool())
        .await?;

        Ok(mints)
    }

    /// Get user's watchlist with pagination and token details
    pub async fn get_watchlist(
        &self,
        user_id: Uuid,
        cursor: Option<(DateTime<Utc>, Uuid)>,
        limit: i64,
    ) -> Result<(Vec<WatchlistItem>, bool, i64)> {
        let fetch_limit = limit + 1;

        // First get total count
        let total_count: i64 =
            sqlx::query_scalar(r#"SELECT COUNT(*) FROM token_watchlist WHERE user_id = $1"#)
                .bind(user_id)
                .fetch_one(self.db_manager.read_pool())
                .await?;

        // Fetch watchlist items with LEFT JOIN to indexed_tokens
        let rows = if let Some((cursor_added_at, cursor_id)) = cursor {
            sqlx::query_as::<
                _,
                (
                    Uuid,
                    Uuid,
                    String,
                    DateTime<Utc>,
                    Option<String>,
                    Option<String>,
                    Option<String>,
                    Option<String>,
                ),
            >(
                r#"
                SELECT
                    tw.id, tw.user_id, tw.token_mint, tw.added_at,
                    it.token_name, it.token_symbol, it.creator_address, it.virtual_pool_address
                FROM token_watchlist tw
                LEFT JOIN indexed_tokens it ON tw.token_mint = it.token_mint
                WHERE tw.user_id = $1
                  AND (tw.added_at < $2 OR (tw.added_at = $2 AND tw.id < $3))
                ORDER BY tw.added_at DESC, tw.id DESC
                LIMIT $4
                "#,
            )
            .bind(user_id)
            .bind(cursor_added_at)
            .bind(cursor_id)
            .bind(fetch_limit)
            .fetch_all(self.db_manager.read_pool())
            .await?
        } else {
            sqlx::query_as::<
                _,
                (
                    Uuid,
                    Uuid,
                    String,
                    DateTime<Utc>,
                    Option<String>,
                    Option<String>,
                    Option<String>,
                    Option<String>,
                ),
            >(
                r#"
                SELECT
                    tw.id, tw.user_id, tw.token_mint, tw.added_at,
                    it.token_name, it.token_symbol, it.creator_address, it.virtual_pool_address
                FROM token_watchlist tw
                LEFT JOIN indexed_tokens it ON tw.token_mint = it.token_mint
                WHERE tw.user_id = $1
                ORDER BY tw.added_at DESC, tw.id DESC
                LIMIT $2
                "#,
            )
            .bind(user_id)
            .bind(fetch_limit)
            .fetch_all(self.db_manager.read_pool())
            .await?
        };

        let has_more = rows.len() > limit as usize;
        let items: Vec<WatchlistItem> = rows
            .into_iter()
            .take(limit as usize)
            .map(
                |(
                    id,
                    user_id,
                    token_mint,
                    added_at,
                    token_name,
                    token_symbol,
                    creator_address,
                    virtual_pool_address,
                )| {
                    WatchlistItem {
                        id,
                        user_id,
                        token_mint,
                        added_at,
                        token_name,
                        token_symbol,
                        creator_address,
                        virtual_pool_address,
                    }
                },
            )
            .collect();

        Ok((items, has_more, total_count))
    }
}
