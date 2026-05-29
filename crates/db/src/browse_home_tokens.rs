use anyhow::Result;
use chrono::{DateTime, Utc};
use sqlx::Row;
use uuid::Uuid;

use crate::config::DatabaseManager;

#[derive(Debug, Clone)]
pub struct BrowseHomeToken {
    pub token_mint: String,
    pub display_name: String,
    pub position: i64,
    pub is_active: bool,
    pub created_by: Option<Uuid>,
    pub updated_by: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Clone)]
pub struct BrowseHomeTokenQueries {
    db_manager: DatabaseManager,
}

impl BrowseHomeTokenQueries {
    pub fn new(db_manager: DatabaseManager) -> Self {
        Self { db_manager }
    }

    fn map_row(row: sqlx::postgres::PgRow) -> BrowseHomeToken {
        BrowseHomeToken {
            token_mint: row.get("token_mint"),
            display_name: row.get("display_name"),
            position: row.get("position"),
            is_active: row.get("is_active"),
            created_by: row.get("created_by"),
            updated_by: row.get("updated_by"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        }
    }

    fn escape_like_pattern(input: &str) -> String {
        input
            .replace('\\', "\\\\")
            .replace('%', "\\%")
            .replace('_', "\\_")
    }

    pub async fn list_active(
        &self,
        search_query: Option<&str>,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<BrowseHomeToken>> {
        let rows = if let Some(query) = search_query {
            let escaped = format!("%{}%", Self::escape_like_pattern(query));
            sqlx::query(
                r#"
                SELECT *
                FROM browse_home_tokens
                WHERE is_active = TRUE
                  AND (
                        display_name ILIKE $1 ESCAPE '\'
                        OR token_mint ILIKE $1 ESCAPE '\'
                      )
                ORDER BY position ASC, updated_at DESC, token_mint ASC
                LIMIT $2 OFFSET $3
                "#,
            )
            .bind(escaped)
            .bind(limit.max(1))
            .bind(offset.max(0))
            .fetch_all(self.db_manager.read_pool())
            .await?
        } else {
            sqlx::query(
                r#"
                SELECT *
                FROM browse_home_tokens
                WHERE is_active = TRUE
                ORDER BY position ASC, updated_at DESC, token_mint ASC
                LIMIT $1 OFFSET $2
                "#,
            )
            .bind(limit.max(1))
            .bind(offset.max(0))
            .fetch_all(self.db_manager.read_pool())
            .await?
        };

        Ok(rows.into_iter().map(Self::map_row).collect())
    }

    pub async fn list_all_active(&self) -> Result<Vec<BrowseHomeToken>> {
        let rows = sqlx::query(
            r#"
            SELECT *
            FROM browse_home_tokens
            WHERE is_active = TRUE
            ORDER BY position ASC, updated_at DESC, token_mint ASC
            "#,
        )
        .fetch_all(self.db_manager.read_pool())
        .await?;

        Ok(rows.into_iter().map(Self::map_row).collect())
    }

    pub async fn upsert_active(
        &self,
        token_mint: &str,
        display_name: &str,
        actor_id: Uuid,
    ) -> Result<BrowseHomeToken> {
        let mut tx = self.db_manager.write_pool().begin().await?;

        let next_position = sqlx::query_scalar::<_, i64>(
            r#"
            SELECT COALESCE(MAX(position), 0) + 1
            FROM browse_home_tokens
            "#,
        )
        .fetch_one(&mut *tx)
        .await?;

        let row = sqlx::query(
            r#"
            INSERT INTO browse_home_tokens (
                token_mint, display_name, position, is_active, created_by, updated_by
            ) VALUES ($1, $2, $3, TRUE, $4, $4)
            ON CONFLICT (token_mint) DO UPDATE
            SET display_name = EXCLUDED.display_name,
                position = CASE
                    WHEN browse_home_tokens.is_active THEN browse_home_tokens.position
                    ELSE EXCLUDED.position
                END,
                is_active = TRUE,
                updated_by = EXCLUDED.updated_by,
                updated_at = NOW()
            RETURNING *
            "#,
        )
        .bind(token_mint)
        .bind(display_name)
        .bind(next_position)
        .bind(actor_id)
        .fetch_one(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(Self::map_row(row))
    }

    pub async fn deactivate(
        &self,
        token_mint: &str,
        actor_id: Uuid,
    ) -> Result<Option<BrowseHomeToken>> {
        let row = sqlx::query(
            r#"
            UPDATE browse_home_tokens
            SET is_active = FALSE,
                updated_by = $2,
                updated_at = NOW()
            WHERE token_mint = $1
              AND is_active = TRUE
            RETURNING *
            "#,
        )
        .bind(token_mint)
        .bind(actor_id)
        .fetch_optional(self.db_manager.write_pool())
        .await?;

        Ok(row.map(Self::map_row))
    }
}
