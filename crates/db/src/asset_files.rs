use anyhow::Result;
use chrono::{DateTime, Utc};
use sqlx::Row;
use uuid::Uuid;

use crate::config::DatabaseManager;

#[derive(Debug, Clone)]
pub struct AssetFileRecord {
    pub id: Uuid,
    pub asset_type: String,
    pub relative_path: String,
    pub s3_key: String,
    pub cdn_url: String,
    pub content_type: String,
    pub size_bytes: i64,
    pub is_active: bool,
    pub imported_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct AssetFileUpsert {
    pub relative_path: String,
    pub s3_key: String,
    pub cdn_url: String,
    pub content_type: String,
    pub size_bytes: i64,
}

#[derive(Clone)]
pub struct AssetFileQueries {
    db_manager: DatabaseManager,
}

impl AssetFileQueries {
    pub fn new(db_manager: DatabaseManager) -> Self {
        Self { db_manager }
    }

    pub async fn upsert_many(&self, asset_type: &str, files: &[AssetFileUpsert]) -> Result<()> {
        let mut tx = self.db_manager.write_pool().begin().await?;

        for file in files {
            sqlx::query(
                r#"
                INSERT INTO asset_files (
                    asset_type,
                    relative_path,
                    s3_key,
                    cdn_url,
                    content_type,
                    size_bytes,
                    is_active,
                    imported_at,
                    created_at,
                    updated_at
                )
                VALUES ($1, $2, $3, $4, $5, $6, TRUE, NOW(), NOW(), NOW())
                ON CONFLICT (asset_type, relative_path) DO UPDATE
                SET s3_key = EXCLUDED.s3_key,
                    cdn_url = EXCLUDED.cdn_url,
                    content_type = EXCLUDED.content_type,
                    size_bytes = EXCLUDED.size_bytes,
                    is_active = TRUE,
                    imported_at = NOW(),
                    updated_at = NOW()
                "#,
            )
            .bind(asset_type)
            .bind(&file.relative_path)
            .bind(&file.s3_key)
            .bind(&file.cdn_url)
            .bind(&file.content_type)
            .bind(file.size_bytes)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(())
    }

    pub async fn mark_inactive_missing(
        &self,
        asset_type: &str,
        keep_relative_paths: &[String],
    ) -> Result<u64> {
        let rows_affected = if keep_relative_paths.is_empty() {
            sqlx::query(
                r#"
                UPDATE asset_files
                SET is_active = FALSE,
                    updated_at = NOW()
                WHERE asset_type = $1
                  AND is_active = TRUE
                "#,
            )
            .bind(asset_type)
            .execute(self.db_manager.write_pool())
            .await?
            .rows_affected()
        } else {
            sqlx::query(
                r#"
                UPDATE asset_files
                SET is_active = FALSE,
                    updated_at = NOW()
                WHERE asset_type = $1
                  AND is_active = TRUE
                  AND NOT (relative_path = ANY($2))
                "#,
            )
            .bind(asset_type)
            .bind(keep_relative_paths)
            .execute(self.db_manager.write_pool())
            .await?
            .rows_affected()
        };

        Ok(rows_affected)
    }

    pub async fn list_active_grouped(&self) -> Result<Vec<AssetFileRecord>> {
        self.list_active_paginated(None, i64::MAX, 0).await
    }

    pub async fn count_active(&self, asset_type: Option<&str>) -> Result<i64> {
        let row = if let Some(asset_type) = asset_type {
            sqlx::query(
                r#"
                SELECT COUNT(*)::BIGINT AS count
                FROM asset_files
                WHERE is_active = TRUE
                  AND asset_type = $1
                "#,
            )
            .bind(asset_type)
            .fetch_one(self.db_manager.read_pool())
            .await?
        } else {
            sqlx::query(
                r#"
                SELECT COUNT(*)::BIGINT AS count
                FROM asset_files
                WHERE is_active = TRUE
                "#,
            )
            .fetch_one(self.db_manager.read_pool())
            .await?
        };

        Ok(row.get::<i64, _>("count"))
    }

    pub async fn list_active_paginated(
        &self,
        asset_type: Option<&str>,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<AssetFileRecord>> {
        let rows = if let Some(asset_type) = asset_type {
            sqlx::query(
                r#"
                SELECT
                    id,
                    asset_type,
                    relative_path,
                    s3_key,
                    cdn_url,
                    content_type,
                    size_bytes,
                    is_active,
                    imported_at,
                    created_at,
                    updated_at
                FROM asset_files
                WHERE is_active = TRUE
                  AND asset_type = $1
                ORDER BY asset_type ASC, relative_path ASC
                LIMIT $2 OFFSET $3
                "#,
            )
            .bind(asset_type)
            .bind(limit)
            .bind(offset)
            .fetch_all(self.db_manager.read_pool())
            .await?
        } else {
            sqlx::query(
                r#"
                SELECT
                    id,
                    asset_type,
                    relative_path,
                    s3_key,
                    cdn_url,
                    content_type,
                    size_bytes,
                    is_active,
                    imported_at,
                    created_at,
                    updated_at
                FROM asset_files
                WHERE is_active = TRUE
                ORDER BY asset_type ASC, relative_path ASC
                LIMIT $1 OFFSET $2
                "#,
            )
            .bind(limit)
            .bind(offset)
            .fetch_all(self.db_manager.read_pool())
            .await?
        };

        Ok(rows.into_iter().map(map_asset_file_row).collect())
    }
}

fn map_asset_file_row(row: sqlx::postgres::PgRow) -> AssetFileRecord {
    AssetFileRecord {
        id: row.get("id"),
        asset_type: row.get("asset_type"),
        relative_path: row.get("relative_path"),
        s3_key: row.get("s3_key"),
        cdn_url: row.get("cdn_url"),
        content_type: row.get("content_type"),
        size_bytes: row.get("size_bytes"),
        is_active: row.get("is_active"),
        imported_at: row.get("imported_at"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}
