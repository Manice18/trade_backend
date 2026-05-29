use chrono::{DateTime, Utc};
use sqlx::{Pool, Postgres};
use uuid::Uuid;

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct VirtualPoolRecord {
    pub id: Uuid,
    pub pool_address: String,
    pub token_mint: String,
    pub creator_address: String,
    pub base_vault: String,
    pub quote_vault: String,
    pub initial_virtual_sol_reserve: rust_decimal::Decimal,
    pub initial_virtual_token_reserve: rust_decimal::Decimal,
    pub status: String,
    pub creation_tx: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct CreateVirtualPoolParams {
    pub pool_address: String,
    pub token_mint: String,
    pub creator_address: String,
    pub base_vault: String,
    pub quote_vault: String,
    pub initial_virtual_sol_reserve: i64,
    pub initial_virtual_token_reserve: i64,
    pub creation_tx: String,
}

#[derive(Clone)]
pub struct VirtualPoolQueries {
    pool: Pool<Postgres>,
}

impl VirtualPoolQueries {
    pub fn new(pool: Pool<Postgres>) -> Self {
        Self { pool }
    }

    /// Insert a new virtual pool record
    pub async fn insert_pool(
        &self,
        params: CreateVirtualPoolParams,
    ) -> Result<VirtualPoolRecord, sqlx::Error> {
        sqlx::query_as!(
            VirtualPoolRecord,
            r#"
            INSERT INTO virtual_pools (
                pool_address,
                token_mint,
                creator_address,
                base_vault,
                quote_vault,
                initial_virtual_sol_reserve,
                initial_virtual_token_reserve,
                status,
                creation_tx
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, 'active', $8)
            RETURNING *
            "#,
            params.pool_address,
            params.token_mint,
            params.creator_address,
            params.base_vault,
            params.quote_vault,
            rust_decimal::Decimal::from(params.initial_virtual_sol_reserve),
            rust_decimal::Decimal::from(params.initial_virtual_token_reserve),
            params.creation_tx,
        )
        .fetch_one(&self.pool)
        .await
    }

    /// Insert a new virtual pool record if missing.
    /// Returns the inserted row when created, or None if it already exists.
    pub async fn insert_pool_if_missing(
        &self,
        params: CreateVirtualPoolParams,
    ) -> Result<Option<VirtualPoolRecord>, sqlx::Error> {
        sqlx::query_as!(
            VirtualPoolRecord,
            r#"
            INSERT INTO virtual_pools (
                pool_address,
                token_mint,
                creator_address,
                base_vault,
                quote_vault,
                initial_virtual_sol_reserve,
                initial_virtual_token_reserve,
                status,
                creation_tx
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, 'active', $8)
            ON CONFLICT (pool_address) DO NOTHING
            RETURNING *
            "#,
            params.pool_address,
            params.token_mint,
            params.creator_address,
            params.base_vault,
            params.quote_vault,
            rust_decimal::Decimal::from(params.initial_virtual_sol_reserve),
            rust_decimal::Decimal::from(params.initial_virtual_token_reserve),
            params.creation_tx,
        )
        .fetch_optional(&self.pool)
        .await
    }

    /// Get pool by token mint address
    pub async fn get_pool_by_token(
        &self,
        token_mint: &str,
    ) -> Result<Option<VirtualPoolRecord>, sqlx::Error> {
        sqlx::query_as!(
            VirtualPoolRecord,
            r#"
            SELECT * FROM virtual_pools
            WHERE token_mint = $1 AND status = 'active'
            "#,
            token_mint,
        )
        .fetch_optional(&self.pool)
        .await
    }

    /// Get the most recently updated active pool for environment sanity checks.
    pub async fn get_latest_active_pool(&self) -> Result<Option<VirtualPoolRecord>, sqlx::Error> {
        sqlx::query_as::<_, VirtualPoolRecord>(
            r#"
            SELECT *
            FROM virtual_pools
            WHERE status = 'active'
            ORDER BY updated_at DESC
            LIMIT 1
            "#,
        )
        .fetch_optional(&self.pool)
        .await
    }

    /// Get the most recently updated active pools for environment sanity checks.
    pub async fn get_recent_active_pools(
        &self,
        limit: i64,
    ) -> Result<Vec<VirtualPoolRecord>, sqlx::Error> {
        sqlx::query_as::<_, VirtualPoolRecord>(
            r#"
            SELECT *
            FROM virtual_pools
            WHERE status = 'active'
            ORDER BY updated_at DESC
            LIMIT $1
            "#,
        )
        .bind(limit)
        .fetch_all(&self.pool)
        .await
    }

    /// Get pool by pool address
    pub async fn get_pool_by_address(
        &self,
        pool_address: &str,
    ) -> Result<Option<VirtualPoolRecord>, sqlx::Error> {
        sqlx::query_as!(
            VirtualPoolRecord,
            r#"
            SELECT * FROM virtual_pools
            WHERE pool_address = $1
            "#,
            pool_address,
        )
        .fetch_optional(&self.pool)
        .await
    }

    /// Update pool status
    pub async fn update_pool_status(
        &self,
        pool_address: &str,
        status: &str,
    ) -> Result<(), sqlx::Error> {
        sqlx::query!(
            r#"
            UPDATE virtual_pools
            SET status = $1, updated_at = NOW()
            WHERE pool_address = $2
            "#,
            status,
            pool_address,
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    /// Get pools by creator
    pub async fn get_pools_by_creator(
        &self,
        creator_address: &str,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<VirtualPoolRecord>, sqlx::Error> {
        sqlx::query_as!(
            VirtualPoolRecord,
            r#"
            SELECT * FROM virtual_pools
            WHERE creator_address = $1
            ORDER BY created_at DESC
            LIMIT $2 OFFSET $3
            "#,
            creator_address,
            limit,
            offset,
        )
        .fetch_all(&self.pool)
        .await
    }
}
