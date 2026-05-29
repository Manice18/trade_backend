//! Trade transaction queries for audit logging.
//!
//! This module provides database operations for recording and querying
//! trades executed via the API. This is separate from `trade_indexing`
//! which is populated by the indexer from on-chain events.

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use sqlx::{Executor, Pool, Postgres, QueryBuilder, Transaction};
use uuid::Uuid;

/// A trade transaction record from the database
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct TradeTransaction {
    pub id: Uuid,
    pub user_id: Uuid,
    pub wallet_address: String,
    pub signature: String,
    pub token_mint: String,
    pub pool_address: String,
    pub trade_type: String,
    pub amount_in: Decimal,
    pub amount_out: Decimal,
    pub price: Decimal,
    pub price_impact_bps: i32,
    pub status: String,
    pub error_message: Option<String>,
    pub created_at: DateTime<Utc>,
    pub confirmed_at: Option<DateTime<Utc>>,
    pub priority_fee: Option<i64>,
    pub slot: Option<i64>,
    /// Destination wallet address for 'send' operations
    pub recipient_address: Option<String>,
}

/// Parameters for creating a trade transaction
#[derive(Debug, Clone)]
pub struct CreateTradeTransactionParams {
    pub user_id: Uuid,
    pub wallet_address: String,
    pub signature: String,
    pub token_mint: String,
    pub pool_address: String,
    pub trade_type: String, // "buy", "sell", "create", "send"
    pub amount_in: Decimal,
    pub amount_out: Decimal,
    pub price: Decimal,
    pub price_impact_bps: i32,
    pub priority_fee: Option<i64>,
    /// Destination wallet for 'send' operations (None for buy/sell/create)
    pub recipient_address: Option<String>,
}

/// Parameters for upserting confirmed/failed trade transactions
#[derive(Debug, Clone)]
pub struct TradeConfirmationParams {
    pub signature: String,
    pub status: String,
    pub error_message: Option<String>,
    pub slot: Option<i64>,
    pub user_id: Uuid,
    pub wallet_address: String,
    pub token_mint: String,
    pub pool_address: String,
    pub trade_type: String,
    pub amount_in: Decimal,
    pub amount_out: Decimal,
    pub price: Decimal,
    pub price_impact_bps: i32,
    pub priority_fee: Option<i64>,
    pub recipient_address: Option<String>,
    pub confirmed_at: Option<DateTime<Utc>>,
}

/// Canonical confirmed buy/sell trade observed from the read-model stream.
#[derive(Debug, Clone)]
pub struct CanonicalSwapConfirmationParams {
    pub signature: String,
    pub user_id: Uuid,
    pub wallet_address: String,
    pub token_mint: String,
    pub trade_type: String,
    pub amount_in: Decimal,
    pub amount_out: Decimal,
    pub price: Decimal,
    pub confirmed_at: DateTime<Utc>,
}

/// Query helpers for trade transactions
pub struct TradeTransactionQueries {
    pool: Pool<Postgres>,
}

impl TradeTransactionQueries {
    pub fn new(pool: Pool<Postgres>) -> Self {
        Self { pool }
    }

    /// Insert a confirmed trade transaction
    pub async fn insert_confirmed(
        &self,
        params: CreateTradeTransactionParams,
    ) -> Result<TradeTransaction, sqlx::Error> {
        sqlx::query_as!(
            TradeTransaction,
            r#"
            INSERT INTO trade_transactions (
                user_id,
                wallet_address,
                signature,
                token_mint,
                pool_address,
                trade_type,
                amount_in,
                amount_out,
                price,
                price_impact_bps,
                status,
                priority_fee,
                confirmed_at,
                recipient_address
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 'confirmed', $11, NOW(), $12)
            RETURNING *
            "#,
            params.user_id,
            params.wallet_address,
            params.signature,
            params.token_mint,
            params.pool_address,
            params.trade_type,
            params.amount_in,
            params.amount_out,
            params.price,
            params.price_impact_bps,
            params.priority_fee,
            params.recipient_address,
        )
        .fetch_one(&self.pool)
        .await
    }

    /// Insert a pending trade transaction (for optimistic updates - Phase 5)
    pub async fn insert_pending(
        &self,
        params: CreateTradeTransactionParams,
    ) -> Result<TradeTransaction, sqlx::Error> {
        sqlx::query_as!(
            TradeTransaction,
            r#"
            INSERT INTO trade_transactions (
                user_id,
                wallet_address,
                signature,
                token_mint,
                pool_address,
                trade_type,
                amount_in,
                amount_out,
                price,
                price_impact_bps,
                status,
                priority_fee,
                recipient_address
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 'pending', $11, $12)
            RETURNING *
            "#,
            params.user_id,
            params.wallet_address,
            params.signature,
            params.token_mint,
            params.pool_address,
            params.trade_type,
            params.amount_in,
            params.amount_out,
            params.price,
            params.price_impact_bps,
            params.priority_fee,
            params.recipient_address,
        )
        .fetch_one(&self.pool)
        .await
    }

    /// Insert a failed trade transaction
    pub async fn insert_failed(
        &self,
        params: CreateTradeTransactionParams,
        error_message: &str,
    ) -> Result<TradeTransaction, sqlx::Error> {
        sqlx::query_as!(
            TradeTransaction,
            r#"
            INSERT INTO trade_transactions (
                user_id,
                wallet_address,
                signature,
                token_mint,
                pool_address,
                trade_type,
                amount_in,
                amount_out,
                price,
                price_impact_bps,
                status,
                priority_fee,
                error_message,
                recipient_address
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 'failed', $11, $12, $13)
            RETURNING *
            "#,
            params.user_id,
            params.wallet_address,
            params.signature,
            params.token_mint,
            params.pool_address,
            params.trade_type,
            params.amount_in,
            params.amount_out,
            params.price,
            params.price_impact_bps,
            params.priority_fee,
            error_message,
            params.recipient_address,
        )
        .fetch_one(&self.pool)
        .await
    }

    /// Update trade status to confirmed
    pub async fn mark_confirmed(
        &self,
        signature: &str,
        slot: Option<i64>,
    ) -> Result<(), sqlx::Error> {
        sqlx::query!(
            r#"
            UPDATE trade_transactions
            SET status = 'confirmed', confirmed_at = NOW(), slot = $2
            WHERE signature = $1
            "#,
            signature,
            slot,
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    /// Update trade status to confirmed and set amount_out
    pub async fn mark_confirmed_with_amount_out(
        &self,
        signature: &str,
        slot: Option<i64>,
        amount_out: Decimal,
    ) -> Result<(), sqlx::Error> {
        sqlx::query!(
            r#"
            UPDATE trade_transactions
            SET status = 'confirmed',
                confirmed_at = NOW(),
                slot = $2,
                amount_out = $3
            WHERE signature = $1
            "#,
            signature,
            slot,
            amount_out,
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    /// Update trade status to failed
    pub async fn mark_failed(
        &self,
        signature: &str,
        error_message: &str,
    ) -> Result<(), sqlx::Error> {
        sqlx::query!(
            r#"
            UPDATE trade_transactions
            SET status = 'failed', error_message = $2
            WHERE signature = $1
            "#,
            signature,
            error_message,
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    /// Update amount_out for a trade (status unchanged).
    pub async fn update_amount_out(
        &self,
        signature: &str,
        amount_out: Decimal,
    ) -> Result<(), sqlx::Error> {
        sqlx::query!(
            r#"
            UPDATE trade_transactions
            SET amount_out = $2
            WHERE signature = $1
            "#,
            signature,
            amount_out,
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    /// Upsert confirmed/failed trades in batch.
    ///
    /// This inserts new trades and updates status/error/slot/confirmed_at for existing rows.
    pub async fn upsert_trade_confirmations(
        &self,
        confirmations: &[TradeConfirmationParams],
    ) -> Result<(), sqlx::Error> {
        if confirmations.is_empty() {
            return Ok(());
        }

        let mut builder = QueryBuilder::new(
            r#"
            INSERT INTO trade_transactions (
                user_id,
                wallet_address,
                signature,
                token_mint,
                pool_address,
                trade_type,
                amount_in,
                amount_out,
                price,
                price_impact_bps,
                status,
                error_message,
                priority_fee,
                confirmed_at,
                recipient_address,
                slot
            )
            "#,
        );

        builder.push_values(confirmations, |mut row, record| {
            row.push_bind(record.user_id)
                .push_bind(&record.wallet_address)
                .push_bind(&record.signature)
                .push_bind(&record.token_mint)
                .push_bind(&record.pool_address)
                .push_bind(&record.trade_type)
                .push_bind(record.amount_in)
                .push_bind(record.amount_out)
                .push_bind(record.price)
                .push_bind(record.price_impact_bps)
                .push_bind(&record.status)
                .push_bind(&record.error_message)
                .push_bind(record.priority_fee)
                .push_bind(record.confirmed_at)
                .push_bind(&record.recipient_address)
                .push_bind(record.slot);
        });

        builder.push(
            r#"
            ON CONFLICT (signature)
            DO UPDATE SET
                status = EXCLUDED.status,
                error_message = EXCLUDED.error_message,
                amount_out = EXCLUDED.amount_out,
                confirmed_at = COALESCE(EXCLUDED.confirmed_at, trade_transactions.confirmed_at),
                slot = COALESCE(EXCLUDED.slot, trade_transactions.slot)
            "#,
        );

        builder.build().execute(&self.pool).await?;

        Ok(())
    }

    pub async fn upsert_canonical_swap_confirmations(
        &self,
        confirmations: &[CanonicalSwapConfirmationParams],
    ) -> Result<(), sqlx::Error> {
        Self::upsert_canonical_swap_confirmations_executor(&self.pool, confirmations).await
    }

    pub async fn upsert_canonical_swap_confirmations_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        confirmations: &[CanonicalSwapConfirmationParams],
    ) -> Result<(), sqlx::Error> {
        Self::upsert_canonical_swap_confirmations_executor(&mut **tx, confirmations).await
    }

    async fn upsert_canonical_swap_confirmations_executor<'e, E>(
        executor: E,
        confirmations: &[CanonicalSwapConfirmationParams],
    ) -> Result<(), sqlx::Error>
    where
        E: Executor<'e, Database = Postgres>,
    {
        if confirmations.is_empty() {
            return Ok(());
        }

        let mut builder = QueryBuilder::new(
            r#"
            INSERT INTO trade_transactions (
                user_id,
                wallet_address,
                signature,
                token_mint,
                pool_address,
                trade_type,
                amount_in,
                amount_out,
                price,
                price_impact_bps,
                status,
                error_message,
                priority_fee,
                confirmed_at,
                recipient_address,
                slot
            )
            "#,
        );

        builder.push_values(confirmations, |mut row, record| {
            row.push_bind(record.user_id)
                .push_bind(&record.wallet_address)
                .push_bind(&record.signature)
                .push_bind(&record.token_mint)
                .push_bind("")
                .push_bind(&record.trade_type)
                .push_bind(record.amount_in)
                .push_bind(record.amount_out)
                .push_bind(record.price)
                .push_bind(0i32)
                .push_bind("confirmed")
                .push_bind(Option::<String>::None)
                .push_bind(Option::<i64>::None)
                .push_bind(record.confirmed_at)
                .push_bind(Option::<String>::None)
                .push_bind(Option::<i64>::None);
        });

        builder.push(
            r#"
            ON CONFLICT (signature)
            DO UPDATE SET
                user_id = EXCLUDED.user_id,
                wallet_address = EXCLUDED.wallet_address,
                token_mint = EXCLUDED.token_mint,
                trade_type = EXCLUDED.trade_type,
                amount_in = EXCLUDED.amount_in,
                amount_out = EXCLUDED.amount_out,
                price = EXCLUDED.price,
                status = EXCLUDED.status,
                confirmed_at = EXCLUDED.confirmed_at
            "#,
        );

        builder.build().execute(executor).await?;
        Ok(())
    }

    /// Get user's trade history
    pub async fn get_user_trades(
        &self,
        user_id: Uuid,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<TradeTransaction>, sqlx::Error> {
        sqlx::query_as!(
            TradeTransaction,
            r#"
            SELECT * FROM trade_transactions
            WHERE user_id = $1
            ORDER BY created_at DESC
            LIMIT $2 OFFSET $3
            "#,
            user_id,
            limit,
            offset,
        )
        .fetch_all(&self.pool)
        .await
    }

    /// Get trade by signature
    pub async fn get_by_signature(
        &self,
        signature: &str,
    ) -> Result<Option<TradeTransaction>, sqlx::Error> {
        sqlx::query_as!(
            TradeTransaction,
            r#"
            SELECT * FROM trade_transactions
            WHERE signature = $1
            "#,
            signature,
        )
        .fetch_optional(&self.pool)
        .await
    }

    /// Get trade by signature for a specific user
    pub async fn get_by_signature_for_user(
        &self,
        user_id: Uuid,
        signature: &str,
    ) -> Result<Option<TradeTransaction>, sqlx::Error> {
        sqlx::query_as!(
            TradeTransaction,
            r#"
            SELECT * FROM trade_transactions
            WHERE signature = $1 AND user_id = $2
            "#,
            signature,
            user_id,
        )
        .fetch_optional(&self.pool)
        .await
    }

    /// Get trades for a list of signatures.
    pub async fn get_by_signatures(
        &self,
        signatures: &[String],
    ) -> Result<Vec<TradeTransaction>, sqlx::Error> {
        if signatures.is_empty() {
            return Ok(Vec::new());
        }

        sqlx::query_as::<_, TradeTransaction>(
            r#"
            SELECT * FROM trade_transactions
            WHERE signature = ANY($1)
            "#,
        )
        .bind(signatures)
        .fetch_all(&self.pool)
        .await
    }

    /// Get user's trades for a specific token
    pub async fn get_user_trades_for_token(
        &self,
        user_id: Uuid,
        token_mint: &str,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<TradeTransaction>, sqlx::Error> {
        sqlx::query_as!(
            TradeTransaction,
            r#"
            SELECT * FROM trade_transactions
            WHERE user_id = $1 AND token_mint = $2
            ORDER BY created_at DESC
            LIMIT $3 OFFSET $4
            "#,
            user_id,
            token_mint,
            limit,
            offset,
        )
        .fetch_all(&self.pool)
        .await
    }

    /// Count user's trades (for pagination)
    pub async fn count_user_trades(&self, user_id: Uuid) -> Result<i64, sqlx::Error> {
        let result = sqlx::query_scalar!(
            r#"
            SELECT COUNT(*) as "count!"
            FROM trade_transactions
            WHERE user_id = $1
            "#,
            user_id,
        )
        .fetch_one(&self.pool)
        .await?;

        Ok(result)
    }

    /// Get pending trades older than a certain age (for cleanup/retry)
    pub async fn get_stale_pending_trades(
        &self,
        older_than_seconds: i64,
    ) -> Result<Vec<TradeTransaction>, sqlx::Error> {
        sqlx::query_as!(
            TradeTransaction,
            r#"
            SELECT * FROM trade_transactions
            WHERE status = 'pending'
            AND created_at < NOW() - ($1 || ' seconds')::interval
            ORDER BY created_at ASC
            "#,
            older_than_seconds.to_string(),
        )
        .fetch_all(&self.pool)
        .await
    }

    /// Get pending trades older than a certain age with limit
    pub async fn get_stale_pending_trades_limited(
        &self,
        older_than_seconds: i64,
        limit: i64,
    ) -> Result<Vec<TradeTransaction>, sqlx::Error> {
        sqlx::query_as!(
            TradeTransaction,
            r#"
            SELECT * FROM trade_transactions
            WHERE status = 'pending'
            AND created_at < NOW() - ($1 || ' seconds')::interval
            ORDER BY created_at ASC
            LIMIT $2
            "#,
            older_than_seconds.to_string(),
            limit,
        )
        .fetch_all(&self.pool)
        .await
    }

    /// Get user's trade history with filters and keyset pagination.
    ///
    /// Uses keyset pagination (cursor-based) for efficient, consistent pagination.
    /// Cursor is encoded as (created_at, id) for stable ordering.
    ///
    /// # Arguments
    /// * `user_id` - The user's ID
    /// * `token_mint` - Optional filter by token mint address
    /// * `status` - Optional filter by status ("confirmed", "pending", "failed")
    /// * `cursor` - Optional cursor for pagination (created_at, id)
    /// * `limit` - Maximum number of results to return
    ///
    /// # Returns
    /// Tuple of (transactions, has_more)
    pub async fn get_user_trades_filtered(
        &self,
        user_id: Uuid,
        token_mint: Option<&str>,
        status: Option<&str>,
        cursor: Option<(DateTime<Utc>, Uuid)>,
        limit: i64,
    ) -> Result<(Vec<TradeTransaction>, bool), sqlx::Error> {
        let fetch_limit = limit + 1;

        let transactions = if let Some((cursor_created_at, cursor_id)) = cursor {
            sqlx::query_as!(
                TradeTransaction,
                r#"
                SELECT * FROM trade_transactions
                WHERE user_id = $1
                  AND ($2::text IS NULL OR token_mint = $2)
                  AND ($3::text IS NULL OR status = $3)
                  AND (created_at < $4 OR (created_at = $4 AND id < $5))
                ORDER BY created_at DESC, id DESC
                LIMIT $6
                "#,
                user_id,
                token_mint,
                status,
                cursor_created_at,
                cursor_id,
                fetch_limit,
            )
            .fetch_all(&self.pool)
            .await?
        } else {
            sqlx::query_as!(
                TradeTransaction,
                r#"
                SELECT * FROM trade_transactions
                WHERE user_id = $1
                  AND ($2::text IS NULL OR token_mint = $2)
                  AND ($3::text IS NULL OR status = $3)
                ORDER BY created_at DESC, id DESC
                LIMIT $4
                "#,
                user_id,
                token_mint,
                status,
                fetch_limit,
            )
            .fetch_all(&self.pool)
            .await?
        };

        let has_more = transactions.len() > limit as usize;
        let transactions: Vec<TradeTransaction> =
            transactions.into_iter().take(limit as usize).collect();

        Ok((transactions, has_more))
    }
}
