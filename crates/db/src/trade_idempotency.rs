use chrono::{DateTime, Duration, Utc};
use serde_json::Value;
use sqlx::{Pool, Postgres};
use uuid::Uuid;

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct TradeIdempotencyRecord {
    pub id: Uuid,
    pub user_id: Uuid,
    pub idempotency_key: String,
    pub request_type: String,
    pub status: String,
    pub signature: Option<String>,
    pub response_json: Option<Value>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub enum IdempotencyStartResult {
    Created(TradeIdempotencyRecord),
    Existing(TradeIdempotencyRecord),
}

#[derive(Clone)]
pub struct TradeIdempotencyStore {
    pool: Pool<Postgres>,
}

impl TradeIdempotencyStore {
    pub fn new(pool: Pool<Postgres>) -> Self {
        Self { pool }
    }

    pub async fn try_start(
        &self,
        user_id: Uuid,
        idempotency_key: &str,
        request_type: &str,
        ttl: Duration,
    ) -> Result<IdempotencyStartResult, sqlx::Error> {
        let now = Utc::now();
        let expires_at = now + ttl;

        let inserted = sqlx::query_as::<_, TradeIdempotencyRecord>(
            r#"
            INSERT INTO trade_idempotency (
                user_id,
                idempotency_key,
                request_type,
                status,
                expires_at
            ) VALUES ($1, $2, $3, 'in_progress', $4)
            RETURNING id, user_id, idempotency_key, request_type, status,
                      signature, response_json, created_at, updated_at, expires_at
            "#,
        )
        .bind(user_id)
        .bind(idempotency_key)
        .bind(request_type)
        .bind(expires_at)
        .fetch_one(&self.pool)
        .await;

        match inserted {
            Ok(record) => return Ok(IdempotencyStartResult::Created(record)),
            Err(sqlx::Error::Database(db_err)) => {
                if db_err.code().as_deref() != Some("23505") {
                    return Err(sqlx::Error::Database(db_err));
                }
            }
            Err(e) => return Err(e),
        }

        // Conflict: fetch existing record
        let existing = self
            .get_by_user_key(user_id, idempotency_key)
            .await?
            .ok_or_else(|| sqlx::Error::RowNotFound)?;

        // If expired, delete and retry insert
        if existing.expires_at <= now {
            let _ = self.delete(user_id, idempotency_key).await;
            let retry = sqlx::query_as::<_, TradeIdempotencyRecord>(
                r#"
                INSERT INTO trade_idempotency (
                    user_id,
                    idempotency_key,
                    request_type,
                    status,
                    expires_at
                ) VALUES ($1, $2, $3, 'in_progress', $4)
                RETURNING id, user_id, idempotency_key, request_type, status,
                          signature, response_json, created_at, updated_at, expires_at
                "#,
            )
            .bind(user_id)
            .bind(idempotency_key)
            .bind(request_type)
            .bind(expires_at)
            .fetch_one(&self.pool)
            .await?;

            return Ok(IdempotencyStartResult::Created(retry));
        }

        Ok(IdempotencyStartResult::Existing(existing))
    }

    pub async fn get_by_user_key(
        &self,
        user_id: Uuid,
        idempotency_key: &str,
    ) -> Result<Option<TradeIdempotencyRecord>, sqlx::Error> {
        sqlx::query_as::<_, TradeIdempotencyRecord>(
            r#"
            SELECT id, user_id, idempotency_key, request_type, status,
                   signature, response_json, created_at, updated_at, expires_at
            FROM trade_idempotency
            WHERE user_id = $1 AND idempotency_key = $2
            "#,
        )
        .bind(user_id)
        .bind(idempotency_key)
        .fetch_optional(&self.pool)
        .await
    }

    pub async fn get_by_signature(
        &self,
        signature: &str,
    ) -> Result<Option<TradeIdempotencyRecord>, sqlx::Error> {
        sqlx::query_as::<_, TradeIdempotencyRecord>(
            r#"
            SELECT id, user_id, idempotency_key, request_type, status,
                   signature, response_json, created_at, updated_at, expires_at
            FROM trade_idempotency
            WHERE signature = $1
            "#,
        )
        .bind(signature)
        .fetch_optional(&self.pool)
        .await
    }

    pub async fn set_pending(
        &self,
        user_id: Uuid,
        idempotency_key: &str,
        signature: &str,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            r#"
            UPDATE trade_idempotency
            SET status = 'pending', signature = $3, updated_at = NOW()
            WHERE user_id = $1 AND idempotency_key = $2
            "#,
        )
        .bind(user_id)
        .bind(idempotency_key)
        .bind(signature)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn set_response(
        &self,
        user_id: Uuid,
        idempotency_key: &str,
        status: &str,
        signature: &str,
        response_json: &Value,
        ttl: Duration,
    ) -> Result<(), sqlx::Error> {
        let expires_at = Utc::now() + ttl;
        sqlx::query(
            r#"
            UPDATE trade_idempotency
            SET status = $3,
                signature = $4,
                response_json = $5,
                expires_at = $6,
                updated_at = NOW()
            WHERE user_id = $1 AND idempotency_key = $2
            "#,
        )
        .bind(user_id)
        .bind(idempotency_key)
        .bind(status)
        .bind(signature)
        .bind(response_json)
        .bind(expires_at)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn set_response_by_signature(
        &self,
        signature: &str,
        status: &str,
        response_json: &Value,
        ttl: Duration,
    ) -> Result<(), sqlx::Error> {
        let expires_at = Utc::now() + ttl;
        sqlx::query(
            r#"
            UPDATE trade_idempotency
            SET status = $2,
                response_json = $3,
                expires_at = $4,
                updated_at = NOW()
            WHERE signature = $1
            "#,
        )
        .bind(signature)
        .bind(status)
        .bind(response_json)
        .bind(expires_at)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn set_status(
        &self,
        user_id: Uuid,
        idempotency_key: &str,
        status: &str,
        signature: Option<&str>,
        ttl: Duration,
    ) -> Result<(), sqlx::Error> {
        let expires_at = Utc::now() + ttl;
        sqlx::query(
            r#"
            UPDATE trade_idempotency
            SET status = $3,
                signature = COALESCE($4, signature),
                expires_at = $5,
                updated_at = NOW()
            WHERE user_id = $1 AND idempotency_key = $2
            "#,
        )
        .bind(user_id)
        .bind(idempotency_key)
        .bind(status)
        .bind(signature)
        .bind(expires_at)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn delete(&self, user_id: Uuid, idempotency_key: &str) -> Result<(), sqlx::Error> {
        sqlx::query(
            r#"
            DELETE FROM trade_idempotency
            WHERE user_id = $1 AND idempotency_key = $2
            "#,
        )
        .bind(user_id)
        .bind(idempotency_key)
        .execute(&self.pool)
        .await?;

        Ok(())
    }
}
