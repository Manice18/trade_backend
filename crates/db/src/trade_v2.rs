use chrono::{DateTime, Duration, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{Pool, Postgres, Row, Transaction};
use uuid::Uuid;

pub const TRADE_OUTBOX_NOTIFY_CHANNEL: &str = "trade_outbox_v2";

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct TradeOrderV2 {
    pub order_id: Uuid,
    pub user_id: Uuid,
    pub idempotency_key: Option<String>,
    pub token_mint: String,
    pub side: String,
    pub amount_in: Decimal,
    pub minimum_out: Decimal,
    pub expected_out: Option<Decimal>,
    pub actual_out: Option<Decimal>,
    pub status: String,
    pub lifecycle_seq: i64,
    pub signature: Option<String>,
    pub adapter: String,
    pub provider: String,
    pub quote_id: Option<String>,
    pub route_fingerprint: Option<String>,
    pub valid_until_ms: Option<i64>,
    pub token_decimals: Option<i16>,
    pub quote_asset_decimals: i16,
    pub fee_breakdown: Value,
    pub execution_constraints: Value,
    pub policy_snapshot: Value,
    pub error_class: Option<String>,
    pub retryable: Option<bool>,
    pub unsupported_reason: Option<String>,
    pub error_message: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub confirmed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct TradeOrderEventV2 {
    pub event_id: Uuid,
    pub order_id: Uuid,
    pub lifecycle_seq: i64,
    pub from_status: Option<String>,
    pub to_status: String,
    pub event_type: String,
    pub adapter: String,
    pub provider: String,
    pub quote_id: Option<String>,
    pub route_fingerprint: Option<String>,
    pub error_class: Option<String>,
    pub retryable: Option<bool>,
    pub payload: Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct TradeOutboxV2 {
    pub id: i64,
    pub order_id: Uuid,
    pub event_id: Uuid,
    pub topic: String,
    pub payload: Value,
    pub status: String,
    pub publish_attempts: i32,
    pub next_attempt_at: DateTime<Utc>,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub published_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct UserTradeDeliveryV2 {
    pub delivery_seq: i64,
    pub outbox_created_at: DateTime<Utc>,
    pub order_id: Uuid,
    pub user_id: Uuid,
    pub token_mint: String,
    pub side: String,
    pub amount_in: Decimal,
    pub minimum_out: Decimal,
    pub expected_out: Option<Decimal>,
    pub actual_out: Option<Decimal>,
    pub signature: Option<String>,
    pub adapter: String,
    pub provider: String,
    pub token_decimals: Option<i16>,
    pub quote_asset_decimals: i16,
    pub order_created_at: DateTime<Utc>,
    pub confirmed_at: Option<DateTime<Utc>>,
    pub event_id: Uuid,
    pub lifecycle_seq: i64,
    pub to_status: String,
    pub accepted_rail: Option<String>,
    pub optimistic_state: Option<String>,
    pub jito_accepted_at_ms: Option<i64>,
    pub error_class: Option<String>,
    pub retryable: Option<bool>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct TokenPolicy {
    pub mint: String,
    pub symbol: Option<String>,
    pub name: Option<String>,
    pub decimals: Option<i16>,
    pub image_url: Option<String>,
    pub tradability_status: String,
    pub unsupported_reason: Option<String>,
    pub risk_flags: Value,
    pub provider_flags: Value,
    pub market_mode: String,
    pub launchpad_source: Option<String>,
    pub execution_provider: String,
    pub data_provider: String,
    pub execution_tier: String,
    pub data_tier: String,
    pub read_provider: String,
    pub read_tier: String,
    pub primary_pair_id: Option<String>,
    pub home_feed_hot: bool,
    pub manual_hot_override: Option<bool>,
    pub manual_override_updated_at: Option<DateTime<Utc>>,
    pub is_hot: bool,
    pub source: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct TokenPolicyBootstrapRequest {
    pub mint: String,
    pub status: String,
    pub requested_at: DateTime<Utc>,
    pub last_requested_at: DateTime<Utc>,
    pub next_attempt_at: DateTime<Utc>,
    pub attempt_count: i32,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ExternalTokenSearchResult {
    pub mint: String,
    pub symbol: Option<String>,
    pub name: Option<String>,
    pub decimals: Option<i16>,
    pub image_url: Option<String>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateTradeOrderV2Params {
    pub order_id: Uuid,
    pub user_id: Uuid,
    pub idempotency_key: Option<String>,
    pub token_mint: String,
    pub side: String,
    pub amount_in: Decimal,
    pub minimum_out: Decimal,
    pub expected_out: Option<Decimal>,
    pub status: String,
    pub adapter: String,
    pub provider: String,
    pub quote_id: Option<String>,
    pub route_fingerprint: Option<String>,
    pub valid_until_ms: Option<i64>,
    pub token_decimals: Option<i16>,
    pub quote_asset_decimals: i16,
    pub fee_breakdown: Value,
    pub execution_constraints: Value,
    pub policy_snapshot: Value,
}

#[derive(Debug, Clone)]
pub struct TransitionTradeOrderV2Params {
    pub order_id: Uuid,
    pub expected_status: Option<String>,
    pub to_status: String,
    pub event_type: String,
    pub signature: Option<String>,
    pub expected_out: Option<Decimal>,
    pub actual_out: Option<Decimal>,
    pub error_class: Option<String>,
    pub retryable: Option<bool>,
    pub unsupported_reason: Option<String>,
    pub error_message: Option<String>,
    pub execution_constraints: Option<Value>,
    pub payload: Value,
}

#[derive(Debug, Clone)]
pub struct ProjectTradeOrderTransitionParams {
    pub order_id: Uuid,
    pub lifecycle_seq: i64,
    pub to_status: String,
    pub event_type: String,
    pub signature: Option<String>,
    pub expected_out: Option<Decimal>,
    pub actual_out: Option<Decimal>,
    pub error_class: Option<String>,
    pub retryable: Option<bool>,
    pub unsupported_reason: Option<String>,
    pub error_message: Option<String>,
    pub payload: Value,
    pub confirmed_at_ms: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct AutoSeedTokenPolicyParams {
    pub mint: String,
    pub symbol: Option<String>,
    pub name: Option<String>,
    pub decimals: Option<i16>,
    pub image_url: Option<String>,
    pub provider_flags: Value,
    pub market_mode: String,
    pub launchpad_source: Option<String>,
    pub execution_provider: String,
    pub data_provider: String,
    pub execution_tier: String,
    pub data_tier: String,
    pub read_provider: String,
    pub read_tier: String,
    pub primary_pair_id: Option<String>,
    pub home_feed_hot: bool,
    pub manual_hot_override: Option<bool>,
    pub manual_override_updated_at: Option<DateTime<Utc>>,
    pub is_hot: bool,
}

#[derive(Debug, Clone)]
pub struct UpsertTokenPolicyParams {
    pub mint: String,
    pub symbol: Option<String>,
    pub name: Option<String>,
    pub decimals: Option<i16>,
    pub image_url: Option<String>,
    pub tradability_status: String,
    pub unsupported_reason: Option<String>,
    pub risk_flags: Value,
    pub provider_flags: Value,
    pub market_mode: String,
    pub launchpad_source: Option<String>,
    pub execution_provider: String,
    pub data_provider: String,
    pub execution_tier: String,
    pub data_tier: String,
    pub read_provider: String,
    pub read_tier: String,
    pub primary_pair_id: Option<String>,
    pub home_feed_hot: bool,
    pub manual_hot_override: Option<bool>,
    pub manual_override_updated_at: Option<DateTime<Utc>>,
    pub is_hot: bool,
    pub source: String,
}

#[derive(Debug, Clone)]
pub struct CreateTradeOutboxParams {
    pub topic: String,
    pub payload: Value,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct SubmitOutboxBacklogStats {
    pub is_hot: bool,
    pub flow_family: String,
    pub pending_count: i64,
    pub oldest_age_ms: Option<i64>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ActiveTradeBacklogStats {
    pub is_hot: bool,
    pub flow_family: String,
    pub active_count: i64,
    pub oldest_age_ms: Option<i64>,
}

#[derive(Debug, thiserror::Error)]
pub enum TradeV2Error {
    #[error("Order not found")]
    OrderNotFound,
    #[error("Invalid state transition from {from} to {to}")]
    InvalidStateTransition { from: String, to: String },
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
}

#[derive(Clone)]
pub struct TradeV2Queries {
    pool: Pool<Postgres>,
}

impl TradeV2Queries {
    pub fn new(pool: Pool<Postgres>) -> Self {
        Self { pool }
    }

    pub async fn create_order_with_event_and_outbox(
        &self,
        params: CreateTradeOrderV2Params,
        event_payload: Value,
        outbox_topic: &str,
        outbox_payload: Value,
    ) -> Result<TradeOrderV2, TradeV2Error> {
        self.create_order_with_event_and_outboxes(
            params,
            event_payload,
            vec![CreateTradeOutboxParams {
                topic: outbox_topic.to_string(),
                payload: outbox_payload,
            }],
        )
        .await
    }

    pub async fn create_order_with_event_and_outboxes(
        &self,
        params: CreateTradeOrderV2Params,
        event_payload: Value,
        outboxes: Vec<CreateTradeOutboxParams>,
    ) -> Result<TradeOrderV2, TradeV2Error> {
        let mut tx = self.pool.begin().await?;

        let order = sqlx::query_as::<_, TradeOrderV2>(
            r#"
            INSERT INTO trade_orders_v2 (
                order_id, user_id, idempotency_key, token_mint, side,
                amount_in, minimum_out, expected_out, status, lifecycle_seq,
                adapter, provider, quote_id, route_fingerprint, valid_until_ms,
                token_decimals, quote_asset_decimals,
                fee_breakdown, execution_constraints, policy_snapshot
            ) VALUES (
                $1, $2, $3, $4, $5,
                $6, $7, $8, $9, 1,
                $10, $11, $12, $13, $14,
                $15, $16,
                $17, $18, $19
            )
            RETURNING *
            "#,
        )
        .bind(params.order_id)
        .bind(params.user_id)
        .bind(params.idempotency_key)
        .bind(params.token_mint)
        .bind(params.side)
        .bind(params.amount_in)
        .bind(params.minimum_out)
        .bind(params.expected_out)
        .bind(params.status)
        .bind(params.adapter)
        .bind(params.provider)
        .bind(params.quote_id)
        .bind(params.route_fingerprint)
        .bind(params.valid_until_ms)
        .bind(params.token_decimals)
        .bind(params.quote_asset_decimals)
        .bind(params.fee_breakdown)
        .bind(params.execution_constraints)
        .bind(params.policy_snapshot)
        .fetch_one(&mut *tx)
        .await?;

        let event = sqlx::query_as::<_, TradeOrderEventV2>(
            r#"
            INSERT INTO trade_order_events_v2 (
                order_id, lifecycle_seq, from_status, to_status,
                event_type, adapter, provider, quote_id, route_fingerprint,
                payload
            ) VALUES ($1, 1, NULL, $2, $3, $4, $5, $6, $7, $8)
            RETURNING *
            "#,
        )
        .bind(order.order_id)
        .bind(order.status.clone())
        .bind("queued")
        .bind(order.adapter.clone())
        .bind(order.provider.clone())
        .bind(order.quote_id.clone())
        .bind(order.route_fingerprint.clone())
        .bind(event_payload)
        .fetch_one(&mut *tx)
        .await?;

        for outbox in outboxes {
            let outbox_id = sqlx::query_scalar::<_, i64>(
                r#"
                INSERT INTO trade_outbox_v2 (order_id, event_id, topic, payload, status)
                VALUES ($1, $2, $3, $4, 'pending')
                RETURNING id
                "#,
            )
            .bind(order.order_id)
            .bind(event.event_id)
            .bind(outbox.topic)
            .bind(outbox.payload)
            .fetch_one(&mut *tx)
            .await?;

            sqlx::query("SELECT pg_notify($1, $2)")
                .bind(TRADE_OUTBOX_NOTIFY_CHANNEL)
                .bind(outbox_id.to_string())
                .execute(&mut *tx)
                .await?;
        }

        tx.commit().await?;
        Ok(order)
    }

    pub async fn transition_order_with_event_and_outbox(
        &self,
        params: TransitionTradeOrderV2Params,
        outbox_topic: &str,
        outbox_payload: Value,
    ) -> Result<TradeOrderV2, TradeV2Error> {
        let mut tx = self.pool.begin().await?;

        let current = sqlx::query_as::<_, TradeOrderV2>(
            "SELECT * FROM trade_orders_v2 WHERE order_id = $1 FOR UPDATE",
        )
        .bind(params.order_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(TradeV2Error::OrderNotFound)?;

        if let Some(expected) = params.expected_status.as_ref() {
            if &current.status != expected {
                return Err(TradeV2Error::InvalidStateTransition {
                    from: current.status,
                    to: params.to_status,
                });
            }
        }

        let next_seq = current.lifecycle_seq + 1;

        let updated = sqlx::query_as::<_, TradeOrderV2>(
            r#"
            UPDATE trade_orders_v2
            SET status = $2,
                lifecycle_seq = $3,
                signature = COALESCE($4, signature),
                expected_out = COALESCE($5, expected_out),
                actual_out = COALESCE($6, actual_out),
                error_class = $7,
                retryable = $8,
                unsupported_reason = $9,
                error_message = $10,
                execution_constraints = COALESCE($11, execution_constraints),
                updated_at = NOW(),
                confirmed_at = CASE WHEN $2 = 'confirmed' THEN NOW() ELSE confirmed_at END
            WHERE order_id = $1
            RETURNING *
            "#,
        )
        .bind(params.order_id)
        .bind(params.to_status.clone())
        .bind(next_seq)
        .bind(params.signature.clone())
        .bind(params.expected_out)
        .bind(params.actual_out)
        .bind(params.error_class.clone())
        .bind(params.retryable)
        .bind(params.unsupported_reason.clone())
        .bind(params.error_message.clone())
        .bind(params.execution_constraints.clone())
        .fetch_one(&mut *tx)
        .await?;

        let event = sqlx::query_as::<_, TradeOrderEventV2>(
            r#"
            INSERT INTO trade_order_events_v2 (
                order_id, lifecycle_seq, from_status, to_status,
                event_type, adapter, provider, quote_id, route_fingerprint,
                error_class, retryable, payload
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            RETURNING *
            "#,
        )
        .bind(updated.order_id)
        .bind(updated.lifecycle_seq)
        .bind(current.status)
        .bind(updated.status.clone())
        .bind(params.event_type)
        .bind(updated.adapter.clone())
        .bind(updated.provider.clone())
        .bind(updated.quote_id.clone())
        .bind(updated.route_fingerprint.clone())
        .bind(params.error_class)
        .bind(params.retryable)
        .bind(params.payload)
        .fetch_one(&mut *tx)
        .await?;

        let outbox_id = sqlx::query_scalar::<_, i64>(
            r#"
            INSERT INTO trade_outbox_v2 (order_id, event_id, topic, payload, status)
            VALUES ($1, $2, $3, $4, 'pending')
            RETURNING id
            "#,
        )
        .bind(updated.order_id)
        .bind(event.event_id)
        .bind(outbox_topic)
        .bind(outbox_payload)
        .fetch_one(&mut *tx)
        .await?;

        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(TRADE_OUTBOX_NOTIFY_CHANNEL)
            .bind(outbox_id.to_string())
            .execute(&mut *tx)
            .await?;

        tx.commit().await?;
        Ok(updated)
    }

    pub async fn project_create_order_with_event_and_outbox(
        &self,
        params: CreateTradeOrderV2Params,
        event_payload: Value,
        outbox_topic: &str,
        outbox_payload: Value,
    ) -> Result<Option<TradeOrderV2>, TradeV2Error> {
        let mut tx = self.pool.begin().await?;
        let maybe_order = self
            .project_create_order_with_event_and_outbox_in_tx(
                &mut tx,
                params,
                event_payload,
                outbox_topic,
                outbox_payload,
            )
            .await?;

        tx.commit().await?;
        Ok(maybe_order)
    }

    pub async fn repair_missing_projected_order(
        &self,
        params: CreateTradeOrderV2Params,
        lifecycle_seq: i64,
        signature: Option<String>,
        created_at_ms: i64,
    ) -> Result<TradeOrderV2, TradeV2Error> {
        let mut tx = self.pool.begin().await?;
        let order = self
            .repair_missing_projected_order_in_tx(
                &mut tx,
                params,
                lifecycle_seq,
                signature,
                created_at_ms,
            )
            .await?;

        tx.commit().await?;
        Ok(order)
    }

    pub async fn project_transition_order_with_event_and_outbox(
        &self,
        params: ProjectTradeOrderTransitionParams,
        outbox_topic: &str,
        outbox_payload: Value,
    ) -> Result<Option<TradeOrderV2>, TradeV2Error> {
        let mut tx = self.pool.begin().await?;
        let updated = self
            .project_transition_order_with_event_and_outbox_in_tx(
                &mut tx,
                params,
                outbox_topic,
                outbox_payload,
            )
            .await?;

        tx.commit().await?;
        Ok(updated)
    }

    pub async fn project_create_orders_with_event_and_outbox_batch(
        &self,
        entries: Vec<(CreateTradeOrderV2Params, Value, String, Value)>,
    ) -> Result<usize, TradeV2Error> {
        if entries.is_empty() {
            return Ok(0);
        }

        let mut tx = self.pool.begin().await?;
        let mut applied = 0usize;
        for (params, event_payload, outbox_topic, outbox_payload) in entries {
            if self
                .project_create_order_with_event_and_outbox_in_tx(
                    &mut tx,
                    params,
                    event_payload,
                    &outbox_topic,
                    outbox_payload,
                )
                .await?
                .is_some()
            {
                applied = applied.saturating_add(1);
            }
        }
        tx.commit().await?;
        Ok(applied)
    }

    pub async fn project_transition_orders_with_event_and_outbox_batch(
        &self,
        entries: Vec<(ProjectTradeOrderTransitionParams, String, Value)>,
    ) -> Result<usize, TradeV2Error> {
        if entries.is_empty() {
            return Ok(0);
        }

        let mut tx = self.pool.begin().await?;
        let mut applied = 0usize;
        for (params, outbox_topic, outbox_payload) in entries {
            if self
                .project_transition_order_with_event_and_outbox_in_tx(
                    &mut tx,
                    params,
                    &outbox_topic,
                    outbox_payload,
                )
                .await?
                .is_some()
            {
                applied = applied.saturating_add(1);
            }
        }
        tx.commit().await?;
        Ok(applied)
    }

    async fn project_create_order_with_event_and_outbox_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        params: CreateTradeOrderV2Params,
        event_payload: Value,
        outbox_topic: &str,
        outbox_payload: Value,
    ) -> Result<Option<TradeOrderV2>, TradeV2Error> {
        let maybe_order = sqlx::query_as::<_, TradeOrderV2>(
            r#"
            INSERT INTO trade_orders_v2 (
                order_id, user_id, idempotency_key, token_mint, side,
                amount_in, minimum_out, expected_out, status, lifecycle_seq,
                adapter, provider, quote_id, route_fingerprint, valid_until_ms,
                token_decimals, quote_asset_decimals,
                fee_breakdown, execution_constraints, policy_snapshot
            ) VALUES (
                $1, $2, $3, $4, $5,
                $6, $7, $8, $9, 1,
                $10, $11, $12, $13, $14,
                $15, $16,
                $17, $18, $19
            )
            ON CONFLICT (order_id) DO NOTHING
            RETURNING *
            "#,
        )
        .bind(params.order_id)
        .bind(params.user_id)
        .bind(params.idempotency_key)
        .bind(params.token_mint)
        .bind(params.side)
        .bind(params.amount_in)
        .bind(params.minimum_out)
        .bind(params.expected_out)
        .bind(params.status)
        .bind(params.adapter)
        .bind(params.provider)
        .bind(params.quote_id)
        .bind(params.route_fingerprint)
        .bind(params.valid_until_ms)
        .bind(params.token_decimals)
        .bind(params.quote_asset_decimals)
        .bind(params.fee_breakdown)
        .bind(params.execution_constraints)
        .bind(params.policy_snapshot)
        .fetch_optional(&mut **tx)
        .await?;

        let Some(order) = maybe_order else {
            return Ok(None);
        };

        let event = sqlx::query_as::<_, TradeOrderEventV2>(
            r#"
            INSERT INTO trade_order_events_v2 (
                order_id, lifecycle_seq, from_status, to_status,
                event_type, adapter, provider, quote_id, route_fingerprint,
                payload
            ) VALUES ($1, 1, NULL, $2, $3, $4, $5, $6, $7, $8)
            RETURNING *
            "#,
        )
        .bind(order.order_id)
        .bind(order.status.clone())
        .bind("queued")
        .bind(order.adapter.clone())
        .bind(order.provider.clone())
        .bind(order.quote_id.clone())
        .bind(order.route_fingerprint.clone())
        .bind(event_payload)
        .fetch_one(&mut **tx)
        .await?;

        let outbox_id = sqlx::query_scalar::<_, i64>(
            r#"
            INSERT INTO trade_outbox_v2 (order_id, event_id, topic, payload, status)
            VALUES ($1, $2, $3, $4, 'pending')
            RETURNING id
            "#,
        )
        .bind(order.order_id)
        .bind(event.event_id)
        .bind(outbox_topic)
        .bind(outbox_payload)
        .fetch_one(&mut **tx)
        .await?;

        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(TRADE_OUTBOX_NOTIFY_CHANNEL)
            .bind(outbox_id.to_string())
            .execute(&mut **tx)
            .await?;

        Ok(Some(order))
    }

    async fn repair_missing_projected_order_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        params: CreateTradeOrderV2Params,
        lifecycle_seq: i64,
        signature: Option<String>,
        created_at_ms: i64,
    ) -> Result<TradeOrderV2, TradeV2Error> {
        if let Some(existing) = sqlx::query_as::<_, TradeOrderV2>(
            "SELECT * FROM trade_orders_v2 WHERE order_id = $1 FOR UPDATE",
        )
        .bind(params.order_id)
        .fetch_optional(&mut **tx)
        .await?
        {
            return Ok(existing);
        }

        let created_at =
            chrono::DateTime::<Utc>::from_timestamp_millis(created_at_ms).unwrap_or_else(Utc::now);

        let order = sqlx::query_as::<_, TradeOrderV2>(
            r#"
            INSERT INTO trade_orders_v2 (
                order_id, user_id, idempotency_key, token_mint, side,
                amount_in, minimum_out, expected_out, actual_out, status, lifecycle_seq,
                signature, adapter, provider, quote_id, route_fingerprint, valid_until_ms,
                token_decimals, quote_asset_decimals,
                fee_breakdown, execution_constraints, policy_snapshot,
                error_class, retryable, unsupported_reason, error_message,
                created_at, updated_at, confirmed_at
            ) VALUES (
                $1, $2, $3, $4, $5,
                $6, $7, $8, NULL, $9, $10,
                $11, $12, $13, $14, $15, $16,
                $17, $18,
                $19, $20, $21,
                NULL, NULL, NULL, NULL,
                $22, $22, NULL
            )
            RETURNING *
            "#,
        )
        .bind(params.order_id)
        .bind(params.user_id)
        .bind(params.idempotency_key)
        .bind(params.token_mint)
        .bind(params.side)
        .bind(params.amount_in)
        .bind(params.minimum_out)
        .bind(params.expected_out)
        .bind(params.status)
        .bind(lifecycle_seq)
        .bind(signature)
        .bind(params.adapter)
        .bind(params.provider)
        .bind(params.quote_id)
        .bind(params.route_fingerprint)
        .bind(params.valid_until_ms)
        .bind(params.token_decimals)
        .bind(params.quote_asset_decimals)
        .bind(params.fee_breakdown)
        .bind(params.execution_constraints)
        .bind(params.policy_snapshot)
        .bind(created_at)
        .fetch_one(&mut **tx)
        .await?;

        Ok(order)
    }

    async fn project_transition_order_with_event_and_outbox_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        params: ProjectTradeOrderTransitionParams,
        outbox_topic: &str,
        outbox_payload: Value,
    ) -> Result<Option<TradeOrderV2>, TradeV2Error> {
        let current = sqlx::query_as::<_, TradeOrderV2>(
            "SELECT * FROM trade_orders_v2 WHERE order_id = $1 FOR UPDATE",
        )
        .bind(params.order_id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(TradeV2Error::OrderNotFound)?;

        if current.lifecycle_seq >= params.lifecycle_seq {
            return Ok(None);
        }

        if current.lifecycle_seq + 1 < params.lifecycle_seq {
            return Ok(None);
        }

        let confirmed_at = params
            .confirmed_at_ms
            .and_then(chrono::DateTime::<Utc>::from_timestamp_millis);

        let updated = sqlx::query_as::<_, TradeOrderV2>(
            r#"
            UPDATE trade_orders_v2
            SET status = $2,
                lifecycle_seq = $3,
                signature = COALESCE($4, signature),
                expected_out = COALESCE($5, expected_out),
                actual_out = COALESCE($6, actual_out),
                error_class = $7,
                retryable = $8,
                unsupported_reason = $9,
                error_message = $10,
                updated_at = NOW(),
                confirmed_at = CASE
                    WHEN $11 IS NOT NULL THEN $11
                    WHEN $2 = 'confirmed' THEN NOW()
                    ELSE confirmed_at
                END
            WHERE order_id = $1
            RETURNING *
            "#,
        )
        .bind(params.order_id)
        .bind(params.to_status.clone())
        .bind(params.lifecycle_seq)
        .bind(params.signature.clone())
        .bind(params.expected_out)
        .bind(params.actual_out)
        .bind(params.error_class.clone())
        .bind(params.retryable)
        .bind(params.unsupported_reason.clone())
        .bind(params.error_message.clone())
        .bind(confirmed_at)
        .fetch_one(&mut **tx)
        .await?;

        let event = sqlx::query_as::<_, TradeOrderEventV2>(
            r#"
            INSERT INTO trade_order_events_v2 (
                order_id, lifecycle_seq, from_status, to_status,
                event_type, adapter, provider, quote_id, route_fingerprint,
                error_class, retryable, payload
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            RETURNING *
            "#,
        )
        .bind(updated.order_id)
        .bind(updated.lifecycle_seq)
        .bind(current.status)
        .bind(updated.status.clone())
        .bind(params.event_type)
        .bind(updated.adapter.clone())
        .bind(updated.provider.clone())
        .bind(updated.quote_id.clone())
        .bind(updated.route_fingerprint.clone())
        .bind(params.error_class)
        .bind(params.retryable)
        .bind(params.payload)
        .fetch_one(&mut **tx)
        .await?;

        let outbox_id = sqlx::query_scalar::<_, i64>(
            r#"
            INSERT INTO trade_outbox_v2 (order_id, event_id, topic, payload, status)
            VALUES ($1, $2, $3, $4, 'pending')
            RETURNING id
            "#,
        )
        .bind(updated.order_id)
        .bind(event.event_id)
        .bind(outbox_topic)
        .bind(outbox_payload)
        .fetch_one(&mut **tx)
        .await?;

        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(TRADE_OUTBOX_NOTIFY_CHANNEL)
            .bind(outbox_id.to_string())
            .execute(&mut **tx)
            .await?;

        Ok(Some(updated))
    }

    pub async fn get_order(&self, order_id: Uuid) -> Result<Option<TradeOrderV2>, sqlx::Error> {
        sqlx::query_as::<_, TradeOrderV2>("SELECT * FROM trade_orders_v2 WHERE order_id = $1")
            .bind(order_id)
            .fetch_optional(&self.pool)
            .await
    }

    pub async fn get_order_for_user(
        &self,
        user_id: Uuid,
        order_id: Uuid,
    ) -> Result<Option<TradeOrderV2>, sqlx::Error> {
        sqlx::query_as::<_, TradeOrderV2>(
            "SELECT * FROM trade_orders_v2 WHERE user_id = $1 AND order_id = $2",
        )
        .bind(user_id)
        .bind(order_id)
        .fetch_optional(&self.pool)
        .await
    }

    pub async fn update_actual_out(
        &self,
        order_id: Uuid,
        actual_out: Decimal,
    ) -> Result<Option<TradeOrderV2>, sqlx::Error> {
        sqlx::query_as::<_, TradeOrderV2>(
            r#"
            UPDATE trade_orders_v2
            SET actual_out = $2,
                updated_at = NOW()
            WHERE order_id = $1
            RETURNING *
            "#,
        )
        .bind(order_id)
        .bind(actual_out)
        .fetch_optional(&self.pool)
        .await
    }

    pub async fn get_order_by_user_idempotency(
        &self,
        user_id: Uuid,
        idempotency_key: &str,
    ) -> Result<Option<TradeOrderV2>, sqlx::Error> {
        sqlx::query_as::<_, TradeOrderV2>(
            "SELECT * FROM trade_orders_v2 WHERE user_id = $1 AND idempotency_key = $2",
        )
        .bind(user_id)
        .bind(idempotency_key)
        .fetch_optional(&self.pool)
        .await
    }

    pub async fn list_events_after_seq(
        &self,
        order_id: Uuid,
        after_seq: i64,
        limit: i64,
    ) -> Result<Vec<TradeOrderEventV2>, sqlx::Error> {
        sqlx::query_as::<_, TradeOrderEventV2>(
            r#"
            SELECT *
            FROM trade_order_events_v2
            WHERE order_id = $1 AND lifecycle_seq > $2
            ORDER BY lifecycle_seq ASC
            LIMIT $3
            "#,
        )
        .bind(order_id)
        .bind(after_seq)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
    }

    pub async fn get_event(
        &self,
        event_id: Uuid,
    ) -> Result<Option<TradeOrderEventV2>, sqlx::Error> {
        sqlx::query_as::<_, TradeOrderEventV2>(
            "SELECT * FROM trade_order_events_v2 WHERE event_id = $1",
        )
        .bind(event_id)
        .fetch_optional(&self.pool)
        .await
    }

    pub async fn claim_due_outbox_for_topic(
        &self,
        topic: &str,
        limit: i64,
        processing_timeout: Duration,
    ) -> Result<Vec<TradeOutboxV2>, sqlx::Error> {
        let timeout_secs = processing_timeout.num_seconds().max(1);
        sqlx::query_as::<_, TradeOutboxV2>(
            r#"
            WITH due AS (
                SELECT id
                FROM trade_outbox_v2
                WHERE topic = $1
                  AND (
                        (status IN ('pending', 'failed') AND next_attempt_at <= NOW())
                        OR (
                            status = 'processing'
                            AND updated_at <= NOW() - ($3 * INTERVAL '1 second')
                        )
                      )
                ORDER BY id ASC
                LIMIT $2
                FOR UPDATE SKIP LOCKED
            )
            UPDATE trade_outbox_v2 ob
            SET status = 'processing',
                updated_at = NOW()
            FROM due
            WHERE ob.id = due.id
            RETURNING ob.*
            "#,
        )
        .bind(topic)
        .bind(limit)
        .bind(timeout_secs)
        .fetch_all(&self.pool)
        .await
    }

    pub async fn get_submit_outbox_backlog_stats(
        &self,
    ) -> Result<Vec<SubmitOutboxBacklogStats>, sqlx::Error> {
        sqlx::query_as::<_, SubmitOutboxBacklogStats>(
            r#"
            SELECT
                COALESCE((payload->>'is_hot')::boolean, false) AS is_hot,
                COALESCE(
                    payload->>'flow_family',
                    CASE
                        WHEN COALESCE(payload->>'provider', '') = 'jupiter'
                             OR COALESCE(payload->>'adapter', '') LIKE 'jupiter%'
                            THEN 'jupiter_managed'
                        WHEN COALESCE((payload->>'is_hot')::boolean, false)
                            THEN 'stm_hot'
                        ELSE 'stm_cold'
                    END
                ) AS flow_family,
                COUNT(*)::bigint AS pending_count,
                MAX(GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (NOW() - created_at)) * 1000)))::bigint AS oldest_age_ms
            FROM trade_outbox_v2
            WHERE topic = 'trade.submit.requested'
              AND status IN ('pending', 'failed')
            GROUP BY
                COALESCE((payload->>'is_hot')::boolean, false),
                COALESCE(
                    payload->>'flow_family',
                    CASE
                        WHEN COALESCE(payload->>'provider', '') = 'jupiter'
                             OR COALESCE(payload->>'adapter', '') LIKE 'jupiter%'
                            THEN 'jupiter_managed'
                        WHEN COALESCE((payload->>'is_hot')::boolean, false)
                            THEN 'stm_hot'
                        ELSE 'stm_cold'
                    END
                )
            "#
        )
        .fetch_all(&self.pool)
        .await
    }

    pub async fn get_active_trade_backlog_stats(
        &self,
    ) -> Result<Vec<ActiveTradeBacklogStats>, sqlx::Error> {
        sqlx::query_as::<_, ActiveTradeBacklogStats>(
            r#"
            SELECT
                COALESCE((execution_constraints->>'is_hot')::boolean, false) AS is_hot,
                COALESCE(
                    execution_constraints->>'flow_family',
                    CASE
                        WHEN COALESCE(provider, '') = 'jupiter'
                             OR COALESCE(adapter, '') LIKE 'jupiter%'
                            THEN 'jupiter_managed'
                        WHEN COALESCE((execution_constraints->>'is_hot')::boolean, false)
                            THEN 'stm_hot'
                        ELSE 'stm_cold'
                    END
                ) AS flow_family,
                COUNT(*)::bigint AS active_count,
                MAX(
                    GREATEST(
                        0,
                        FLOOR(
                            EXTRACT(
                                EPOCH FROM (
                                    NOW() - COALESCE(confirmed_at, updated_at, created_at)
                                )
                            ) * 1000
                        )
                    )
                )::bigint AS oldest_age_ms
            FROM trade_orders_v2
            WHERE status IN ('queued', 'pending')
            GROUP BY
                COALESCE((execution_constraints->>'is_hot')::boolean, false),
                COALESCE(
                    execution_constraints->>'flow_family',
                    CASE
                        WHEN COALESCE(provider, '') = 'jupiter'
                             OR COALESCE(adapter, '') LIKE 'jupiter%'
                            THEN 'jupiter_managed'
                        WHEN COALESCE((execution_constraints->>'is_hot')::boolean, false)
                            THEN 'stm_hot'
                        ELSE 'stm_cold'
                    END
                )
            "#,
        )
        .fetch_all(&self.pool)
        .await
    }

    pub async fn list_user_delivery_events_after(
        &self,
        user_id: Uuid,
        after_delivery_seq: i64,
        limit: i64,
    ) -> Result<Vec<UserTradeDeliveryV2>, sqlx::Error> {
        sqlx::query_as::<_, UserTradeDeliveryV2>(
            r#"
            SELECT
                ob.id AS delivery_seq,
                ob.created_at AS outbox_created_at,
                o.order_id,
                o.user_id,
                o.token_mint,
                o.side,
                o.amount_in,
                o.minimum_out,
                o.expected_out,
                o.actual_out,
                o.signature,
                o.adapter,
                o.provider,
                o.token_decimals,
                o.quote_asset_decimals,
                o.created_at AS order_created_at,
                o.confirmed_at,
                e.event_id,
                e.lifecycle_seq,
                e.to_status,
                COALESCE(ob.payload ->> 'accepted_rail', e.payload ->> 'accepted_rail') AS accepted_rail,
                COALESCE(ob.payload ->> 'optimistic_state', e.payload ->> 'optimistic_state') AS optimistic_state,
                COALESCE(
                    NULLIF(ob.payload ->> 'jito_accepted_at_ms', '')::bigint,
                    NULLIF(e.payload ->> 'jito_accepted_at_ms', '')::bigint
                ) AS jito_accepted_at_ms,
                e.error_class,
                e.retryable
            FROM trade_outbox_v2 ob
            INNER JOIN trade_orders_v2 o ON o.order_id = ob.order_id
            INNER JOIN trade_order_events_v2 e ON e.event_id = ob.event_id
            WHERE o.user_id = $1
              AND ob.topic = 'trade.order.lifecycle'
              AND ob.id > $2
            ORDER BY ob.id ASC
            LIMIT $3
            "#,
        )
        .bind(user_id)
        .bind(after_delivery_seq)
        .bind(limit.max(1))
        .fetch_all(&self.pool)
        .await
    }

    pub async fn list_recent_user_transaction_snapshot(
        &self,
        user_id: Uuid,
        limit: i64,
    ) -> Result<Vec<UserTradeDeliveryV2>, sqlx::Error> {
        sqlx::query_as::<_, UserTradeDeliveryV2>(
            r#"
            WITH latest_per_order AS (
                SELECT DISTINCT ON (o.order_id)
                    ob.id AS delivery_seq,
                    ob.created_at AS outbox_created_at,
                    o.order_id,
                    o.user_id,
                    o.token_mint,
                    o.side,
                    o.amount_in,
                    o.minimum_out,
                    o.expected_out,
                    o.actual_out,
                    o.signature,
                    o.adapter,
                    o.provider,
                    o.token_decimals,
                    o.quote_asset_decimals,
                    o.created_at AS order_created_at,
                    o.confirmed_at,
                    e.event_id,
                    e.lifecycle_seq,
                    e.to_status,
                    COALESCE(ob.payload ->> 'accepted_rail', e.payload ->> 'accepted_rail') AS accepted_rail,
                    COALESCE(ob.payload ->> 'optimistic_state', e.payload ->> 'optimistic_state') AS optimistic_state,
                    COALESCE(
                        NULLIF(ob.payload ->> 'jito_accepted_at_ms', '')::bigint,
                        NULLIF(e.payload ->> 'jito_accepted_at_ms', '')::bigint
                    ) AS jito_accepted_at_ms,
                    e.error_class,
                    e.retryable
                FROM trade_orders_v2 o
                INNER JOIN trade_outbox_v2 ob ON ob.order_id = o.order_id
                INNER JOIN trade_order_events_v2 e ON e.event_id = ob.event_id
                WHERE o.user_id = $1
                  AND ob.topic = 'trade.order.lifecycle'
                ORDER BY o.order_id, ob.id DESC
            )
            SELECT *
            FROM latest_per_order
            ORDER BY delivery_seq DESC
            LIMIT $2
            "#,
        )
        .bind(user_id)
        .bind(limit.max(1))
        .fetch_all(&self.pool)
        .await
    }

    pub async fn get_latest_user_delivery_seq(
        &self,
        user_id: Uuid,
    ) -> Result<Option<i64>, sqlx::Error> {
        let row = sqlx::query(
            r#"
            SELECT MAX(ob.id) AS seq
            FROM trade_outbox_v2 ob
            INNER JOIN trade_orders_v2 o ON o.order_id = ob.order_id
            WHERE o.user_id = $1
              AND ob.topic = 'trade.order.lifecycle'
            "#,
        )
        .bind(user_id)
        .fetch_one(&self.pool)
        .await?;

        Ok(row.try_get::<Option<i64>, _>("seq")?)
    }

    pub async fn mark_outbox_published(&self, id: i64) -> Result<(), sqlx::Error> {
        sqlx::query(
            r#"
            UPDATE trade_outbox_v2
            SET status = 'published',
                published_at = NOW(),
                updated_at = NOW(),
                last_error = NULL
            WHERE id = $1
              AND status = 'processing'
            "#,
        )
        .bind(id)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn mark_outbox_failed_retry(
        &self,
        id: i64,
        error: &str,
        retry_in: Duration,
    ) -> Result<(), sqlx::Error> {
        let next_retry = Utc::now() + retry_in;
        sqlx::query(
            r#"
            UPDATE trade_outbox_v2
            SET status = 'failed',
                publish_attempts = publish_attempts + 1,
                last_error = $2,
                next_attempt_at = $3,
                updated_at = NOW()
            WHERE id = $1
              AND status = 'processing'
            "#,
        )
        .bind(id)
        .bind(error)
        .bind(next_retry)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn get_token_policy(&self, mint: &str) -> Result<Option<TokenPolicy>, sqlx::Error> {
        sqlx::query_as::<_, TokenPolicy>("SELECT * FROM token_policy WHERE mint = $1")
            .bind(mint)
            .fetch_optional(&self.pool)
            .await
    }

    pub async fn enqueue_token_policy_bootstrap_request(
        &self,
        mint: &str,
    ) -> Result<TokenPolicyBootstrapRequest, sqlx::Error> {
        sqlx::query_as::<_, TokenPolicyBootstrapRequest>(
            r#"
            INSERT INTO token_policy_bootstrap_requests (
                mint,
                status,
                requested_at,
                last_requested_at,
                next_attempt_at,
                attempt_count,
                last_error
            ) VALUES ($1, 'pending', NOW(), NOW(), NOW(), 0, NULL)
            ON CONFLICT (mint) DO UPDATE
            SET status = CASE
                    WHEN token_policy_bootstrap_requests.status = 'processing'
                    THEN token_policy_bootstrap_requests.status
                    ELSE 'pending'
                END,
                last_requested_at = NOW(),
                next_attempt_at = CASE
                    WHEN token_policy_bootstrap_requests.status = 'processing'
                    THEN token_policy_bootstrap_requests.next_attempt_at
                    ELSE NOW()
                END,
                last_error = CASE
                    WHEN token_policy_bootstrap_requests.status = 'processing'
                    THEN token_policy_bootstrap_requests.last_error
                    ELSE NULL
                END,
                updated_at = NOW()
            RETURNING *
            "#,
        )
        .bind(mint)
        .fetch_one(&self.pool)
        .await
    }

    pub async fn claim_token_policy_bootstrap_requests(
        &self,
        limit: i64,
    ) -> Result<Vec<TokenPolicyBootstrapRequest>, sqlx::Error> {
        sqlx::query_as::<_, TokenPolicyBootstrapRequest>(
            r#"
            WITH due AS (
                SELECT mint
                FROM token_policy_bootstrap_requests
                WHERE status = 'pending'
                  AND next_attempt_at <= NOW()
                ORDER BY last_requested_at ASC
                LIMIT $1
                FOR UPDATE SKIP LOCKED
            )
            UPDATE token_policy_bootstrap_requests requests
            SET status = 'processing',
                attempt_count = requests.attempt_count + 1,
                updated_at = NOW()
            FROM due
            WHERE requests.mint = due.mint
            RETURNING requests.*
            "#,
        )
        .bind(limit.max(1))
        .fetch_all(&self.pool)
        .await
    }

    pub async fn complete_token_policy_bootstrap_request(
        &self,
        mint: &str,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            r#"
            DELETE FROM token_policy_bootstrap_requests
            WHERE mint = $1
            "#,
        )
        .bind(mint)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn retry_token_policy_bootstrap_request(
        &self,
        mint: &str,
        last_error: &str,
        retry_after: Duration,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            r#"
            UPDATE token_policy_bootstrap_requests
            SET status = 'pending',
                next_attempt_at = NOW() + $2::interval,
                last_error = $3,
                updated_at = NOW()
            WHERE mint = $1
            "#,
        )
        .bind(mint)
        .bind(format!("{} seconds", retry_after.num_seconds().max(1)))
        .bind(last_error)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn list_cold_active_tokens(&self, limit: i64) -> Result<Vec<String>, sqlx::Error> {
        let rows = sqlx::query(
            r#"
            SELECT mint
            FROM token_policy
            WHERE tradability_status = 'active'
              AND NOT (
                    home_feed_hot = TRUE
                    OR manual_hot_override = TRUE
                    OR (manual_hot_override IS NULL AND is_hot = TRUE)
                  )
            ORDER BY updated_at DESC
            LIMIT $1
            "#,
        )
        .bind(limit.max(1))
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .map(|row| row.get::<String, _>("mint"))
            .collect())
    }

    pub async fn list_hot_active_tokens(&self, limit: i64) -> Result<Vec<String>, sqlx::Error> {
        let rows = sqlx::query(
            r#"
            SELECT mint
            FROM token_policy
            WHERE tradability_status = 'active'
              AND (
                    home_feed_hot = TRUE
                    OR
                    manual_hot_override = TRUE
                    OR (manual_hot_override IS NULL AND is_hot = TRUE)
                  )
            ORDER BY updated_at DESC
            LIMIT $1
            "#,
        )
        .bind(limit.max(1))
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .map(|row| row.get::<String, _>("mint"))
            .collect())
    }

    pub async fn auto_seed_token_policy(
        &self,
        params: AutoSeedTokenPolicyParams,
    ) -> Result<TokenPolicy, sqlx::Error> {
        if let Some(existing) = self.get_token_policy(&params.mint).await? {
            return Ok(existing);
        }

        let risk_flags = json!(["auto_seeded", "unverified_metadata"]);

        sqlx::query_as::<_, TokenPolicy>(
            r#"
            INSERT INTO token_policy (
                mint, symbol, name, decimals, image_url,
                tradability_status, unsupported_reason, risk_flags,
                provider_flags, market_mode, launchpad_source, execution_provider,
                data_provider, execution_tier, data_tier, read_provider, read_tier,
                primary_pair_id, home_feed_hot, manual_hot_override, manual_override_updated_at, is_hot, source
            ) VALUES ($1, $2, $3, $4, $5, 'active', NULL, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, 'auto_seed')
            ON CONFLICT (mint) DO UPDATE
            SET updated_at = NOW()
            RETURNING *
            "#,
        )
        .bind(params.mint)
        .bind(params.symbol)
        .bind(params.name)
        .bind(params.decimals)
        .bind(params.image_url)
        .bind(risk_flags)
        .bind(params.provider_flags)
        .bind(params.market_mode)
        .bind(params.launchpad_source)
        .bind(params.execution_provider)
        .bind(params.data_provider)
        .bind(params.execution_tier)
        .bind(params.data_tier)
        .bind(params.read_provider)
        .bind(params.read_tier)
        .bind(params.primary_pair_id)
        .bind(params.home_feed_hot)
        .bind(params.manual_hot_override)
        .bind(params.manual_override_updated_at)
        .bind(params.is_hot)
        .fetch_one(&self.pool)
        .await
    }

    pub async fn upsert_token_policy(
        &self,
        params: UpsertTokenPolicyParams,
    ) -> Result<TokenPolicy, sqlx::Error> {
        sqlx::query_as::<_, TokenPolicy>(
            r#"
            INSERT INTO token_policy (
                mint, symbol, name, decimals, image_url,
                tradability_status, unsupported_reason, risk_flags,
                provider_flags, market_mode, launchpad_source, execution_provider,
                data_provider, execution_tier, data_tier, read_provider, read_tier,
                primary_pair_id, home_feed_hot, manual_hot_override, manual_override_updated_at, is_hot, source
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23)
            ON CONFLICT (mint) DO UPDATE
            SET symbol = EXCLUDED.symbol,
                name = EXCLUDED.name,
                decimals = EXCLUDED.decimals,
                image_url = EXCLUDED.image_url,
                tradability_status = EXCLUDED.tradability_status,
                unsupported_reason = EXCLUDED.unsupported_reason,
                risk_flags = EXCLUDED.risk_flags,
                provider_flags = EXCLUDED.provider_flags,
                market_mode = EXCLUDED.market_mode,
                launchpad_source = EXCLUDED.launchpad_source,
                execution_provider = EXCLUDED.execution_provider,
                data_provider = EXCLUDED.data_provider,
                execution_tier = EXCLUDED.execution_tier,
                data_tier = EXCLUDED.data_tier,
                read_provider = EXCLUDED.read_provider,
                read_tier = EXCLUDED.read_tier,
                primary_pair_id = EXCLUDED.primary_pair_id,
                home_feed_hot = EXCLUDED.home_feed_hot,
                manual_hot_override = COALESCE(token_policy.manual_hot_override, EXCLUDED.manual_hot_override),
                manual_override_updated_at = COALESCE(token_policy.manual_override_updated_at, EXCLUDED.manual_override_updated_at),
                is_hot = EXCLUDED.is_hot,
                source = EXCLUDED.source,
                updated_at = NOW()
            RETURNING *
            "#,
        )
        .bind(params.mint)
        .bind(params.symbol)
        .bind(params.name)
        .bind(params.decimals)
        .bind(params.image_url)
        .bind(params.tradability_status)
        .bind(params.unsupported_reason)
        .bind(params.risk_flags)
        .bind(params.provider_flags)
        .bind(params.market_mode)
        .bind(params.launchpad_source)
        .bind(params.execution_provider)
        .bind(params.data_provider)
        .bind(params.execution_tier)
        .bind(params.data_tier)
        .bind(params.read_provider)
        .bind(params.read_tier)
        .bind(params.primary_pair_id)
        .bind(params.home_feed_hot)
        .bind(params.manual_hot_override)
        .bind(params.manual_override_updated_at)
        .bind(params.is_hot)
        .bind(params.source)
        .fetch_one(&self.pool)
        .await
    }

    pub async fn set_token_policy_home_feed_hot(
        &self,
        mint: &str,
        home_feed_hot: bool,
    ) -> Result<Option<TokenPolicy>, sqlx::Error> {
        sqlx::query_as::<_, TokenPolicy>(
            r#"
            UPDATE token_policy
            SET home_feed_hot = $2,
                updated_at = NOW()
            WHERE mint = $1
            RETURNING *
            "#,
        )
        .bind(mint)
        .bind(home_feed_hot)
        .fetch_optional(&self.pool)
        .await
    }

    pub async fn set_token_policy_manual_override(
        &self,
        mint: &str,
        manual_hot_override: Option<bool>,
    ) -> Result<Option<TokenPolicy>, sqlx::Error> {
        sqlx::query_as::<_, TokenPolicy>(
            r#"
            UPDATE token_policy
            SET manual_hot_override = $2,
                manual_override_updated_at = CASE WHEN $2 IS NULL THEN NULL ELSE NOW() END,
                updated_at = NOW()
            WHERE mint = $1
            RETURNING *
            "#,
        )
        .bind(mint)
        .bind(manual_hot_override)
        .fetch_optional(&self.pool)
        .await
    }

    pub async fn list_external_token_policies(&self) -> Result<Vec<TokenPolicy>, sqlx::Error> {
        sqlx::query_as::<_, TokenPolicy>(
            r#"
            SELECT *
            FROM token_policy
            WHERE market_mode = 'external_spl'
            ORDER BY updated_at DESC
            "#,
        )
        .fetch_all(&self.pool)
        .await
    }

    pub async fn list_pinned_external_tracker_tokens(
        &self,
        limit: i64,
    ) -> Result<Vec<String>, sqlx::Error> {
        let rows = sqlx::query(
            r#"
            SELECT mint
            FROM token_policy
            WHERE market_mode = 'external_spl'
              AND tradability_status = 'active'
              AND (
                    home_feed_hot = TRUE
                    OR
                    manual_hot_override = TRUE
                    OR (
                        manual_hot_override IS NULL
                        AND data_provider = 'tracker_stream'
                        AND is_hot = TRUE
                    )
                  )
            ORDER BY updated_at DESC
            LIMIT $1
            "#,
        )
        .bind(limit.max(1))
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .map(|row| row.get::<String, _>("mint"))
            .collect())
    }

    pub async fn list_owned_read_hot_tokens(&self, limit: i64) -> Result<Vec<String>, sqlx::Error> {
        let rows = sqlx::query(
            r#"
            SELECT mint
            FROM token_policy
            WHERE tradability_status = 'active'
              AND read_provider = 'internal'
              AND read_tier = 'hot'
              AND market_mode = 'external_spl'
            ORDER BY updated_at DESC
            LIMIT $1
            "#,
        )
        .bind(limit.max(1))
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .map(|row| row.get::<String, _>("mint"))
            .collect())
    }

    pub async fn search_active_external_tokens(
        &self,
        query: &str,
        limit: usize,
    ) -> Result<Vec<ExternalTokenSearchResult>, sqlx::Error> {
        let pattern = format!(
            "%{}%",
            query
                .replace('\\', "\\\\")
                .replace('%', "\\%")
                .replace('_', "\\_")
        );

        sqlx::query_as::<_, ExternalTokenSearchResult>(
            r#"
            SELECT mint, symbol, name, decimals, image_url, updated_at
            FROM token_policy
            WHERE market_mode = 'external_spl'
              AND tradability_status = 'active'
              AND (
                    execution_provider = 'jupiter'
                    OR COALESCE((provider_flags ->> 'jupiter')::boolean, FALSE) = TRUE
                  )
              AND (
                    name ILIKE $1 ESCAPE '\'
                    OR symbol ILIKE $1 ESCAPE '\'
                    OR mint ILIKE $1 ESCAPE '\'
                  )
            ORDER BY updated_at DESC, mint ASC
            LIMIT $2
            "#,
        )
        .bind(pattern)
        .bind(limit.max(1) as i64)
        .fetch_all(&self.pool)
        .await
    }

    pub async fn upsert_token_policy_status(
        &self,
        mint: &str,
        tradability_status: &str,
        unsupported_reason: Option<&str>,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            r#"
            UPDATE token_policy
            SET tradability_status = $2,
                unsupported_reason = $3,
                updated_at = NOW()
            WHERE mint = $1
            "#,
        )
        .bind(mint)
        .bind(tradability_status)
        .bind(unsupported_reason)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn set_order_signature(
        &self,
        order_id: Uuid,
        signature: &str,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            r#"
            UPDATE trade_orders_v2
            SET signature = $2,
                updated_at = NOW()
            WHERE order_id = $1
            "#,
        )
        .bind(order_id)
        .bind(signature)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn get_order_by_signature(
        &self,
        signature: &str,
    ) -> Result<Option<TradeOrderV2>, sqlx::Error> {
        sqlx::query_as::<_, TradeOrderV2>("SELECT * FROM trade_orders_v2 WHERE signature = $1")
            .bind(signature)
            .fetch_optional(&self.pool)
            .await
    }

    pub fn outbox_payload_for_order(order: &TradeOrderV2) -> Value {
        json!({
            "order_id": order.order_id,
            "user_id": order.user_id,
            "signature": order.signature,
            "token_mint": order.token_mint,
            "side": order.side,
            "status": order.status,
            "amount_in": order.amount_in.to_string(),
            "minimum_out": order.minimum_out.to_string(),
            "expected_out": order.expected_out.map(|value| value.to_string()),
            "actual_out": order.actual_out.map(|value| value.to_string()),
            "token_decimals": order.token_decimals,
            "quote_asset_decimals": order.quote_asset_decimals,
            "adapter": order.adapter,
            "provider": order.provider,
            "lifecycle_seq": order.lifecycle_seq,
            "error_class": order.error_class,
            "retryable": order.retryable,
            "unsupported_reason": order.unsupported_reason,
            "error_message": order.error_message,
            "created_at": order.created_at.timestamp_millis(),
            "confirmed_at": order.confirmed_at.map(|dt| dt.timestamp_millis()),
        })
    }

    pub fn provider_flag_enabled(policy: &TokenPolicy, key: &str) -> bool {
        policy
            .provider_flags
            .get(key)
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }

    pub fn policy_is_tradable(policy: &TokenPolicy) -> bool {
        policy.tradability_status == "active"
    }

    pub fn unsupported_reason(policy: &TokenPolicy) -> Option<String> {
        if policy.tradability_status == "active" {
            None
        } else {
            policy
                .unsupported_reason
                .clone()
                .or_else(|| Some(policy.tradability_status.clone()))
        }
    }

    pub fn manual_override_mode(policy: &TokenPolicy) -> &'static str {
        match policy.manual_hot_override {
            Some(true) => "hot",
            Some(false) => "cold",
            None => "default",
        }
    }

    pub fn market_mode(policy: &TokenPolicy) -> &str {
        policy.market_mode.as_str()
    }

    pub fn execution_provider(policy: &TokenPolicy) -> &str {
        policy.execution_provider.as_str()
    }

    pub fn data_provider(policy: &TokenPolicy) -> &str {
        policy.data_provider.as_str()
    }

    pub fn execution_is_hot(policy: &TokenPolicy) -> bool {
        policy.execution_tier.eq_ignore_ascii_case("hot")
    }

    pub fn data_is_hot(policy: &TokenPolicy) -> bool {
        matches!(policy.data_tier.as_str(), "hot" | "warm")
    }

    pub fn decode_outbox_user_id(outbox: &TradeOutboxV2) -> Option<Uuid> {
        outbox
            .payload
            .get("user_id")
            .and_then(Value::as_str)
            .and_then(|raw| Uuid::parse_str(raw).ok())
    }

    pub fn decode_outbox_status(outbox: &TradeOutboxV2) -> Option<String> {
        outbox
            .payload
            .get("status")
            .and_then(Value::as_str)
            .map(ToString::to_string)
    }

    pub fn decode_outbox_signature(outbox: &TradeOutboxV2) -> Option<String> {
        let Some(sig) = outbox.payload.get("signature") else {
            return None;
        };
        if sig.is_null() {
            return None;
        }
        sig.as_str().map(ToString::to_string)
    }

    pub fn decode_outbox_token_mint(outbox: &TradeOutboxV2) -> Option<String> {
        outbox
            .payload
            .get("token_mint")
            .and_then(Value::as_str)
            .map(ToString::to_string)
    }

    pub fn decode_outbox_side(outbox: &TradeOutboxV2) -> Option<String> {
        outbox
            .payload
            .get("side")
            .and_then(Value::as_str)
            .map(ToString::to_string)
    }

    pub fn decode_outbox_amount_in(outbox: &TradeOutboxV2) -> Option<String> {
        outbox
            .payload
            .get("amount_in")
            .and_then(Value::as_str)
            .map(ToString::to_string)
    }

    pub fn decode_outbox_minimum_out(outbox: &TradeOutboxV2) -> Option<String> {
        outbox
            .payload
            .get("minimum_out")
            .and_then(Value::as_str)
            .map(ToString::to_string)
    }

    pub fn decode_outbox_lifecycle_seq(outbox: &TradeOutboxV2) -> Option<u64> {
        outbox.payload.get("lifecycle_seq").and_then(Value::as_u64)
    }

    pub async fn touch_order_updated_at(&self, order_id: Uuid) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE trade_orders_v2 SET updated_at = NOW() WHERE order_id = $1")
            .bind(order_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn get_latest_lifecycle_seq(
        &self,
        order_id: Uuid,
    ) -> Result<Option<i64>, sqlx::Error> {
        let row = sqlx::query(
            "SELECT MAX(lifecycle_seq) AS seq FROM trade_order_events_v2 WHERE order_id = $1",
        )
        .bind(order_id)
        .fetch_one(&self.pool)
        .await?;

        Ok(row.try_get::<Option<i64>, _>("seq")?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{DatabaseConfig, DatabaseManager};
    use rust_decimal::Decimal;

    fn migrations_path() -> String {
        format!("{}/../../migrations", env!("CARGO_MANIFEST_DIR"))
    }

    fn base_order_params() -> CreateTradeOrderV2Params {
        CreateTradeOrderV2Params {
            order_id: Uuid::new_v4(),
            user_id: Uuid::new_v4(),
            idempotency_key: Some(format!("claim-test-{}", Uuid::new_v4())),
            token_mint: format!("mint-{}", Uuid::new_v4()),
            side: "buy".to_string(),
            amount_in: Decimal::from(1_u64),
            minimum_out: Decimal::from(1_u64),
            expected_out: Some(Decimal::from(2_u64)),
            status: "queued".to_string(),
            adapter: "jupiter".to_string(),
            provider: "jupiter".to_string(),
            quote_id: Some(Uuid::new_v4().to_string()),
            route_fingerprint: Some("route".to_string()),
            valid_until_ms: Some(Utc::now().timestamp_millis() + 60_000),
            token_decimals: Some(6),
            quote_asset_decimals: 9,
            fee_breakdown: json!({}),
            execution_constraints: json!({}),
            policy_snapshot: json!({}),
        }
    }

    async fn live_trade_queries() -> anyhow::Result<TradeV2Queries> {
        let database_url = std::env::var("DATABASE_URL")
            .map_err(|_| anyhow::anyhow!("DATABASE_URL must be set for this test"))?;
        let db = DatabaseManager::new(DatabaseConfig::single_db(database_url)).await?;
        db.run_migrations(&migrations_path()).await?;
        Ok(TradeV2Queries::new(db.write_pool().clone()))
    }

    #[tokio::test]
    #[ignore = "Requires local Postgres with DATABASE_URL and migrations"]
    async fn claim_due_outbox_for_topic_is_exclusive_across_concurrent_claimers(
    ) -> anyhow::Result<()> {
        let queries = live_trade_queries().await?;
        let order = queries
            .create_order_with_event_and_outbox(
                base_order_params(),
                json!({"status": "queued"}),
                "trade.order.lifecycle",
                json!({
                    "status": "queued",
                    "user_id": Uuid::new_v4(),
                    "lifecycle_seq": 1
                }),
            )
            .await?;

        let left_queries = queries.clone();
        let right_queries = queries.clone();
        let (left, right) = tokio::join!(
            left_queries.claim_due_outbox_for_topic(
                "trade.order.lifecycle",
                10,
                Duration::seconds(30)
            ),
            right_queries.claim_due_outbox_for_topic(
                "trade.order.lifecycle",
                10,
                Duration::seconds(30)
            )
        );

        let mut claimed = left?;
        claimed.extend(right?);

        assert_eq!(
            claimed.len(),
            1,
            "exactly one claimer should receive the lifecycle outbox row"
        );
        assert_eq!(claimed[0].order_id, order.order_id);
        assert_eq!(claimed[0].status, "processing");

        let second_pass = queries
            .claim_due_outbox_for_topic("trade.order.lifecycle", 10, Duration::seconds(30))
            .await?;
        assert!(
            second_pass.is_empty(),
            "processing rows should not be claimable again before timeout"
        );

        Ok(())
    }
}
