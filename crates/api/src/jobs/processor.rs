use anyhow::Result;
use cache::DistributedCacheService;
use chrono::{Duration, Utc};
use db::{
    DatabaseManager, DistributedUserQueries, NotificationQueries, PushDeviceQueries,
    TokenIndexingQueries, TradeIndexingQueries, TradeV2Queries, UserMetricsQueries,
    UserQueries, VanityKeypairQueries,
};
use indexer::utils::math::{calculate_bonding_curve_progress, calculate_full_supply_market_cap};
use privy::PrivyClient;
use rust_decimal::{
    prelude::{FromPrimitive, ToPrimitive},
    Decimal,
};
use serde_json::json;
use std::process::Stdio;
use std::str::FromStr;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration as StdDuration;
use storage::S3Service;
use tokio::process::Command;
use tokio::time::timeout;
use uuid::Uuid;

use shared::AppError;

use super::types::{JobDefinition, JobMetrics, JobType};
use crate::handlers::trading_protection::{trade_pending_timeout_secs, trade_queued_timeout_secs};
use crate::metrics::{graph_realtime_metrics, trading_lifecycle_metrics};
use crate::runtime_config::runtime_config;
use crate::services::firebase_push::{FirebasePushError, FirebasePushService};
use crate::services::trade_latency;
use crate::services::trading_v2_core::{
    QueuedSwapExecutionRequest, TradeSubmitContext, TradingV2Orchestrator,
};
use crate::services::user_balance_ws::{
    rebuild_cache_and_publish_user_balance, UserBalanceWsSource,
};
use crate::services::user_transactions_cache::bump_user_transactions_cache_version;
use crate::websocket::DistributedWebSocketManager;
use token_trading::{BuyRequest, SellRequest, SendTokenRequest, TradingError};
use trading_stream::{TradeEvent, TradeProducer, TradeType};

#[derive(Debug, Default)]
struct ConfirmedPublicFastPathOutcome {
    claimed: bool,
    trade_published: bool,
    ohlc_published: bool,
    token_marked_active: bool,
    had_failures: bool,
}

#[derive(Clone)]
pub struct JobExecutionContext {
    pub cache_service: Arc<DistributedCacheService>,
    pub db_manager: DatabaseManager,
    pub user_queries: DistributedUserQueries,
    pub token_indexing_queries: TokenIndexingQueries,
    pub trade_indexing_queries: TradeIndexingQueries,
    pub user_metrics_queries: UserMetricsQueries,
    pub websocket_manager: Arc<DistributedWebSocketManager>,
    pub s3_service: Option<Arc<S3Service>>,
    pub instance_id: String,
    #[allow(dead_code)]
    pub alert_manager: Option<Arc<crate::alerting::AlertManager>>,
    pub vanity_keypair_queries: VanityKeypairQueries,
    pub vanity_keypair_pool: Option<Arc<vanity_keypair::VanityKeypairPoolManager>>,
    pub trading_service: Option<Arc<token_trading::TradingService>>,
    pub privy_client: Option<Arc<PrivyClient>>,
    pub trade_completed_producer: Option<Arc<trading_stream::TradeCompletedProducer>>,
    pub trade_raw_producer: Option<Arc<TradeProducer>>,
    pub notification_queries: NotificationQueries,
    pub push_device_queries: PushDeviceQueries,
}

#[derive(Debug)]
pub enum JobResult {
    Success,
    Failure(String),
    Retry(String),
}

#[derive(Debug, Clone)]
pub enum PendingTradeChainStatus {
    Confirmed,
    Failed(String),
    PendingUnknown,
}

#[derive(Debug, Clone)]
pub struct PendingTradeConfirmationObservation {
    pub chain_status: PendingTradeChainStatus,
    pub detected_at_ms: Option<i64>,
    pub source_name: &'static str,
    pub source_used: &'static str,
    pub yellowstone_stream_healthy: Option<bool>,
    pub rpc_latency_ms: Option<u64>,
    pub fallback_delay_ms: u64,
    pub used_rpc_fallback: bool,
}

#[derive(Clone)]
pub struct JobProcessor {
    context: JobExecutionContext,
}

fn raw_amount_to_ui_decimal(raw: &str, decimals: u8) -> Decimal {
    raw.parse::<i128>()
        .ok()
        .map(|value| Decimal::from_i128_with_scale(value, u32::from(decimals)))
        .unwrap_or_default()
}

fn resolved_confirmed_amount_out(
    payload: &crate::services::trade_lifecycle::PendingTradePayload,
    fetched_actual_out: Option<u64>,
) -> u64 {
    fetched_actual_out.unwrap_or_else(|| payload.amount_out.parse::<u64>().unwrap_or_default())
}

fn classify_push_job_error(error: FirebasePushError) -> JobResult {
    if error.is_retryable() {
        JobResult::Retry(error.to_string())
    } else {
        JobResult::Failure(error.to_string())
    }
}

fn apply_confirmed_terminal_payload(
    payload: &mut crate::services::trade_lifecycle::PendingTradePayload,
    amount_out_final: u64,
) {
    let amount_out_final = amount_out_final.to_string();
    payload.status = "confirmed".to_string();
    payload.amount_out = amount_out_final.clone();
    payload.actual_out = Some(amount_out_final);
    payload.error_message = None;
}

fn confirmed_trade_price_sol(
    adapter: &str,
    authoritative_price_sol: Decimal,
    amount_sol: Decimal,
    amount_token: Decimal,
) -> Decimal {
    if adapter == "pump_stm" && authoritative_price_sol > Decimal::ZERO {
        return authoritative_price_sol;
    }

    if amount_token > Decimal::ZERO {
        return amount_sol
            .checked_div(amount_token)
            .unwrap_or(authoritative_price_sol);
    }

    authoritative_price_sol
}

fn cached_trade_from_trade_event(
    event: &TradeEvent,
) -> cache::modules::trade_feed_cache::CachedTrade {
    cache::modules::trade_feed_cache::CachedTrade {
        order_id: event.order_id.clone(),
        transaction_hash: event.transaction_hash.clone(),
        transaction_type: event.transaction_type.to_string().to_lowercase(),
        status: "confirmed".to_string(),
        price_sol: event.price_sol.to_string(),
        amount_sol: event.amount_sol.to_string(),
        amount_token: event.amount_token.to_string(),
        user_address: event.user_address.clone(),
        timestamp_ms: event.timestamp_ms,
    }
}

fn queued_create_payload_from_order(
    order: &db::TradeOrderV2,
) -> trading_stream::QueuedTradeOrderCreatePayload {
    trading_stream::QueuedTradeOrderCreatePayload {
        order_id: order.order_id,
        user_id: order.user_id,
        idempotency_key: order.idempotency_key.clone(),
        token_mint: order.token_mint.clone(),
        side: order.side.clone(),
        amount_in: order.amount_in,
        minimum_out: order.minimum_out,
        expected_out: order.expected_out,
        status: order.status.clone(),
        adapter: order.adapter.clone(),
        provider: order.provider.clone(),
        quote_id: order.quote_id.clone(),
        route_fingerprint: order.route_fingerprint.clone(),
        valid_until_ms: order.valid_until_ms,
        token_decimals: order.token_decimals,
        quote_asset_decimals: order.quote_asset_decimals,
        fee_breakdown: order.fee_breakdown.clone(),
        execution_constraints: order.execution_constraints.clone(),
        policy_snapshot: order.policy_snapshot.clone(),
    }
}

fn queued_create_payload_from_pending_payload(
    payload: &crate::services::trade_lifecycle::PendingTradePayload,
    order_id: Uuid,
) -> Option<trading_stream::QueuedTradeOrderCreatePayload> {
    Some(trading_stream::QueuedTradeOrderCreatePayload {
        order_id,
        user_id: payload.user_id,
        idempotency_key: None,
        token_mint: payload.token_mint.clone(),
        side: payload.trade_type.clone(),
        amount_in: Decimal::from_str(&payload.amount_in).ok()?,
        minimum_out: Decimal::from_str(&payload.minimum_out).ok()?,
        expected_out: Decimal::from_str(&payload.expected_out).ok(),
        status: "queued".to_string(),
        adapter: payload.adapter.clone().unwrap_or_default(),
        provider: payload.provider.clone().unwrap_or_default(),
        quote_id: payload.quote_id.clone(),
        route_fingerprint: payload.route_fingerprint.clone(),
        valid_until_ms: None,
        token_decimals: Some(payload.token_decimals as i16),
        quote_asset_decimals: payload.quote_asset_decimals as i16,
        fee_breakdown: json!({}),
        execution_constraints: json!({
            "server_wallet_address": payload.wallet_address,
        }),
        policy_snapshot: json!({}),
    })
}

fn create_order_params_from_pending_payload(
    payload: &crate::services::trade_lifecycle::PendingTradePayload,
    order_id: Uuid,
) -> Option<db::CreateTradeOrderV2Params> {
    Some(db::CreateTradeOrderV2Params {
        order_id,
        user_id: payload.user_id,
        idempotency_key: None,
        token_mint: payload.token_mint.clone(),
        side: payload.trade_type.clone(),
        amount_in: Decimal::from_str(&payload.amount_in).ok()?,
        minimum_out: Decimal::from_str(&payload.minimum_out).ok()?,
        expected_out: Decimal::from_str(&payload.expected_out).ok(),
        status: "pending".to_string(),
        adapter: payload.adapter.clone().unwrap_or_default(),
        provider: payload.provider.clone().unwrap_or_default(),
        quote_id: payload.quote_id.clone(),
        route_fingerprint: payload.route_fingerprint.clone(),
        valid_until_ms: None,
        token_decimals: Some(payload.token_decimals as i16),
        quote_asset_decimals: payload.quote_asset_decimals as i16,
        fee_breakdown: json!({}),
        execution_constraints: payload.execution_constraints.clone().unwrap_or_else(|| {
            json!({
                "server_wallet_address": payload.wallet_address,
            })
        }),
        policy_snapshot: json!({}),
    })
}

fn should_defer_terminal_lifecycle(
    payload: &crate::services::trade_lifecycle::PendingTradePayload,
) -> bool {
    !crate::services::trade_lifecycle::payload_has_user_visible_pending(payload)
}

#[derive(Debug, Clone)]
struct ResolvedPendingTradePayload {
    payload: crate::services::trade_lifecycle::PendingTradePayload,
    signature_payload_stale_while_order_pending_visible: bool,
}

fn can_share_terminal_payload(
    signature_payload: &crate::services::trade_lifecycle::PendingTradePayload,
    order_payload: &crate::services::trade_lifecycle::PendingTradePayload,
) -> bool {
    if signature_payload.order_id != order_payload.order_id {
        return false;
    }

    match (
        signature_payload.signature.as_deref(),
        order_payload.signature.as_deref(),
    ) {
        (Some(left), Some(right)) => left == right,
        _ => true,
    }
}

fn resolve_pending_trade_payload_for_terminal(
    signature_payload: crate::services::trade_lifecycle::PendingTradePayload,
    order_payload: Option<crate::services::trade_lifecycle::PendingTradePayload>,
) -> ResolvedPendingTradePayload {
    let Some(order_payload) = order_payload else {
        return ResolvedPendingTradePayload {
            payload: signature_payload,
            signature_payload_stale_while_order_pending_visible: false,
        };
    };

    if !can_share_terminal_payload(&signature_payload, &order_payload) {
        return ResolvedPendingTradePayload {
            payload: signature_payload,
            signature_payload_stale_while_order_pending_visible: false,
        };
    }

    let signature_payload_stale_while_order_pending_visible =
        signature_payload.pending_published_at_ms.is_none()
            && order_payload.pending_published_at_ms.is_some();

    let order_is_fresher = signature_payload_stale_while_order_pending_visible
        || order_payload.pending_published_at_ms.unwrap_or_default()
            > signature_payload
                .pending_published_at_ms
                .unwrap_or_default()
        || order_payload
            .confirmation_registered_at_ms
            .unwrap_or_default()
            > signature_payload
                .confirmation_registered_at_ms
                .unwrap_or_default();

    ResolvedPendingTradePayload {
        payload: if order_is_fresher {
            order_payload
        } else {
            signature_payload
        },
        signature_payload_stale_while_order_pending_visible,
    }
}

async fn resolve_trade_wallet_address(
    db_manager: &DatabaseManager,
    user_id: Uuid,
    payload_wallet_address: Option<&str>,
    order: Option<&db::TradeOrderV2>,
) -> String {
    if let Some(wallet_address) = payload_wallet_address.filter(|value| !value.is_empty()) {
        return wallet_address.to_string();
    }

    if let Some(wallet_address) = order
        .and_then(|current| current.execution_constraints.get("server_wallet_address"))
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())
    {
        return wallet_address.to_string();
    }

    UserQueries::new(db_manager.write_pool().clone())
        .get_user_by_id(user_id)
        .await
        .ok()
        .flatten()
        .and_then(|user| user.server_wallet_address)
        .unwrap_or_default()
}

impl JobProcessor {
    fn is_redis_maxmemory_oom(error: &anyhow::Error) -> bool {
        error.chain().any(|cause| {
            let message = cause.to_string().to_ascii_lowercase();
            message.contains("oom") && message.contains("maxmemory")
        })
    }

    pub fn new(context: JobExecutionContext) -> Self {
        Self { context }
    }

    pub async fn handle_retry_exhausted(&self, job: &JobDefinition, reason: &str) -> Result<()> {
        let _ = (job, reason);
        Ok(())
    }

    async fn store_pending_trade_payload(
        &self,
        trading_cache: &cache::modules::trading_cache::TradingCache,
        payload: &crate::services::trade_lifecycle::PendingTradePayload,
    ) {
        let Ok(payload_json) = serde_json::to_value(payload) else {
            return;
        };
        let ttl = crate::services::trade_lifecycle::pending_payload_ttl_secs();
        let _ = trading_cache
            .store_pending_trade_payload_by_id(&payload.order_id, &payload_json, ttl)
            .await;
        if let Some(signature) = payload.signature.as_deref() {
            let _ = trading_cache
                .store_pending_trade_payload_by_id(signature, &payload_json, ttl)
                .await;
        }
    }

    async fn load_pending_trade_payload_for_terminal(
        &self,
        trading_cache: &cache::modules::trading_cache::TradingCache,
        signature: &str,
    ) -> Result<Option<ResolvedPendingTradePayload>> {
        let payload_json = match trading_cache.get_pending_trade_payload(signature).await? {
            Some(value) => value,
            None => {
                let _ = trading_cache.remove_pending_signature(signature).await;
                return Ok(None);
            }
        };

        let signature_payload = match serde_json::from_value::<
            crate::services::trade_lifecycle::PendingTradePayload,
        >(payload_json)
        {
            Ok(payload) => payload,
            Err(_) => {
                let _ = trading_cache.remove_pending_signature(signature).await;
                return Ok(None);
            }
        };

        let order_payload = trading_cache
            .get_pending_trade_payload_by_id(&signature_payload.order_id)
            .await?
            .and_then(|value| {
                serde_json::from_value::<crate::services::trade_lifecycle::PendingTradePayload>(
                    value,
                )
                .ok()
            });

        let resolved = resolve_pending_trade_payload_for_terminal(signature_payload, order_payload);
        if resolved.signature_payload_stale_while_order_pending_visible {
            self.store_pending_trade_payload(trading_cache, &resolved.payload)
                .await;
        }

        Ok(Some(resolved))
    }

    async fn try_fetch_actual_amount_out_for_confirmed_trade(
        &self,
        signature: &str,
        payload: &crate::services::trade_lifecycle::PendingTradePayload,
        current_order: Option<&db::TradeOrderV2>,
    ) -> Option<u64> {
        if !matches!(payload.trade_type.as_str(), "buy" | "sell") {
            return None;
        }

        let trading_service = self.context.trading_service.as_ref()?;
        let wallet_address = resolve_trade_wallet_address(
            &self.context.db_manager,
            payload.user_id,
            Some(&payload.wallet_address),
            current_order,
        )
        .await;
        let timeout_ms = std::env::var("TRADING_ACTUAL_AMOUNT_OUT_TIMEOUT_MS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(750)
            .max(50);

        match timeout(
            StdDuration::from_millis(timeout_ms),
            trading_service.get_actual_amount_out(
                signature,
                &wallet_address,
                &payload.token_mint,
                &payload.trade_type,
            ),
        )
        .await
        {
            Ok(Ok(Some(actual_out))) => Some(actual_out),
            Ok(Ok(None)) => None,
            Ok(Err(error)) => {
                tracing::debug!(
                    error = %error,
                    signature = %signature,
                    token_mint = %payload.token_mint,
                    trade_type = %payload.trade_type,
                    "Failed to fetch actual amount_out during confirmation finalization"
                );
                None
            }
            Err(_) => {
                tracing::warn!(
                    signature = %signature,
                    token_mint = %payload.token_mint,
                    trade_type = %payload.trade_type,
                    timeout_ms,
                    "Timed out fetching actual amount_out during confirmation finalization"
                );
                None
            }
        }
    }

    async fn publish_trade_completed_event(
        &self,
        payload: &crate::services::trade_lifecycle::PendingTradePayload,
        current_order: Option<&db::TradeOrderV2>,
        signature: &str,
        confirmed: bool,
        confirmed_at_ms: Option<i64>,
    ) -> Result<()> {
        let Some(producer) = self.context.trade_completed_producer.as_ref() else {
            return Ok(());
        };
        let Some(order_uuid) = Uuid::parse_str(&payload.order_id).ok() else {
            return Ok(());
        };
        let execution_constraints = current_order
            .as_ref()
            .map(|order| order.execution_constraints.clone())
            .or_else(|| payload.execution_constraints.clone())
            .unwrap_or_else(|| json!({}));
        let flow_family = execution_constraints
            .get("flow_family")
            .and_then(serde_json::Value::as_str)
            .map(|value| match value {
                "stm_hot" => trading_stream::TradeFlowFamily::StmHot,
                "jupiter_managed" => trading_stream::TradeFlowFamily::JupiterManaged,
                _ => trading_stream::TradeFlowFamily::StmCold,
            })
            .unwrap_or_else(|| {
                trading_stream::TradeFlowFamily::from_adapter(
                    payload.adapter.as_deref().unwrap_or_default(),
                    payload.provider.as_deref().unwrap_or_default(),
                    false,
                )
            });
        let submit_shard = execution_constraints
            .get("submit_shard")
            .and_then(serde_json::Value::as_u64)
            .and_then(|value| u16::try_from(value).ok())
            .unwrap_or(0);
        let confirmation_shard = execution_constraints
            .get("confirmation_shard")
            .and_then(serde_json::Value::as_u64)
            .and_then(|value| u16::try_from(value).ok())
            .or(Some(submit_shard));
        let input_mint = execution_constraints
            .get("input_mint")
            .and_then(serde_json::Value::as_str)
            .map(ToString::to_string);
        let output_mint = execution_constraints
            .get("output_mint")
            .and_then(serde_json::Value::as_str)
            .map(ToString::to_string);

        let completed_event = trading_stream::TradeCompletedEvent {
            order_id: order_uuid,
            user_id: payload.user_id,
            token_mint: payload.token_mint.clone(),
            input_mint,
            output_mint,
            side: payload.trade_type.clone(),
            flow_family,
            submit_shard,
            confirmation_shard,
            status: payload.status.clone(),
            lifecycle_seq: 3,
            signature: Some(signature.to_string()),
            adapter: current_order
                .as_ref()
                .map(|order| order.adapter.clone())
                .or(payload.adapter.clone())
                .unwrap_or_default(),
            provider: current_order
                .as_ref()
                .map(|order| order.provider.clone())
                .or(payload.provider.clone())
                .unwrap_or_default(),
            amount_in: payload.amount_in.clone(),
            minimum_out: payload.minimum_out.clone(),
            expected_out: Some(payload.expected_out.clone()),
            actual_out: payload.actual_out.clone(),
            quote_id: current_order
                .as_ref()
                .and_then(|order| order.quote_id.clone())
                .or(payload.quote_id.clone()),
            route_fingerprint: current_order
                .as_ref()
                .and_then(|order| order.route_fingerprint.clone())
                .or(payload.route_fingerprint.clone()),
            token_decimals: Some(
                current_order
                    .as_ref()
                    .and_then(|order| order.token_decimals.map(|value| value as u8))
                    .unwrap_or(payload.token_decimals),
            ),
            quote_asset_decimals: Some(
                current_order
                    .as_ref()
                    .map(|order| order.quote_asset_decimals as u8)
                    .unwrap_or(payload.quote_asset_decimals),
            ),
            accepted_rail: payload.accepted_rail.clone(),
            optimistic_state: payload.optimistic_state.clone(),
            jito_accepted_at_ms: payload.jito_accepted_at_ms,
            error_class: if confirmed {
                None
            } else {
                Some("confirmation_failed".to_string())
            },
            retryable: if confirmed { None } else { Some(false) },
            unsupported_reason: current_order
                .as_ref()
                .and_then(|order| order.unsupported_reason.clone())
                .or(payload.unsupported_reason.clone()),
            error_message: payload.error_message.clone(),
            created_at_ms: payload.created_at_ms,
            confirmed_at_ms,
            published_at_ms: chrono::Utc::now().timestamp_millis(),
            create_order: current_order
                .as_ref()
                .map(|order| queued_create_payload_from_order(order))
                .or_else(|| queued_create_payload_from_pending_payload(payload, order_uuid)),
        };

        producer.send(&completed_event).await?;
        Ok(())
    }

    async fn ensure_projected_order_for_terminal(
        &self,
        payload: &crate::services::trade_lifecycle::PendingTradePayload,
        current_order: Option<db::TradeOrderV2>,
        signature: &str,
    ) -> Option<db::TradeOrderV2> {
        if current_order.is_some() {
            return current_order;
        }

        let order_id = Uuid::parse_str(&payload.order_id).ok()?;
        let params = create_order_params_from_pending_payload(payload, order_id)?;
        let trade_v2_queries = TradeV2Queries::new(self.context.db_manager.write_pool().clone());
        match trade_v2_queries
            .repair_missing_projected_order(
                params,
                2,
                Some(signature.to_string()),
                payload.created_at_ms,
            )
            .await
        {
            Ok(order) => {
                tracing::warn!(
                    order_id = %payload.order_id,
                    signature = %signature,
                    token_mint = %payload.token_mint,
                    "Repaired missing projected trade row from pending payload before terminal publish"
                );
                Some(order)
            }
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    order_id = %payload.order_id,
                    signature = %signature,
                    token_mint = %payload.token_mint,
                    "Failed to repair missing projected trade row before terminal publish"
                );
                None
            }
        }
    }

    async fn finalize_confirmed_trade_post_publish(
        &self,
        payload: crate::services::trade_lifecycle::PendingTradePayload,
        signature: String,
        current_order: Option<db::TradeOrderV2>,
        confirmed_at_ms: i64,
    ) {
        let trading_cache = self.context.cache_service.trading_cache();
        let mut enriched_order = self
            .ensure_projected_order_for_terminal(&payload, current_order, &signature)
            .await;

        if let Some(order) = enriched_order.as_mut() {
            order.status = payload.status.clone();
            order.signature = Some(signature.clone());
            order.actual_out = payload
                .actual_out
                .as_deref()
                .and_then(|value| Decimal::from_str(value).ok());
            order.confirmed_at = chrono::DateTime::<Utc>::from_timestamp_millis(confirmed_at_ms);
        }

        if let Some(current_order) = enriched_order.as_ref() {
            if let Some(event) = self
                .build_confirmed_trade_event(current_order, &payload, &signature)
                .await
            {
                let outcome = self
                    .publish_confirmed_public_fast_path(&trading_cache, &event)
                    .await;
                if outcome.had_failures {
                    graph_realtime_metrics().record_confirmed_trade_fast_path_failed();
                } else if outcome.claimed {
                    graph_realtime_metrics().record_confirmed_trade_fast_path_published();
                }

                self.publish_confirmed_trade_event(&trading_cache, &event)
                    .await;
            }
        }

        if let Err(error) = self
            .publish_trade_completed_event(
                &payload,
                enriched_order.as_ref(),
                &signature,
                true,
                Some(confirmed_at_ms),
            )
            .await
        {
            tracing::warn!(
                error = %error,
                signature = %signature,
                order_id = %payload.order_id,
                "Failed to publish confirmed trade completed event"
            );
        } else {
            let completed_event_published_at_ms = chrono::Utc::now().timestamp_millis();
            trade_latency::update_v2_order_trace(
                Some(&trading_cache),
                &payload.order_id,
                |trace| {
                    trace.completed_event_published_at_ms = Some(completed_event_published_at_ms);
                    trace.final_status = Some(payload.status.clone());
                    trace.error_message = payload.error_message.clone();
                },
            )
            .await;
            trade_latency::mirror_v2_order_trace_to_signature(
                Some(&trading_cache),
                &payload.order_id,
                &signature,
            )
            .await;
            if let Ok(Some(trace)) = trading_cache
                .get_trade_latency_trace(&trade_latency::v2_order_trace_key(&payload.order_id))
                .await
            {
                if let Some(confirmation_detected_at_ms) = trace.confirmation_detected_at_ms {
                    let lag_ms = completed_event_published_at_ms
                        .saturating_sub(confirmation_detected_at_ms)
                        .max(0) as u64;
                    trading_lifecycle_metrics().record_stage_latency_ms(
                        "v2",
                        "confirmation_detected_to_completed_event_published",
                        lag_ms,
                    );
                }
            }
        }
        let _ = trading_cache.remove_pending_signature(&signature).await;
        let _ = trading_cache.remove_queued_order(&payload.order_id).await;
        self.release_user_inflight_slot(&trading_cache, payload.user_id, &payload.order_id)
            .await;
        self.refresh_user_balance_and_transaction_cache(payload.user_id, &payload.wallet_address)
            .await;
    }

    pub async fn execute_job(&self, job: JobDefinition) -> Result<JobResult> {
        let start_time = std::time::Instant::now();

        tracing::info!(
            job_id = %job.id,
            job_type = ?job.job_type,
            "Starting job execution"
        );

        let result = match &job.job_type {
            JobType::SendUserNotification {
                user_id,
                notification_type,
                message,
                metadata,
            } => {
                self.handle_send_user_notification(
                    *user_id,
                    notification_type,
                    message,
                    metadata.clone(),
                )
                .await
            }
            JobType::SendPushNotification {
                user_id,
                title,
                body,
                data,
                high_priority,
            } => {
                self.handle_send_push_notification(
                    *user_id,
                    title,
                    body,
                    data.as_ref(),
                    *high_priority,
                )
                .await
            }
            JobType::UpdateUserMetrics { user_id } => {
                self.handle_update_user_metrics(*user_id).await
            }
            JobType::SyncFollowerCounts => self.handle_sync_follower_counts().await,
            JobType::CleanupInactiveSessions => self.handle_cleanup_inactive_sessions().await,
            JobType::RefreshCachedData {
                cache_key,
                data_type,
            } => self.handle_refresh_cached_data(cache_key, data_type).await,
            JobType::InvalidateCache { pattern } => self.handle_invalidate_cache(pattern).await,
            JobType::DatabaseMaintenance { operation } => {
                self.handle_database_maintenance(operation).await
            }
            JobType::LogRotation => self.handle_log_rotation().await,
            JobType::MetricsCollection {
                metric_type,
                timestamp,
            } => {
                self.handle_metrics_collection(metric_type, *timestamp)
                    .await
            }
            JobType::ComputeUserPortfolioOhlc => self.handle_compute_user_portfolio_ohlc().await,
            JobType::CleanupExpiredChallenges => self.handle_cleanup_expired_challenges().await,
            JobType::RefreshSolPrice => self.handle_refresh_sol_price().await,
            JobType::RefillVanityKeypairPool { target_count } => {
                self.handle_refill_vanity_keypair_pool(*target_count).await
            }
            JobType::CleanupConsumedVanityKeypairs { older_than_days } => {
                self.handle_cleanup_consumed_vanity_keypairs(*older_than_days)
                    .await
            }
            JobType::RefreshTokenPriceReferences => {
                self.handle_refresh_token_price_references().await
            }
            JobType::SubmitTrade { .. } => self.handle_submit_trade(&job).await,
            JobType::SubmitTradeV2 { .. } => self.handle_submit_trade_v2(&job).await,
            JobType::ExpireQueuedTrades => self.handle_expire_queued_trades().await,
        };

        let execution_time = start_time.elapsed();

        // Log job metrics
        self.log_job_metrics(&job, &result, execution_time.as_millis() as u64)
            .await;

        match result {
            Ok(job_result) => {
                tracing::info!(
                    job_id = %job.id,
                    execution_time_ms = execution_time.as_millis(),
                    "Job completed successfully"
                );
                Ok(job_result)
            }
            Err(e) => {
                tracing::error!(
                    job_id = %job.id,
                    error = %e,
                    execution_time_ms = execution_time.as_millis(),
                    "Job execution failed"
                );
                Ok(JobResult::Failure(e.to_string()))
            }
        }
    }

    async fn handle_submit_trade(&self, job: &JobDefinition) -> Result<JobResult> {
        let JobType::SubmitTrade {
            order_id,
            user_id,
            server_wallet_id,
            server_wallet_address,
            trade_type,
            token_mint,
            amount,
            minimum_output,
            recipient,
            priority_fee,
            idempotency_key,
        } = &job.job_type
        else {
            return Ok(JobResult::Failure(
                "Invalid SubmitTrade job payload".to_string(),
            ));
        };

        let trading_service = match self.context.trading_service.as_ref() {
            Some(service) => service.clone(),
            None => {
                tracing::warn!("Trading service unavailable for SubmitTrade job");
                return Ok(JobResult::Failure(
                    "Trading service unavailable".to_string(),
                ));
            }
        };

        let privy_client = match self.context.privy_client.as_ref() {
            Some(client) => client.clone(),
            None => {
                tracing::warn!("Privy client unavailable for SubmitTrade job");
                return Ok(JobResult::Failure("Privy client unavailable".to_string()));
            }
        };

        let trading_cache = self.context.cache_service.trading_cache();
        let trade_tx_queries =
            db::TradeTransactionQueries::new(self.context.db_manager.write_pool().clone());
        let idempotency_store =
            db::TradeIdempotencyStore::new(self.context.db_manager.write_pool().clone());

        let order_id_str = order_id.to_string();
        let user_id = *user_id;
        let trade_type = trade_type.to_lowercase();
        let token_mint = token_mint.clone();
        let amount_in_str = amount.clone();
        let minimum_output = minimum_output.clone();
        let recipient = recipient.clone();

        let redis_idempotency_key = idempotency_key
            .as_ref()
            .map(|key| format!("idem:{user_id}:{key}"));
        let redis_idempotency_lock_key = redis_idempotency_key
            .as_ref()
            .map(|key| format!("{key}:lock"));

        let wallet_pubkey = match token_trading::Pubkey::from_str(server_wallet_address) {
            Ok(pubkey) => pubkey,
            Err(_) => {
                tracing::warn!("Invalid server wallet address for SubmitTrade job");
                self.update_pending_payload_failed(
                    &trading_cache,
                    &order_id_str,
                    None,
                    "Invalid server wallet address",
                )
                .await;
                self.release_user_inflight_slot(&trading_cache, user_id, &order_id_str)
                    .await;
                self.release_idempotency_lock(&trading_cache, &redis_idempotency_lock_key)
                    .await;
                if let Some(ref idem_key) = idempotency_key {
                    let _ = idempotency_store
                        .set_status(
                            user_id,
                            idem_key,
                            "failed",
                            None,
                            chrono::Duration::seconds(3600),
                        )
                        .await;
                }
                return Ok(JobResult::Failure(
                    "Invalid server wallet address".to_string(),
                ));
            }
        };

        let build_result: Result<(String, u64, u32, f64), TradingError> = match trade_type.as_str()
        {
            "buy" => {
                let amount_sol: u64 = amount_in_str.parse().map_err(|_| {
                    TradingError::InvalidAmount("Invalid amount_sol format".to_string())
                })?;
                let minimum_tokens_out = minimum_output
                    .as_ref()
                    .ok_or_else(|| TradingError::InvalidRequest("minimum_output required".into()))?
                    .parse::<u64>()
                    .map_err(|_| {
                        TradingError::InvalidAmount("Invalid minimum_output format".to_string())
                    })?;

                let buy_request = BuyRequest {
                    token_mint: token_mint.clone(),
                    amount_sol,
                    minimum_tokens_out,
                    priority_fee: *priority_fee,
                };

                let (built_tx, output, impact, computed_price) = trading_service
                    .build_buy_transaction(&wallet_pubkey, &buy_request)
                    .await?;
                Ok((built_tx, output, impact, computed_price))
            }
            "sell" => {
                let amount_tokens: u64 = amount_in_str.parse().map_err(|_| {
                    TradingError::InvalidAmount("Invalid amount_tokens format".to_string())
                })?;
                let minimum_sol_out = minimum_output
                    .as_ref()
                    .ok_or_else(|| TradingError::InvalidRequest("minimum_output required".into()))?
                    .parse::<u64>()
                    .map_err(|_| {
                        TradingError::InvalidAmount("Invalid minimum_output format".to_string())
                    })?;

                let sell_request = SellRequest {
                    token_mint: token_mint.clone(),
                    amount_tokens,
                    minimum_sol_out,
                    priority_fee: *priority_fee,
                };

                let (built_tx, output, impact, computed_price) = trading_service
                    .build_sell_transaction(&wallet_pubkey, &sell_request)
                    .await?;
                Ok((built_tx, output, impact, computed_price))
            }
            "send" => {
                let send_request = SendTokenRequest {
                    token_mint: token_mint.clone(),
                    amount: amount_in_str.clone(),
                    recipient: recipient.clone().unwrap_or_default(),
                    priority_fee: *priority_fee,
                };

                if let Err(msg) = send_request.validate() {
                    return Ok(JobResult::Failure(msg));
                }

                if send_request.recipient == server_wallet_address.as_str() {
                    return Ok(JobResult::Failure(
                        "Cannot send tokens to yourself".to_string(),
                    ));
                }

                let (built_tx, _recipient_ata_created) = trading_service
                    .build_send_transaction(&wallet_pubkey, &send_request)
                    .await?;
                Ok((
                    built_tx,
                    send_request.amount.parse().unwrap_or_default(),
                    0,
                    0.0,
                ))
            }
            _ => Err(TradingError::InvalidRequest(format!(
                "Unknown trade_type {trade_type}"
            ))),
        };

        let (tx_base64, expected_output, price_impact_bps, price) = match build_result {
            Ok(result) => result,
            Err(err) => {
                tracing::warn!(error = %err, trade_type = %trade_type, "Failed to build trade");
                self.update_pending_payload_failed(
                    &trading_cache,
                    &order_id_str,
                    None,
                    &err.to_string(),
                )
                .await;
                self.release_user_inflight_slot(&trading_cache, user_id, &order_id_str)
                    .await;
                self.release_idempotency_lock(&trading_cache, &redis_idempotency_lock_key)
                    .await;
                if let Some(ref idem_key) = idempotency_key {
                    let _ = idempotency_store
                        .set_status(
                            user_id,
                            idem_key,
                            "failed",
                            None,
                            chrono::Duration::seconds(3600),
                        )
                        .await;
                }
                return Ok(JobResult::Failure(err.to_string()));
            }
        };

        let use_mainnet = self
            .context
            .trading_service
            .as_ref()
            .map(|service| service.stream_fun_use_mainnet())
            .unwrap_or_else(|| {
                std::env::var("STREAM_FUN_USE_MAINNET")
                    .map(|value| value.eq_ignore_ascii_case("true"))
                    .unwrap_or(false)
            });
        let signed_tx_base64 = match privy_client
            .server_wallet_sign(server_wallet_id, &tx_base64, use_mainnet)
            .await
        {
            Ok(signed) => signed,
            Err(e) => {
                tracing::error!(error = %e, "Privy signing failed for SubmitTrade job");
                self.update_pending_payload_failed(
                    &trading_cache,
                    &order_id_str,
                    None,
                    "Transaction signing failed",
                )
                .await;
                self.release_user_inflight_slot(&trading_cache, user_id, &order_id_str)
                    .await;
                self.release_idempotency_lock(&trading_cache, &redis_idempotency_lock_key)
                    .await;
                if let Some(ref idem_key) = idempotency_key {
                    let _ = idempotency_store
                        .set_status(
                            user_id,
                            idem_key,
                            "failed",
                            None,
                            chrono::Duration::seconds(3600),
                        )
                        .await;
                }
                return Ok(JobResult::Failure(format!("Signing failed: {e}")));
            }
        };

        let signature = match trading_service
            .send_signed_transaction(&signed_tx_base64)
            .await
        {
            Ok(sig) => sig,
            Err(e) => {
                tracing::error!(error = %e, "Trade submission failed");
                self.update_pending_payload_failed(
                    &trading_cache,
                    &order_id_str,
                    None,
                    "Transaction send failed",
                )
                .await;
                self.release_user_inflight_slot(&trading_cache, user_id, &order_id_str)
                    .await;
                self.release_idempotency_lock(&trading_cache, &redis_idempotency_lock_key)
                    .await;
                if let Some(ref idem_key) = idempotency_key {
                    let _ = idempotency_store
                        .set_status(
                            user_id,
                            idem_key,
                            "failed",
                            None,
                            chrono::Duration::seconds(3600),
                        )
                        .await;
                }
                return Ok(JobResult::Failure(format!("Send failed: {e}")));
            }
        };

        if let Some(ref idem_key) = idempotency_key {
            let _ = idempotency_store
                .set_pending(user_id, idem_key, &signature)
                .await;
        }

        let queued_created_at_ms = match trading_cache
            .get_pending_trade_payload_by_id(&order_id_str)
            .await
        {
            Ok(Some(payload_json)) => serde_json::from_value::<
                crate::services::trade_lifecycle::PendingTradePayload,
            >(payload_json)
            .ok()
            .map(|p| p.created_at_ms)
            .unwrap_or_else(|| chrono::Utc::now().timestamp_millis()),
            _ => chrono::Utc::now().timestamp_millis(),
        };

        let pending_payload = crate::services::trade_lifecycle::PendingTradePayload {
            order_id: order_id_str.clone(),
            user_id,
            wallet_address: server_wallet_address.clone(),
            token_mint: token_mint.clone(),
            pool_address: String::new(),
            trade_type: trade_type.clone(),
            amount_in: amount_in_str.clone(),
            amount_out: expected_output.to_string(),
            minimum_out: expected_output.to_string(),
            expected_out: expected_output.to_string(),
            actual_out: None,
            token_decimals: 6,
            quote_asset_decimals: 9,
            price: if trade_type == "send" {
                "0".to_string()
            } else {
                format!("{price:.10}")
            },
            price_impact_bps: price_impact_bps as i32,
            priority_fee: priority_fee.map(|fee| fee as i64),
            recipient_address: recipient.clone(),
            created_at_ms: queued_created_at_ms,
            status: "pending".to_string(),
            signature: Some(signature.clone()),
            error_message: None,
            adapter: None,
            provider: None,
            quote_id: None,
            route_fingerprint: None,
            error_class: None,
            retryable: None,
            unsupported_reason: None,
            effective_signer_mode: None,
            fallback_to_privy: None,
            fallback_reason: None,
            confirmation_registered_at_ms: Some(chrono::Utc::now().timestamp_millis()),
            pending_published_at_ms: Some(chrono::Utc::now().timestamp_millis()),
            requested_rail: None,
            accepted_rail: None,
            fee_policy_label: None,
            compute_priority_fee_micro_lamports: None,
            jito_tip_lamports: None,
            optimistic_state: None,
            jito_bundle_id: None,
            jito_accepted_at_ms: None,
            jito_retry_count: None,
            jito_retry_reasons: None,
            optimistic_applied_at_ms: None,
            optimistic_reverted_at_ms: None,
            final_truth_source: None,
            final_truth_at_ms: None,
            execution_constraints: None,
        };

        let payload_ttl = crate::services::trade_lifecycle::pending_payload_ttl_secs();
        if let Ok(payload_json) = serde_json::to_value(&pending_payload) {
            let _ = trading_cache
                .store_pending_trade_payload_by_id(&order_id_str, &payload_json, payload_ttl)
                .await;
            let _ = trading_cache
                .store_pending_trade_payload_by_id(&signature, &payload_json, payload_ttl)
                .await;
        }

        let _ = trading_cache
            .add_pending_signature_with_retention(
                &signature,
                chrono::Utc::now().timestamp_millis(),
                runtime_config()
                    .trading_queue
                    .pending_signature_retention_secs,
            )
            .await;

        trading_lifecycle_metrics().record_lifecycle_transition("queued", "pending");
        let queue_wait_ms = chrono::Utc::now()
            .timestamp_millis()
            .saturating_sub(queued_created_at_ms)
            .max(0) as u64;
        trading_lifecycle_metrics().record_trade_queue_wait_ms(queue_wait_ms);

        let insert_params = db::trade_transactions::CreateTradeTransactionParams {
            user_id,
            wallet_address: server_wallet_address.clone(),
            signature: signature.clone(),
            token_mint: token_mint.clone(),
            pool_address: String::new(),
            trade_type: trade_type.clone(),
            amount_in: rust_decimal::Decimal::from(
                amount_in_str.parse::<u64>().unwrap_or_default(),
            ),
            amount_out: rust_decimal::Decimal::from(expected_output),
            price: rust_decimal::Decimal::try_from(price).unwrap_or_default(),
            price_impact_bps: price_impact_bps as i32,
            priority_fee: priority_fee.map(|fee| fee as i64),
            recipient_address: recipient.clone(),
        };

        if let Err(e) = trade_tx_queries.insert_pending(insert_params).await {
            tracing::warn!(error = %e, signature = %signature, "Failed to insert pending trade");
        }

        let _ = trading_cache.remove_queued_order(&order_id_str).await;

        if let Some(ref idem_key) = idempotency_key {
            let _ = idempotency_store
                .set_status(
                    user_id,
                    idem_key,
                    "pending",
                    Some(&signature),
                    chrono::Duration::seconds(3600),
                )
                .await;
        }

        Ok(JobResult::Success)
    }

    async fn handle_submit_trade_v2(&self, job: &JobDefinition) -> Result<JobResult> {
        let JobType::SubmitTradeV2 {
            order_id,
            user_id,
            server_wallet_id,
            server_wallet_address,
            priority_fee,
            allow_server_reroute,
            is_hot: _,
            enqueued_at,
        } = &job.job_type
        else {
            return Ok(JobResult::Failure(
                "Invalid SubmitTradeV2 job payload".to_string(),
            ));
        };

        let trading_service = match self.context.trading_service.as_ref() {
            Some(service) => service.clone(),
            None => {
                return Ok(JobResult::Failure(
                    "Trading service unavailable".to_string(),
                ));
            }
        };

        let submit_context = TradeSubmitContext::new(
            self.context.db_manager.clone(),
            Some(self.context.cache_service.trading_cache().into()),
            trading_service,
            None,
            None,
            self.context.privy_client.clone(),
            if crate::services::trade_execution_stream::redpanda_submit_enabled() {
                trading_stream::TradeSubmitRequestedProducer::new(
                    &trading_stream::RedpandaConfig::from_env(),
                )
                .ok()
            } else {
                None
            },
            std::sync::Arc::new(std::sync::RwLock::new(None)),
        );
        let orchestrator = TradingV2Orchestrator::from_context(submit_context);
        let request = QueuedSwapExecutionRequest {
            order_id: *order_id,
            user_id: *user_id,
            server_wallet_id: server_wallet_id.clone(),
            server_wallet_address: server_wallet_address.clone(),
            priority_fee: *priority_fee,
            allow_server_reroute: *allow_server_reroute,
            enqueued_at_ms: enqueued_at.timestamp_millis(),
            create_order: None,
        };

        match orchestrator.execute_queued_swap(request).await {
            Ok(outcome) if outcome.response.status == "failed" => {
                tracing::warn!(
                    order_id = %order_id,
                    error_class = ?outcome.response.error_class,
                    "Canonical v2 trade execution finished in failed state"
                );
                Ok(JobResult::Success)
            }
            Ok(_) => Ok(JobResult::Success),
            Err(error) => Ok(JobResult::Failure(error.to_string())),
        }
    }

    async fn handle_expire_queued_trades(&self) -> Result<JobResult> {
        let trading_cache = self.context.cache_service.trading_cache();
        let timeout_secs = trade_queued_timeout_secs();
        let timeout_ms = (timeout_secs as i64) * 1000;
        let now_ms = chrono::Utc::now().timestamp_millis();

        let order_ids = match trading_cache
            .get_queued_order_ids(now_ms - timeout_ms, 500)
            .await
        {
            Ok(ids) => ids,
            Err(e) => {
                tracing::warn!(error = %e, "Failed to read queued trade order registry");
                return Ok(JobResult::Retry(
                    "Failed to read queued trade order registry".to_string(),
                ));
            }
        };

        let mut expired_count = 0usize;
        for order_id in order_ids {
            let payload_json = match trading_cache
                .get_pending_trade_payload_by_id(&order_id)
                .await
            {
                Ok(Some(payload_json)) => payload_json,
                Ok(None) => {
                    let _ = trading_cache.remove_queued_order(&order_id).await;
                    continue;
                }
                Err(e) => {
                    tracing::debug!(error = %e, order_id = %order_id, "Failed to load pending payload");
                    continue;
                }
            };

            let Ok(mut payload) = serde_json::from_value::<
                crate::services::trade_lifecycle::PendingTradePayload,
            >(payload_json) else {
                continue;
            };

            if payload.status != "queued" || (now_ms - payload.created_at_ms) <= timeout_ms {
                continue;
            }

            payload.status = "failed".to_string();
            payload.error_message = Some(format!(
                "Trade remained queued for more than {timeout_secs} seconds"
            ));

            if let Ok(order_uuid) = Uuid::parse_str(&payload.order_id) {
                let trade_v2_queries =
                    db::TradeV2Queries::new(self.context.db_manager.write_pool().clone());
                let current_order = trade_v2_queries.get_order(order_uuid).await.ok().flatten();
                let create_order = current_order
                    .as_ref()
                    .map(queued_create_payload_from_order)
                    .or_else(|| queued_create_payload_from_pending_payload(&payload, order_uuid));

                if crate::services::trade_projection_stream::projection_enabled() {
                    if let Some(producer) = self.context.trade_completed_producer.as_ref() {
                        let execution_constraints = current_order
                            .as_ref()
                            .map(|order| order.execution_constraints.clone())
                            .or_else(|| payload.execution_constraints.clone())
                            .unwrap_or_else(|| json!({}));
                        let flow_family = execution_constraints
                            .get("flow_family")
                            .and_then(serde_json::Value::as_str)
                            .map(|value| match value {
                                "stm_hot" => trading_stream::TradeFlowFamily::StmHot,
                                "jupiter_managed" => {
                                    trading_stream::TradeFlowFamily::JupiterManaged
                                }
                                _ => trading_stream::TradeFlowFamily::StmCold,
                            })
                            .unwrap_or_else(|| {
                                trading_stream::TradeFlowFamily::from_adapter(
                                    payload.adapter.as_deref().unwrap_or_default(),
                                    payload.provider.as_deref().unwrap_or_default(),
                                    false,
                                )
                            });
                        let submit_shard = execution_constraints
                            .get("submit_shard")
                            .and_then(serde_json::Value::as_u64)
                            .and_then(|value| u16::try_from(value).ok())
                            .unwrap_or(0);
                        let confirmation_shard = execution_constraints
                            .get("confirmation_shard")
                            .and_then(serde_json::Value::as_u64)
                            .and_then(|value| u16::try_from(value).ok())
                            .or(Some(submit_shard));
                        let input_mint = execution_constraints
                            .get("input_mint")
                            .and_then(serde_json::Value::as_str)
                            .map(ToString::to_string);
                        let output_mint = execution_constraints
                            .get("output_mint")
                            .and_then(serde_json::Value::as_str)
                            .map(ToString::to_string);
                        let event = trading_stream::TradeCompletedEvent {
                            order_id: order_uuid,
                            user_id: payload.user_id,
                            token_mint: payload.token_mint.clone(),
                            input_mint,
                            output_mint,
                            side: payload.trade_type.clone(),
                            flow_family,
                            submit_shard,
                            confirmation_shard,
                            status: "failed".to_string(),
                            lifecycle_seq: current_order
                                .as_ref()
                                .map(|order| (order.lifecycle_seq as u64).saturating_add(1))
                                .unwrap_or(2),
                            signature: payload.signature.clone(),
                            adapter: current_order
                                .as_ref()
                                .map(|order| order.adapter.clone())
                                .or_else(|| payload.adapter.clone())
                                .unwrap_or_default(),
                            provider: current_order
                                .as_ref()
                                .map(|order| order.provider.clone())
                                .or_else(|| payload.provider.clone())
                                .unwrap_or_default(),
                            amount_in: payload.amount_in.clone(),
                            minimum_out: payload.minimum_out.clone(),
                            expected_out: Some(payload.expected_out.clone()),
                            actual_out: payload.actual_out.clone(),
                            quote_id: current_order
                                .as_ref()
                                .and_then(|order| order.quote_id.clone())
                                .or_else(|| payload.quote_id.clone()),
                            route_fingerprint: current_order
                                .as_ref()
                                .and_then(|order| order.route_fingerprint.clone())
                                .or_else(|| payload.route_fingerprint.clone()),
                            token_decimals: Some(
                                current_order
                                    .as_ref()
                                    .and_then(|order| order.token_decimals.map(|value| value as u8))
                                    .unwrap_or(payload.token_decimals),
                            ),
                            quote_asset_decimals: Some(
                                current_order
                                    .as_ref()
                                    .map(|order| order.quote_asset_decimals as u8)
                                    .unwrap_or(payload.quote_asset_decimals),
                            ),
                            accepted_rail: payload.accepted_rail.clone(),
                            optimistic_state: payload.optimistic_state.clone(),
                            jito_accepted_at_ms: payload.jito_accepted_at_ms,
                            error_class: Some("queue_timeout".to_string()),
                            retryable: Some(true),
                            unsupported_reason: current_order
                                .as_ref()
                                .and_then(|order| order.unsupported_reason.clone())
                                .or_else(|| payload.unsupported_reason.clone()),
                            error_message: payload.error_message.clone(),
                            created_at_ms: payload.created_at_ms,
                            confirmed_at_ms: None,
                            published_at_ms: now_ms,
                            create_order,
                        };
                        let _ = producer.send(&event).await;
                    }
                } else {
                    let outbox_payload = match current_order {
                        Some(current_order) => serde_json::json!({
                            "order_id": current_order.order_id,
                            "user_id": current_order.user_id,
                            "signature": current_order.signature,
                            "token_mint": current_order.token_mint,
                            "side": current_order.side,
                            "status": "failed",
                            "amount_in": current_order.amount_in.to_string(),
                            "minimum_out": current_order.minimum_out.to_string(),
                            "adapter": current_order.adapter,
                            "provider": current_order.provider,
                            "lifecycle_seq": current_order.lifecycle_seq + 1,
                            "accepted_rail": payload.accepted_rail.clone(),
                            "optimistic_state": payload.optimistic_state.clone(),
                            "jito_accepted_at_ms": payload.jito_accepted_at_ms,
                            "error_class": "queue_timeout",
                            "retryable": true,
                            "unsupported_reason": current_order.unsupported_reason,
                            "error_message": payload.error_message.clone(),
                            "created_at": current_order.created_at.timestamp_millis(),
                            "confirmed_at": serde_json::Value::Null,
                        }),
                        None => serde_json::json!({
                            "order_id": order_uuid,
                            "user_id": payload.user_id,
                            "signature": payload.signature.clone(),
                            "token_mint": payload.token_mint.clone(),
                            "side": payload.trade_type.clone(),
                            "status": "failed",
                            "amount_in": payload.amount_in.clone(),
                            "minimum_out": payload.minimum_out.clone(),
                            "expected_out": payload.expected_out.clone(),
                            "actual_out": payload.actual_out.clone(),
                            "token_decimals": payload.token_decimals,
                            "quote_asset_decimals": payload.quote_asset_decimals,
                            "adapter": serde_json::Value::Null,
                            "provider": serde_json::Value::Null,
                            "lifecycle_seq": 2u64,
                            "accepted_rail": payload.accepted_rail.clone(),
                            "optimistic_state": payload.optimistic_state.clone(),
                            "jito_accepted_at_ms": payload.jito_accepted_at_ms,
                            "error_class": "queue_timeout",
                            "retryable": true,
                            "unsupported_reason": serde_json::Value::Null,
                            "error_message": payload.error_message.clone(),
                            "created_at": payload.created_at_ms,
                            "confirmed_at": serde_json::Value::Null,
                        }),
                    };
                    let _ = trade_v2_queries
                        .transition_order_with_event_and_outbox(
                            db::TransitionTradeOrderV2Params {
                                order_id: order_uuid,
                                expected_status: Some("queued".to_string()),
                                to_status: "failed".to_string(),
                                event_type: "trade.failed".to_string(),
                                signature: None,
                                expected_out: None,
                                actual_out: None,
                                error_class: Some("queue_timeout".to_string()),
                                retryable: Some(true),
                                unsupported_reason: None,
                                error_message: payload.error_message.clone(),
                                execution_constraints: None,
                                payload: serde_json::json!({
                                    "state": "failed",
                                    "error_message": payload.error_message.clone(),
                                    "accepted_rail": payload.accepted_rail.clone(),
                                    "optimistic_state": payload.optimistic_state.clone(),
                                    "jito_accepted_at_ms": payload.jito_accepted_at_ms,
                                }),
                            },
                            "trade.order.lifecycle",
                            outbox_payload,
                        )
                        .await;
                }
            }

            crate::services::trade_lifecycle::delete_terminal_trade_payloads(
                &trading_cache,
                &payload.order_id,
                payload.signature.as_deref(),
            )
            .await;
            trading_lifecycle_metrics().record_lifecycle_transition("queued", "failed");
            self.release_user_inflight_slot(&trading_cache, payload.user_id, &payload.order_id)
                .await;
            let _ = trading_cache.remove_queued_order(&payload.order_id).await;
            self.refresh_user_balance_and_transaction_cache(
                payload.user_id,
                &payload.wallet_address,
            )
            .await;
            expired_count += 1;
        }

        if expired_count > 0 {
            tracing::info!(
                expired_count = expired_count,
                timeout_secs = timeout_secs,
                "Expired stale queued trade payloads"
            );
        }

        Ok(JobResult::Success)
    }

    pub async fn reconcile_pending_trade_signature(
        &self,
        signature: &str,
        observation: PendingTradeConfirmationObservation,
    ) -> Result<()> {
        let trading_cache = self.context.cache_service.trading_cache();
        let Some(resolved_payload) = self
            .load_pending_trade_payload_for_terminal(&trading_cache, signature)
            .await?
        else {
            return Ok(());
        };
        let mut payload = resolved_payload.payload;
        let signature_payload_stale_while_order_pending_visible =
            resolved_payload.signature_payload_stale_while_order_pending_visible;

        if payload.status != "pending" {
            if payload.status == "confirmed" || payload.status == "failed" {
                let _ = trading_cache.remove_pending_signature(signature).await;
                let _ = trading_cache.remove_queued_order(&payload.order_id).await;
                self.release_user_inflight_slot(&trading_cache, payload.user_id, &payload.order_id)
                    .await;
            }
            return Ok(());
        }

        let trade_tx_queries =
            db::TradeTransactionQueries::new(self.context.db_manager.write_pool().clone());
        let now_ms = chrono::Utc::now().timestamp_millis();
        let pending_timeout_ms = (trade_pending_timeout_secs() as i64).saturating_mul(1000);

        let mut terminal = false;
        let mut confirmed = false;
        let trade_v2_queries = TradeV2Queries::new(self.context.db_manager.write_pool().clone());
        let order_uuid = Uuid::parse_str(&payload.order_id).ok();
        let current_order = if let Some(order_id) = order_uuid {
            trade_v2_queries.get_order(order_id).await.ok().flatten()
        } else {
            None
        };

        match observation.chain_status {
            PendingTradeChainStatus::Confirmed => {
                let fetched_actual_out = self
                    .try_fetch_actual_amount_out_for_confirmed_trade(
                        signature,
                        &payload,
                        current_order.as_ref(),
                    )
                    .await;
                let amount_out_final = resolved_confirmed_amount_out(&payload, fetched_actual_out);
                if fetched_actual_out.is_some()
                    && payload.amount_out != amount_out_final.to_string()
                {
                    tracing::info!(
                        signature = %signature,
                        expected_amount_out = %payload.amount_out,
                        actual_amount_out = amount_out_final,
                        trade_type = %payload.trade_type,
                        "Adjusted confirmed amount_out to on-chain actual before raw trade publish"
                    );
                }
                if payload.trade_type == "send" {
                    let _ = trade_tx_queries.mark_confirmed(signature, None).await;
                } else {
                    let _ = trade_tx_queries
                        .mark_confirmed_with_amount_out(
                            signature,
                            None,
                            rust_decimal::Decimal::from(amount_out_final),
                        )
                        .await;

                    let amount_out_decimal = rust_decimal::Decimal::from(amount_out_final);
                    let _ = trade_tx_queries
                        .update_amount_out(signature, amount_out_decimal)
                        .await;
                    if let Some(order_id) = order_uuid {
                        let _ = trade_v2_queries
                            .update_actual_out(order_id, amount_out_decimal)
                            .await;
                    }
                }

                apply_confirmed_terminal_payload(&mut payload, amount_out_final);
                terminal = true;
                confirmed = true;
            }
            PendingTradeChainStatus::Failed(error_message) => {
                let _ = trade_tx_queries
                    .mark_failed(signature, &error_message)
                    .await;
                payload.status = "failed".to_string();
                payload.error_message = Some(error_message);
                terminal = true;
            }
            PendingTradeChainStatus::PendingUnknown => {
                if now_ms.saturating_sub(payload.created_at_ms) > pending_timeout_ms {
                    let timeout_message = format!(
                        "Trade remained pending for more than {} seconds",
                        trade_pending_timeout_secs()
                    );
                    let _ = trade_tx_queries
                        .mark_failed(signature, &timeout_message)
                        .await;
                    payload.status = "failed".to_string();
                    payload.error_message = Some(timeout_message);
                    terminal = true;
                }
            }
        }

        if !terminal {
            return Ok(());
        }

        let observed_confirmation_detected_at_ms = observation
            .detected_at_ms
            .unwrap_or_else(|| chrono::Utc::now().timestamp_millis());
        payload.final_truth_source = Some(observation.source_used.to_string());
        payload.final_truth_at_ms = Some(observed_confirmation_detected_at_ms);
        if confirmed {
            payload.optimistic_state = Some("chain_observed".to_string());
        } else if payload.optimistic_state.is_some() {
            payload.optimistic_state = Some("optimistic_reverted".to_string());
            payload.optimistic_reverted_at_ms = Some(chrono::Utc::now().timestamp_millis());
        }
        trade_latency::update_v2_order_trace(Some(&trading_cache), &payload.order_id, |trace| {
            trace
                .confirmation_detected_at_ms
                .get_or_insert(observed_confirmation_detected_at_ms);
            trace
                .confirmation_source
                .get_or_insert(observation.source_name.to_string());
            trace
                .confirmation_source_used
                .get_or_insert(observation.source_used.to_string());
            trace.yellowstone_stream_healthy = observation.yellowstone_stream_healthy;
            trace.confirmation_batch_rpc_latency_ms = observation.rpc_latency_ms;
            trace.confirmation_fallback_delay_ms = Some(observation.fallback_delay_ms);
            trace.final_truth_source = Some(observation.source_used.to_string());
            trace.final_truth_at_ms = Some(observed_confirmation_detected_at_ms);
            trace.yellowstone_missed_while_healthy = Some(
                trace.yellowstone_missed_while_healthy.unwrap_or(false)
                    || (observation.source_used == "rpc_fallback"
                        && observation.yellowstone_stream_healthy == Some(true)),
            );
            trace.confirmation_signature_age_ms = Some(
                observed_confirmation_detected_at_ms
                    .saturating_sub(
                        trace.rpc_sent_at_ms.unwrap_or(
                            trace
                                .confirmation_registered_at_ms
                                .unwrap_or(payload.created_at_ms),
                        ),
                    )
                    .max(0) as u64,
            );
            if observation.source_used == "yellowstone" {
                trace.yellowstone_first_seen_at_ms = Some(
                    trace
                        .yellowstone_first_seen_at_ms
                        .unwrap_or(observed_confirmation_detected_at_ms),
                );
            }
            if observation.used_rpc_fallback {
                trace.rpc_fallback_first_seen_at_ms = Some(
                    trace
                        .rpc_fallback_first_seen_at_ms
                        .unwrap_or(observed_confirmation_detected_at_ms),
                );
            }
            trace.terminal_publish_attempted_at_ms = Some(chrono::Utc::now().timestamp_millis());
            trace.signature_payload_stale_while_order_pending_visible = Some(
                trace
                    .signature_payload_stale_while_order_pending_visible
                    .unwrap_or(false)
                    || signature_payload_stale_while_order_pending_visible,
            );
        })
        .await;
        trade_latency::mirror_v2_order_trace_to_signature(
            Some(&trading_cache),
            &payload.order_id,
            signature,
        )
        .await;

        if should_defer_terminal_lifecycle(&payload) {
            let deferred_at_ms = chrono::Utc::now().timestamp_millis();
            trade_latency::update_v2_order_trace(
                Some(&trading_cache),
                &payload.order_id,
                |trace| {
                    trace.terminal_publish_deferred_at_ms = Some(deferred_at_ms);
                    trace.signature_payload_stale_while_order_pending_visible = Some(
                        trace
                            .signature_payload_stale_while_order_pending_visible
                            .unwrap_or(false)
                            || signature_payload_stale_while_order_pending_visible,
                    );
                },
            )
            .await;
            trade_latency::mirror_v2_order_trace_to_signature(
                Some(&trading_cache),
                &payload.order_id,
                signature,
            )
            .await;
            return Ok(());
        }

        let trace = trade_latency::load_trade_latency_trace(
            &trading_cache,
            &trade_latency::v2_order_trace_key(&payload.order_id),
        )
        .await
        .ok()
        .flatten();
        if let Some(accepted_rail) = payload
            .accepted_rail
            .clone()
            .or_else(|| {
                trace
                    .as_ref()
                    .and_then(|trace| trace.broadcast_accepted_rail.clone())
            })
            .filter(|rail| !rail.trim().is_empty())
        {
            let _ = trading_cache
                .append_trade_rail_outcome(
                    cache::constants::cluster_cache_namespace(),
                    &accepted_rail,
                    &cache::modules::trading_cache::TradeRailOutcomeSample {
                        success: confirmed,
                        terminal_at_ms: observed_confirmation_detected_at_ms,
                        source: observation.source_used.to_string(),
                    },
                )
                .await;
        }
        let confirmation_detected_at_ms = trace
            .as_ref()
            .and_then(|trace| trace.confirmation_detected_at_ms)
            .unwrap_or(observed_confirmation_detected_at_ms);
        let rpc_sent_at_ms = trace
            .as_ref()
            .and_then(|trace| trace.rpc_sent_at_ms)
            .unwrap_or(
                payload
                    .confirmation_registered_at_ms
                    .unwrap_or(payload.created_at_ms),
            );
        let rpc_to_confirmation_ms = confirmation_detected_at_ms
            .saturating_sub(rpc_sent_at_ms)
            .max(0) as u64;
        trading_lifecycle_metrics().record_trade_confirm_latency_ms(rpc_to_confirmation_ms);
        trading_lifecycle_metrics().record_stage_latency_ms(
            "v2",
            "rpc_sent_to_confirmation_detected",
            rpc_to_confirmation_ms,
        );

        if confirmed {
            self.store_pending_trade_payload(&trading_cache, &payload)
                .await;
            crate::services::trade_lifecycle::reconcile_optimistic_trade_terminal_status(
                &trading_cache,
                &payload,
            )
            .await;

            let user_confirmed_published_at_ms = chrono::Utc::now().timestamp_millis();
            let confirmation_to_user_confirmed_ms = user_confirmed_published_at_ms
                .saturating_sub(confirmation_detected_at_ms)
                .max(0) as u64;
            trading_lifecycle_metrics().record_stage_latency_ms(
                "v2",
                "confirmation_detected_to_terminal_fast_path",
                confirmation_to_user_confirmed_ms,
            );
            trading_lifecycle_metrics().record_stage_latency_ms(
                "v2",
                "confirmation_detected_to_user_confirmed",
                confirmation_to_user_confirmed_ms,
            );
            trade_latency::update_v2_order_trace(
                Some(&trading_cache),
                &payload.order_id,
                |trace| {
                    trace.user_confirmed_published_at_ms = Some(user_confirmed_published_at_ms);
                    trace.optimistic_state = payload.optimistic_state.clone();
                    trace.final_status = Some(payload.status.clone());
                    trace.error_message = payload.error_message.clone();
                },
            )
            .await;
            trade_latency::mirror_v2_order_trace_to_signature(
                Some(&trading_cache),
                &payload.order_id,
                signature,
            )
            .await;

            self.finalize_confirmed_trade_post_publish(
                payload,
                signature.to_string(),
                current_order,
                user_confirmed_published_at_ms,
            )
            .await;
            return Ok(());
        }

        self.store_pending_trade_payload(&trading_cache, &payload)
            .await;
        crate::services::trade_lifecycle::reconcile_optimistic_trade_terminal_status(
            &trading_cache,
            &payload,
        )
        .await;

        trade_latency::update_v2_order_trace(Some(&trading_cache), &payload.order_id, |trace| {
            trace.optimistic_state = payload.optimistic_state.clone();
            trace.optimistic_reverted_at_ms = payload.optimistic_reverted_at_ms;
            trace.final_status = Some(payload.status.clone());
            trace.error_message = payload.error_message.clone();
        })
        .await;
        trade_latency::mirror_v2_order_trace_to_signature(
            Some(&trading_cache),
            &payload.order_id,
            signature,
        )
        .await;
        let repaired_order = self
            .ensure_projected_order_for_terminal(&payload, current_order, signature)
            .await;
        if let Err(error) = self
            .publish_trade_completed_event(
                &payload,
                repaired_order.as_ref(),
                signature,
                false,
                None,
            )
            .await
        {
            tracing::warn!(
                error = %error,
                signature = %signature,
                order_id = %payload.order_id,
                "Failed to publish failed trade completed event"
            );
        } else {
            let completed_event_published_at_ms = chrono::Utc::now().timestamp_millis();
            trade_latency::update_v2_order_trace(
                Some(&trading_cache),
                &payload.order_id,
                |trace| {
                    trace.completed_event_published_at_ms = Some(completed_event_published_at_ms);
                    trace.final_status = Some(payload.status.clone());
                    trace.error_message = payload.error_message.clone();
                },
            )
            .await;
            trade_latency::mirror_v2_order_trace_to_signature(
                Some(&trading_cache),
                &payload.order_id,
                signature,
            )
            .await;
            if let Ok(Some(trace)) = trading_cache
                .get_trade_latency_trace(&trade_latency::v2_order_trace_key(&payload.order_id))
                .await
            {
                if let Some(confirmation_detected_at_ms) = trace.confirmation_detected_at_ms {
                    let lag_ms = completed_event_published_at_ms
                        .saturating_sub(confirmation_detected_at_ms)
                        .max(0) as u64;
                    trading_lifecycle_metrics().record_stage_latency_ms(
                        "v2",
                        "confirmation_detected_to_completed_event_published",
                        lag_ms,
                    );
                }
            }
        }
        let _ = trading_cache.remove_pending_signature(signature).await;
        let _ = trading_cache.remove_queued_order(&payload.order_id).await;
        self.release_user_inflight_slot(&trading_cache, payload.user_id, &payload.order_id)
            .await;
        self.refresh_user_balance_and_transaction_cache(payload.user_id, &payload.wallet_address)
            .await;

        Ok(())
    }

    async fn build_confirmed_trade_event(
        &self,
        order: &db::TradeOrderV2,
        payload: &crate::services::trade_lifecycle::PendingTradePayload,
        signature: &str,
    ) -> Option<TradeEvent> {
        if !matches!(payload.trade_type.as_str(), "buy" | "sell") {
            return None;
        }

        let (price_sol_f64, market_cap_f64, bonding_curve_progress, virtual_pool, quote_reserve) =
            if order.adapter == "pump_stm" {
                let Some(trading_service) = self.context.trading_service.as_ref() else {
                    tracing::warn!(
                        signature = %signature,
                        token_mint = %payload.token_mint,
                        "Skipping confirmed raw trade event because trading service is unavailable for STM"
                    );
                    return None;
                };
                let (_, validated_pool_address, pool_state) = match trading_service
                    .validated_pool_state_for_token_fresh(&payload.token_mint)
                    .await
                {
                    Ok(values) => values,
                    Err(error) => {
                        tracing::warn!(
                            error = %error,
                            token_mint = %payload.token_mint,
                            signature = %signature,
                            "Failed to validate STM pool while building confirmed raw trade event"
                        );
                        return None;
                    }
                };

                let fallback_total_supply_raw = std::env::var("INITIAL_TOTAL_SUPPLY")
                    .ok()
                    .and_then(|raw| raw.parse::<u64>().ok())
                    .unwrap_or(1_000_000_000_000_000);
                let total_supply_raw = match self
                    .context
                    .token_indexing_queries
                    .get_token_by_mint(&payload.token_mint)
                    .await
                    .ok()
                    .flatten()
                    .and_then(|token| token.total_supply.round().to_u64())
                {
                    Some(value) if value > pool_state.base_reserve => value,
                    _ => fallback_total_supply_raw,
                };
                let migration_threshold = std::env::var("DEFAULT_MIGRATION_THRESHOLD")
                    .ok()
                    .and_then(|raw| raw.parse::<u64>().ok())
                    .unwrap_or(300_000_000_000);

                let price_sol_f64 = pool_state.get_ui_price();
                let market_cap_f64 = calculate_full_supply_market_cap(
                    total_supply_raw,
                    payload.token_decimals,
                    price_sol_f64,
                );
                let bonding_curve_progress = calculate_bonding_curve_progress(
                    Decimal::from_f64(market_cap_f64 * 10_f64.powi(9)).unwrap_or_default(),
                    Decimal::from(migration_threshold),
                );
                (
                    price_sol_f64,
                    market_cap_f64,
                    Decimal::from_f64(bonding_curve_progress).unwrap_or_default(),
                    if payload.pool_address.is_empty() {
                        validated_pool_address.to_string()
                    } else {
                        payload.pool_address.clone()
                    },
                    Some(Decimal::from(pool_state.quote_reserve)),
                )
            } else {
                let price_sol_f64 = Decimal::from_str(&payload.price)
                    .ok()
                    .and_then(|value| value.to_f64())
                    .unwrap_or_default();
                let headline = self
                    .context
                    .trade_indexing_queries
                    .get_token_headline_metrics(std::slice::from_ref(&payload.token_mint))
                    .await
                    .ok()
                    .and_then(|mut rows| rows.pop());
                (
                    price_sol_f64,
                    headline
                        .as_ref()
                        .and_then(|row| row.market_cap)
                        .and_then(|value| value.to_f64())
                        .unwrap_or_default(),
                    headline
                        .as_ref()
                        .and_then(|row| row.bonding_curve_progress)
                        .unwrap_or_default(),
                    if payload.pool_address.is_empty() {
                        payload.token_mint.clone()
                    } else {
                        payload.pool_address.clone()
                    },
                    None,
                )
            };
        let trading_cache = self.context.cache_service.trading_cache();
        let sol_usd_price = self.load_cached_sol_usd_price(&trading_cache).await;

        let input_decimals = if payload.trade_type == "buy" {
            payload.quote_asset_decimals
        } else {
            payload.token_decimals
        };
        let output_decimals = if payload.trade_type == "buy" {
            payload.token_decimals
        } else {
            payload.quote_asset_decimals
        };
        let input_amount_ui = raw_amount_to_ui_decimal(&payload.amount_in, input_decimals);
        let output_amount_ui = raw_amount_to_ui_decimal(&payload.amount_out, output_decimals);
        let (amount_sol, amount_token, trade_type) = if payload.trade_type == "buy" {
            (input_amount_ui, output_amount_ui, TradeType::Buy)
        } else {
            (output_amount_ui, input_amount_ui, TradeType::Sell)
        };
        let authoritative_price_sol = Decimal::from_f64(price_sol_f64).unwrap_or_default();
        let effective_price_sol = confirmed_trade_price_sol(
            &order.adapter,
            authoritative_price_sol,
            amount_sol,
            amount_token,
        );

        Some(TradeEvent {
            event_id: Uuid::new_v4(),
            order_id: Some(order.order_id.to_string()),
            timestamp_ms: order
                .confirmed_at
                .map(|value| value.timestamp_millis())
                .unwrap_or_else(|| Utc::now().timestamp_millis()),
            token_mint: payload.token_mint.clone(),
            transaction_hash: signature.to_string(),
            transaction_type: trade_type,
            price_sol: effective_price_sol,
            amount_sol,
            amount_token,
            user_address: payload.wallet_address.clone(),
            virtual_pool,
            bonding_curve_progress,
            market_cap: Decimal::from_f64(market_cap_f64).unwrap_or_default(),
            quote_reserve,
            sol_usd_price,
        })
    }

    async fn publish_confirmed_trade_event(
        &self,
        trading_cache: &cache::modules::trading_cache::TradingCache,
        event: &TradeEvent,
    ) {
        match trading_cache
            .is_raw_trade_emitted(&event.transaction_hash)
            .await
        {
            Ok(true) => return,
            Ok(false) => {}
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    signature = %event.transaction_hash,
                    "Failed to check confirmed raw trade emission state"
                );
                return;
            }
        }

        if let Some(producer) = self.context.trade_raw_producer.as_ref() {
            match producer.send(&event).await {
                Ok(()) => {
                    let raw_trade_emitted_at_ms = Utc::now().timestamp_millis();
                    let _ = trading_cache
                        .mark_raw_trade_emitted(
                            &event.transaction_hash,
                            cache::constants::TTL_PROCESSED_TX,
                        )
                        .await;
                    crate::metrics::trading_lifecycle_metrics()
                        .record_confirmed_raw_trade_published();
                    if let Some(order_id) = event.order_id.as_deref() {
                        trade_latency::update_v2_order_trace(
                            Some(trading_cache),
                            order_id,
                            |trace| {
                                trace.raw_trade_emitted_at_ms = Some(raw_trade_emitted_at_ms);
                            },
                        )
                        .await;
                        trade_latency::mirror_v2_order_trace_to_signature(
                            Some(trading_cache),
                            order_id,
                            &event.transaction_hash,
                        )
                        .await;
                    }
                    crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
                        "v2",
                        "confirmed_to_raw_trade_emitted",
                        raw_trade_emitted_at_ms
                            .saturating_sub(event.timestamp_ms)
                            .max(0) as u64,
                    );
                }
                Err(error) => {
                    tracing::warn!(
                        error = %error,
                        signature = %event.transaction_hash,
                        token_mint = %event.token_mint,
                        "Failed to publish confirmed raw trade event"
                    );
                }
            }
        }
    }

    async fn publish_confirmed_public_fast_path(
        &self,
        trading_cache: &cache::modules::trading_cache::TradingCache,
        event: &TradeEvent,
    ) -> ConfirmedPublicFastPathOutcome {
        let mut outcome = ConfirmedPublicFastPathOutcome::default();

        match trading_cache
            .mark_canonical_public_fast_path(
                &event.transaction_hash,
                cache::constants::TTL_PROCESSED_TX,
            )
            .await
        {
            Ok(true) => {
                outcome.claimed = true;
            }
            Ok(false) => return outcome,
            Err(error) => {
                outcome.had_failures = true;
                tracing::warn!(
                    error = %error,
                    signature = %event.transaction_hash,
                    token_mint = %event.token_mint,
                    "Failed to claim canonical public fast path"
                );
                return outcome;
            }
        }

        let cached_trade = cached_trade_from_trade_event(event);
        match trading_cache
            .trades
            .push_trade(&event.token_mint, &cached_trade)
            .await
        {
            Ok(()) => match trading_cache
                .trades
                .publish_trade(&event.token_mint, &cached_trade)
                .await
            {
                Ok(()) => {
                    outcome.trade_published = true;
                    if let Some(order_id) = event.order_id.as_deref() {
                        let published_at_ms = Utc::now().timestamp_millis();
                        trade_latency::update_v2_order_trace(
                            Some(trading_cache),
                            order_id,
                            |trace| {
                                trace.public_trade_published_at_ms = Some(published_at_ms);
                            },
                        )
                        .await;
                    }
                }
                Err(error) => {
                    outcome.had_failures = true;
                    tracing::warn!(
                        error = %error,
                        signature = %event.transaction_hash,
                        token_mint = %event.token_mint,
                        "Failed to publish confirmed public fast-path trade"
                    );
                }
            },
            Err(error) => {
                outcome.had_failures = true;
                tracing::warn!(
                    error = %error,
                    signature = %event.transaction_hash,
                    token_mint = %event.token_mint,
                    "Failed to push confirmed public fast-path trade"
                );
            }
        }

        for &interval_ms in trading_stream::transform::ALL_INTERVALS {
            let current_candle = match trading_cache
                .get_current_ohlc_candle(&event.token_mint, interval_ms)
                .await
            {
                Ok(current) => current,
                Err(error) => {
                    outcome.had_failures = true;
                    tracing::warn!(
                        error = %error,
                        signature = %event.transaction_hash,
                        token_mint = %event.token_mint,
                        interval_ms,
                        "Failed to read current candle for confirmed public fast path"
                    );
                    None
                }
            };
            let seed_candle = if current_candle.is_some() {
                current_candle
            } else {
                match trading_cache
                    .get_ohlc_candles(&event.token_mint, interval_ms, 1)
                    .await
                {
                    Ok(mut candles) => candles.pop(),
                    Err(error) => {
                        outcome.had_failures = true;
                        tracing::warn!(
                            error = %error,
                            signature = %event.transaction_hash,
                            token_mint = %event.token_mint,
                            interval_ms,
                            "Failed to load retained candle for confirmed public fast path"
                        );
                        None
                    }
                }
            };
            let applied =
                trading_stream::transform::ohlc_transformer::apply_trade_to_current_candle(
                    seed_candle.as_ref(),
                    event.timestamp_ms,
                    interval_ms,
                    event.price_sol,
                    event.amount_sol,
                );

            if let Err(error) = trading_cache
                .ohlc
                .set_current_candle(&event.token_mint, interval_ms, &applied.current)
                .await
            {
                outcome.had_failures = true;
                tracing::warn!(
                    error = %error,
                    signature = %event.transaction_hash,
                    token_mint = %event.token_mint,
                    interval_ms,
                    bucket_ts = applied.current.bucket_ts,
                    "Failed to publish confirmed public fast-path OHLC candle"
                );
                continue;
            }

            outcome.ohlc_published = true;
        }

        if outcome.ohlc_published {
            if let Some(order_id) = event.order_id.as_deref() {
                let published_at_ms = Utc::now().timestamp_millis();
                trade_latency::update_v2_order_trace(Some(trading_cache), order_id, |trace| {
                    trace.public_ohlc_published_at_ms = Some(published_at_ms);
                })
                .await;
            }
        }

        match trading_cache
            .token_details
            .mark_token_active(&event.token_mint)
            .await
        {
            Ok(()) => {
                outcome.token_marked_active = true;
                if let Some(order_id) = event.order_id.as_deref() {
                    let published_at_ms = Utc::now().timestamp_millis();
                    trade_latency::update_v2_order_trace(Some(trading_cache), order_id, |trace| {
                        trace.public_token_published_at_ms = Some(published_at_ms);
                    })
                    .await;
                }
            }
            Err(error) => {
                outcome.had_failures = true;
                tracing::warn!(
                    error = %error,
                    signature = %event.transaction_hash,
                    token_mint = %event.token_mint,
                    "Failed to mark token active during confirmed public fast path"
                );
            }
        }

        self.invalidate_confirmed_trade_read_caches(&event.token_mint)
            .await;

        outcome
    }

    async fn invalidate_confirmed_trade_read_caches(&self, token_mint: &str) {
        let cache_client = self.context.cache_service.create_cache_client();
        let pattern = format!(
            "{}:{token_mint}:*",
            cache::cluster_scoped_prefix("chart:v2")
        );
        if let Err(error) = cache_client.scan_delete(&pattern, 128).await {
            tracing::debug!(
                error = %error,
                token_mint = %token_mint,
                "Failed to invalidate chart response cache after confirmed public fast path"
            );
        }

        let token_details_key = format!(
            "{}:{token_mint}",
            cache::cluster_scoped_prefix(cache::constants::PREFIX_TOKEN_API_DETAILS)
        );
        if let Err(error) = cache_client.delete(&token_details_key).await {
            tracing::debug!(
                error = %error,
                token_mint = %token_mint,
                "Failed to invalidate token details response cache after confirmed public fast path"
            );
        }
    }

    async fn load_cached_sol_usd_price(
        &self,
        trading_cache: &cache::modules::trading_cache::TradingCache,
    ) -> Option<Decimal> {
        use redis::AsyncCommands;

        let mut conn = match trading_cache.redis_handle().get_connection().await {
            Ok(conn) => conn,
            Err(_) => return None,
        };
        let price_str = match conn.get::<_, Option<String>>("solana:price").await {
            Ok(value) => value,
            Err(_) => return None,
        }?;
        Decimal::from_str(&price_str).ok()
    }

    async fn release_user_inflight_slot(
        &self,
        trading_cache: &cache::modules::trading_cache::TradingCache,
        user_id: Uuid,
        order_id: &str,
    ) {
        if let Err(e) = trading_cache.remove_user_inflight(user_id, order_id).await {
            tracing::debug!(
                error = %e,
                user_id = %user_id,
                order_id = %order_id,
                "Failed to release user inflight slot"
            );
        }
    }

    async fn update_pending_payload_failed(
        &self,
        trading_cache: &cache::modules::trading_cache::TradingCache,
        order_id: &str,
        signature: Option<&str>,
        message: &str,
    ) {
        if let Ok(Some(payload_json)) = trading_cache
            .get_pending_trade_payload_by_id(order_id)
            .await
        {
            if let Ok(mut payload) = serde_json::from_value::<
                crate::services::trade_lifecycle::PendingTradePayload,
            >(payload_json)
            {
                payload.status = "failed".to_string();
                payload.error_message = Some(message.to_string());
                crate::services::trade_lifecycle::delete_terminal_trade_payloads(
                    trading_cache,
                    order_id,
                    signature,
                )
                .await;
                self.release_user_inflight_slot(trading_cache, payload.user_id, &payload.order_id)
                    .await;
                self.refresh_user_balance_and_transaction_cache(
                    payload.user_id,
                    &payload.wallet_address,
                )
                .await;
            }
        }
    }

    async fn release_idempotency_lock(
        &self,
        trading_cache: &cache::modules::trading_cache::TradingCache,
        lock_key: &Option<String>,
    ) {
        if let Some(lock_key) = lock_key {
            let _ = trading_cache.release_idempotency_lock(lock_key).await;
        }
    }

    async fn refresh_user_balance_and_transaction_cache(
        &self,
        user_id: Uuid,
        wallet_address: &str,
    ) {
        let cache_client = self.context.cache_service.create_cache_client();
        let trading_cache = self.context.cache_service.trading_cache();
        let trade_v2_queries = db::TradeV2Queries::new(self.context.db_manager.read_pool().clone());
        bump_user_transactions_cache_version(Some(&cache_client), user_id).await;
        rebuild_cache_and_publish_user_balance(
            user_id,
            wallet_address,
            Some(&cache_client),
            Some(&trading_cache),
            &self.context.token_indexing_queries,
            &self.context.trade_indexing_queries,
            &trade_v2_queries,
            UserBalanceWsSource::V2,
        )
        .await;
    }

    // Individual job handlers
    async fn handle_send_user_notification(
        &self,
        user_id: Uuid,
        notification_type: &str,
        message: &str,
        metadata: Option<serde_json::Value>,
    ) -> Result<JobResult> {
        let metadata_value = metadata.unwrap_or_else(|| serde_json::json!({}));

        // Persist notification for HTTP feed consumption.
        let record = self
            .context
            .notification_queries
            .create_notification(
                user_id,
                notification_type,
                message,
                message,
                None,
                None,
                Some(metadata_value.clone()),
            )
            .await?;

        // Build payload from metadata for WebSocket.
        let payload = serde_json::json!({
            "message": record.body,
            "metadata": metadata_value,
        });

        let websocket_message = shared::types::WebSocketMessage::UserNotification {
            notification_type: notification_type.to_string(),
            payload,
        };

        self.context
            .websocket_manager
            .broadcast_user_notification(user_id, websocket_message)
            .await?;

        tracing::info!(
            user_id = %user_id,
            notification_type = notification_type,
            "Persisted and sent user notification"
        );

        Ok(JobResult::Success)
    }

    async fn handle_send_push_notification(
        &self,
        user_id: Uuid,
        title: &str,
        body: &str,
        data: Option<&serde_json::Value>,
        high_priority: bool,
    ) -> Result<JobResult> {
        // Fetch device tokens for this user.
        let devices = self
            .context
            .push_device_queries
            .list_devices_for_user(user_id)
            .await?;

        if devices.is_empty() {
            tracing::debug!(user_id = %user_id, "No push devices registered; skipping push");
            return Ok(JobResult::Success);
        }

        let push = match FirebasePushService::from_env() {
            Ok(push) => push,
            Err(error) => {
                tracing::error!(
                    user_id = %user_id,
                    error = %error,
                    retryable = error.is_retryable(),
                    "Failed to initialize Firebase push service"
                );

                return Ok(classify_push_job_error(error));
            }
        };

        let mut sent = 0u64;
        let mut transient_failed = 0u64;
        let mut permanent_failed = 0u64;

        for device in devices {
            // Only support FCM for now.
            if device.token_type != "fcm" {
                continue;
            }

            match push
                .send_to_token(&device.token, title, body, None, data, high_priority)
                .await
            {
                Ok(()) => {
                    sent += 1;
                }
                Err(error) => {
                    if error.is_permanent_device_error() {
                        permanent_failed += 1;

                        if let Err(cleanup_error) = self
                            .context
                            .push_device_queries
                            .unregister_device(user_id, &device.token)
                            .await
                        {
                            tracing::warn!(
                                user_id = %user_id,
                                device_id = %device.id,
                                platform = %device.platform,
                                error = %cleanup_error,
                                "Failed to unregister invalid push device after permanent FCM failure"
                            );
                        } else {
                            tracing::info!(
                                user_id = %user_id,
                                device_id = %device.id,
                                platform = %device.platform,
                                "Unregistered push device after permanent FCM failure"
                            );
                        }
                    } else {
                        transient_failed += 1;
                    }

                    tracing::warn!(
                        user_id = %user_id,
                        device_id = %device.id,
                        platform = %device.platform,
                        retryable = error.is_retryable(),
                        permanent_device_error = error.is_permanent_device_error(),
                        error = %error,
                        "Failed to send FCM push to device"
                    );
                }
            }
        }

        tracing::info!(
            user_id = %user_id,
            sent,
            transient_failed,
            permanent_failed,
            high_priority,
            "Push notification job completed"
        );

        if sent == 0 && transient_failed > 0 {
            return Ok(JobResult::Retry(
                "All push sends failed due to transient Firebase errors".to_string(),
            ));
        }

        Ok(JobResult::Success)
    }

    async fn handle_update_user_metrics(&self, user_id: Uuid) -> Result<JobResult> {
        tracing::debug!(user_id = %user_id, "User metrics update skipped (streaming disabled)");
        Ok(JobResult::Success)
    }

    async fn handle_sync_follower_counts(&self) -> Result<JobResult> {
        tracing::info!("Starting follower count synchronization for all users");

        match self.context.user_queries.sync_all_follower_counts().await {
            Ok(updated_count) => {
                tracing::info!(
                    updated_count = updated_count,
                    "Successfully synchronized follower counts"
                );
                Ok(JobResult::Success)
            }
            Err(e) => {
                tracing::error!(
                    error = %e,
                    "Failed to synchronize follower counts"
                );
                Ok(JobResult::Failure(format!(
                    "Failed to sync follower counts: {e}"
                )))
            }
        }
    }

    async fn handle_cleanup_inactive_sessions(&self) -> Result<JobResult> {
        // This would clean up expired session data from cache
        // Implementation depends on your session management
        tracing::info!("Cleaned up inactive sessions");
        Ok(JobResult::Success)
    }

    async fn handle_refresh_cached_data(
        &self,
        cache_key: &str,
        data_type: &str,
    ) -> Result<JobResult> {
        tracing::info!(
            cache_key = cache_key,
            data_type = data_type,
            "Refreshed cached data"
        );
        Ok(JobResult::Success)
    }

    async fn handle_invalidate_cache(&self, pattern: &str) -> Result<JobResult> {
        tracing::info!(pattern = pattern, "Invalidated cache pattern");
        Ok(JobResult::Success)
    }
    async fn handle_database_maintenance(&self, operation: &str) -> Result<JobResult> {
        tracing::info!(operation = operation, "Performed database maintenance");
        Ok(JobResult::Success)
    }

    async fn handle_log_rotation(&self) -> Result<JobResult> {
        tracing::info!("Performed log rotation");
        Ok(JobResult::Success)
    }

    async fn handle_metrics_collection(
        &self,
        metric_type: &str,
        timestamp: chrono::DateTime<Utc>,
    ) -> Result<JobResult> {
        tracing::info!(metric_type = metric_type, timestamp = %timestamp, "Collected metrics");
        Ok(JobResult::Success)
    }

    async fn handle_compute_user_portfolio_ohlc(&self) -> Result<JobResult> {
        // If ClickHouse is disabled/misconfigured, just skip.
        let Some(clickhouse_client) = crate::services::clickhouse::ClickHouseClient::from_env()
        else {
            tracing::info!("ClickHouse disabled; skipping user portfolio OHLC job");
            return Ok(JobResult::Success);
        };

        if let Err(e) = clickhouse_client.ensure_schema().await {
            tracing::warn!(
                error = %e,
                "Failed to ensure ClickHouse schema for user portfolio OHLC job"
            );
            return Ok(JobResult::Retry(format!(
                "ClickHouse schema init failed: {e}"
            )));
        }

        let cache_client = self.context.cache_service.create_cache_client();

        let as_of_bucket_ts =
            crate::services::user_portfolio_ohlc::compute_as_of_bucket_ts_from_now();

        let max_users_per_job = std::env::var("USER_PORTFOLIO_MAX_USERS_PER_JOB")
            .ok()
            .and_then(|raw| raw.parse::<i64>().ok())
            .unwrap_or(1000);

        let active_hours = std::env::var("USER_PORTFOLIO_ACTIVE_WINDOW_HOURS")
            .ok()
            .and_then(|raw| raw.parse::<i64>().ok())
            .unwrap_or(720); // 30 days

        match crate::services::user_portfolio_ohlc::run_user_portfolio_ohlc_job(
            &self.context.db_manager,
            Some(&cache_client),
            &clickhouse_client,
            &self.context.token_indexing_queries,
            &self.context.trade_indexing_queries,
            as_of_bucket_ts,
            max_users_per_job,
            active_hours,
        )
        .await
        {
            Ok((users_processed, snapshots_inserted)) => {
                tracing::info!(
                    users_processed = users_processed,
                    snapshots_inserted = snapshots_inserted,
                    as_of_bucket_ts = as_of_bucket_ts,
                    "User portfolio OHLC job completed"
                );
                Ok(JobResult::Success)
            }
            Err(e) => {
                let msg = e.to_string();
                match e {
                    AppError::ServiceUnavailable(_) | AppError::ServiceTimeout => {
                        tracing::warn!(
                            error = %msg,
                            "User portfolio OHLC job will retry (external dependency failure)"
                        );
                        Ok(JobResult::Retry(msg))
                    }
                    _ => {
                        tracing::error!(error = %msg, "User portfolio OHLC job failed");
                        Ok(JobResult::Failure(msg))
                    }
                }
            }
        }
    }

    /// Refresh SOL/USD price from Pyth Core Hermes with Hyperliquid fallback and cache it.
    async fn handle_refresh_sol_price(&self) -> Result<JobResult> {
        tracing::info!("Starting SOL/USD price refresh from Pyth Core Hermes");

        match super::price_fetcher::fetch_sol_price_with_fallback().await {
            Ok((price, source)) => {
                // Create CacheClient via helper (circuit breaker enabled)
                let cache_client = self.context.cache_service.create_cache_client();

                // Cache the price with 2-minute TTL (2x refresh interval for safety)
                if let Err(e) = cache_client
                    .set("solana:price", &price, std::time::Duration::from_secs(120))
                    .await
                {
                    tracing::error!(error = %e, "Failed to cache SOL price");
                    return Ok(JobResult::Retry(format!("Cache write failed: {e}")));
                }

                tracing::info!(
                    source = source.as_str(),
                    price = price,
                    "SOL/USD price refreshed and cached successfully"
                );
                Ok(JobResult::Success)
            }
            Err(e) => {
                tracing::error!(
                    error = %e,
                    "Failed to fetch SOL price from Pyth Core Hermes and Hyperliquid fallback"
                );
                Ok(JobResult::Retry(format!("SOL/USD source error: {e}")))
            }
        }
    }

    /// Refresh 24h reference prices for active tokens
    async fn handle_refresh_token_price_references(&self) -> Result<JobResult> {
        // Distributed lock using SET NX EX pattern
        let lock_key = "lock:refresh_token_price_refs";
        let cache_client = self.context.cache_service.create_cache_client();

        // Try to acquire lock with 55s TTL (job runs every 60s)
        let lock_acquired = match cache_client
            .set_nx(lock_key, "1", std::time::Duration::from_secs(55))
            .await
        {
            Ok(acquired) => acquired,
            Err(e) => {
                if Self::is_redis_maxmemory_oom(&e) {
                    tracing::warn!(
                        error = %e,
                        lock_key = lock_key,
                        "Redis maxmemory reached while acquiring price-reference lock; skipping this run"
                    );
                    return Ok(JobResult::Success);
                }
                tracing::error!(error = %e, "Failed to acquire distributed lock");
                return Ok(JobResult::Retry(format!("Lock acquisition failed: {e}")));
            }
        };

        if !lock_acquired {
            tracing::debug!("Another instance is running token price reference refresh");
            return Ok(JobResult::Success); // Not an error, just skip
        }

        tracing::info!("Starting 24h token price reference refresh");

        // Get active tokens from ZSET (tokens traded in last hour)
        let token_details_cache = cache::modules::TokenDetailsCache::new(
            self.context
                .cache_service
                .trading_cache()
                .redis_handle()
                .clone(),
        );
        let one_hour_ms: i64 = 3600 * 1000;
        let active_tokens = match token_details_cache.get_active_tokens(one_hour_ms).await {
            Ok(tokens) => tokens,
            Err(e) => {
                if Self::is_redis_maxmemory_oom(&e) {
                    tracing::warn!(
                        error = %e,
                        "Redis maxmemory reached while loading active tokens; skipping this run"
                    );
                    return Ok(JobResult::Success);
                }
                tracing::error!(error = %e, "Failed to get active tokens");
                return Ok(JobResult::Retry(format!("Redis error: {e}")));
            }
        };

        if active_tokens.is_empty() {
            tracing::debug!("No active tokens to refresh");
            return Ok(JobResult::Success);
        }

        let mut updated = 0;
        let mut errors = 0;

        for token_mint in &active_tokens {
            // Query 24h-ago price from DB
            let price_result = sqlx::query_scalar::<_, rust_decimal::Decimal>(
                r#"
                SELECT current_price_in_sol
                FROM indexed_trades
                WHERE token_mint = $1
                  AND created_at <= NOW() - INTERVAL '24 hours'
                ORDER BY created_at DESC
                LIMIT 1
                "#,
            )
            .bind(token_mint)
            .fetch_optional(self.context.db_manager.read_pool())
            .await;

            match price_result {
                Ok(Some(price_sol)) => {
                    if let Err(e) = token_details_cache
                        .set_price_reference(token_mint, &price_sol.to_string())
                        .await
                    {
                        if Self::is_redis_maxmemory_oom(&e) {
                            tracing::warn!(
                                error = %e,
                                token_mint = %token_mint,
                                "Redis maxmemory reached while writing token price reference; ending refresh early"
                            );
                            return Ok(JobResult::Success);
                        }
                        tracing::warn!(error = %e, token_mint = %token_mint, "Failed to set price reference");
                        errors += 1;
                    } else {
                        updated += 1;
                    }
                }
                Ok(None) => {
                    // No 24h-ago price - token is new
                    tracing::debug!(token_mint = %token_mint, "No 24h-ago price found");
                }
                Err(e) => {
                    tracing::warn!(error = %e, token_mint = %token_mint, "DB query failed");
                    errors += 1;
                }
            }
        }

        tracing::info!(
            active_tokens = active_tokens.len(),
            updated = updated,
            errors = errors,
            "Token price reference refresh completed"
        );

        if errors > active_tokens.len() / 2 {
            Ok(JobResult::Retry(format!(
                "Too many errors: {}/{}",
                errors,
                active_tokens.len()
            )))
        } else {
            Ok(JobResult::Success)
        }
    }

    // Phase 4: Metrics Sync Handler
    /// Sync live viewer counts from AWS IVS (Phase 3)
    async fn handle_refill_vanity_keypair_pool(&self, target_count: usize) -> Result<JobResult> {
        tracing::info!(
            target_count = target_count,
            "Starting vanity keypair pool refill"
        );

        // Get current available count
        let available_count = self
            .context
            .vanity_keypair_queries
            .count_available()
            .await?;

        tracing::info!(
            available_count = available_count,
            target_count = target_count,
            "Current vanity keypair pool status"
        );

        // Check if pool manager is available
        let pool_manager = match &self.context.vanity_keypair_pool {
            Some(manager) => manager,
            None => {
                tracing::warn!("Vanity keypair pool manager not available");
                return Ok(JobResult::Failure(
                    "Pool manager not initialized".to_string(),
                ));
            }
        };

        // Check if refill is needed
        if !pool_manager.needs_refill(available_count).await {
            tracing::debug!(
                available_count = available_count,
                threshold = pool_manager.get_config().refill_threshold,
                "Pool refill not needed yet"
            );
            return Ok(JobResult::Success);
        }

        // Check if already generating
        if pool_manager.is_generating().await {
            tracing::info!("Vanity keypair generation already in progress");
            return Ok(JobResult::Success);
        }

        // Calculate how many to generate
        let refill_amount = pool_manager.calculate_refill_amount(available_count).await;

        if refill_amount == 0 {
            tracing::debug!("No keypairs needed for refill");
            return Ok(JobResult::Success);
        }

        tracing::info!(
            refill_amount = refill_amount,
            available_count = available_count,
            target_count = target_count,
            "Generating vanity keypairs batch"
        );

        let inserted_counter = Arc::new(AtomicUsize::new(0));
        let duplicate_counter = Arc::new(AtomicUsize::new(0));
        let queries = self.context.vanity_keypair_queries.clone();

        // Generate keypairs in the background, inserting each chunk immediately
        let start_time = std::time::Instant::now();
        match pool_manager
            .generate_with_consumer(refill_amount, {
                let inserted_counter = Arc::clone(&inserted_counter);
                let duplicate_counter = Arc::clone(&duplicate_counter);
                move |chunk| {
                    let queries = queries.clone();
                    let inserted_counter = Arc::clone(&inserted_counter);
                    let duplicate_counter = Arc::clone(&duplicate_counter);
                    async move {
                        if chunk.is_empty() {
                            return Ok(());
                        }

                        let chunk_len = chunk.len();
                        let inserted = queries.insert_batch(chunk).await?;
                        inserted_counter.fetch_add(inserted, Ordering::Relaxed);
                        duplicate_counter.fetch_add(chunk_len - inserted, Ordering::Relaxed);

                        Ok(())
                    }
                }
            })
            .await
        {
            Ok(total_generated) => {
                let generation_time = start_time.elapsed();
                let inserted = inserted_counter.load(Ordering::Relaxed);
                let duplicates = duplicate_counter.load(Ordering::Relaxed);

                if total_generated == 0 {
                    tracing::warn!("No keypairs generated (generation may have been skipped)");
                    return Ok(JobResult::Success);
                }

                tracing::info!(
                    generated_count = total_generated,
                    inserted_count = inserted,
                    duplicates = duplicates,
                    generation_time_secs = generation_time.as_secs(),
                    "Successfully generated vanity keypairs"
                );

                // Update pool statistics
                let new_available = self
                    .context
                    .vanity_keypair_queries
                    .count_available()
                    .await?;

                let stats = self.context.vanity_keypair_queries.get_stats().await?;

                pool_manager
                    .update_stats(
                        new_available,
                        stats.consumed_count as u64,
                        Some(generation_time.as_secs_f64()),
                    )
                    .await;

                tracing::info!(
                    new_available = new_available,
                    total_consumed = stats.consumed_count,
                    "Vanity keypair pool refill completed successfully"
                );

                Ok(JobResult::Success)
            }
            Err(e) => {
                tracing::error!(
                    error = %e,
                    refill_amount = refill_amount,
                    "Failed to generate vanity keypairs"
                );
                Ok(JobResult::Retry(format!(
                    "Failed to generate keypairs: {e}"
                )))
            }
        }
    }

    async fn handle_cleanup_consumed_vanity_keypairs(
        &self,
        older_than_days: i64,
    ) -> Result<JobResult> {
        tracing::info!(
            older_than_days = older_than_days,
            "Starting cleanup of consumed vanity keypairs"
        );

        // Convert days to hours for the existing delete_old_consumed function
        let older_than_hours = older_than_days * 24;

        match self
            .context
            .vanity_keypair_queries
            .delete_old_consumed(older_than_hours)
            .await
        {
            Ok(deleted_count) => {
                tracing::info!(
                    deleted_count = deleted_count,
                    older_than_days = older_than_days,
                    "Successfully cleaned up old consumed vanity keypairs"
                );
                Ok(JobResult::Success)
            }
            Err(e) => {
                tracing::error!(
                    error = %e,
                    "Failed to cleanup consumed vanity keypairs"
                );
                Ok(JobResult::Retry(format!(
                    "Failed to cleanup vanity keypairs: {e}"
                )))
            }
        }
    }

    async fn handle_cleanup_expired_challenges(&self) -> Result<JobResult> {
        tracing::debug!("Cleanup expired challenges job is deprecated (Privy auth in use)");
        Ok(JobResult::Success)
    }

    async fn log_job_metrics(
        &self,
        job: &JobDefinition,
        result: &Result<JobResult>,
        execution_time_ms: u64,
    ) {
        let success = matches!(result, Ok(JobResult::Success));
        let error_message = match result {
            Ok(JobResult::Failure(err)) | Ok(JobResult::Retry(err)) => Some(err.clone()),
            Err(err) => Some(err.to_string()),
            _ => None,
        };

        let metrics = JobMetrics {
            job_id: job.id,
            job_type: format!("{:?}", job.job_type),
            queue_name: job.queue_name().to_string(),
            execution_time_ms,
            success,
            error_message,
            retry_count: job.retry_count,
            worker_instance: self.context.instance_id.clone(),
            timestamp: Utc::now(),
        };

        // Log metrics to cache for monitoring
        if let Ok(metrics_json) = serde_json::to_string(&metrics) {
            let _metrics_key = format!("job_metrics:{}:{}", Utc::now().format("%Y%m%d"), job.id);
            let _ = self
                .context
                .cache_service
                .job_queue
                .enqueue("metrics", &metrics_json)
                .await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        apply_confirmed_terminal_payload, confirmed_trade_price_sol,
        create_order_params_from_pending_payload, raw_amount_to_ui_decimal,
        resolve_pending_trade_payload_for_terminal, resolved_confirmed_amount_out,
        should_defer_terminal_lifecycle,
    };
    use crate::services::trade_lifecycle::PendingTradePayload;
    use indexer::utils::math::calculate_full_supply_market_cap;
    use rust_decimal::Decimal;
    use std::str::FromStr;
    use uuid::Uuid;

    #[test]
    fn raw_amount_to_ui_decimal_converts_base_units() {
        assert_eq!(
            raw_amount_to_ui_decimal("1000000", 9),
            Decimal::from_str("0.001").unwrap()
        );
        assert_eq!(
            raw_amount_to_ui_decimal("44151185", 6),
            Decimal::from_str("44.151185").unwrap()
        );
    }

    #[test]
    fn create_order_params_from_pending_payload_rebuilds_pending_projection_shape() {
        let order_id = Uuid::new_v4();
        let user_id = Uuid::new_v4();
        let payload = PendingTradePayload {
            order_id: order_id.to_string(),
            user_id,
            wallet_address: "wallet-1".to_string(),
            token_mint: "mint-1".to_string(),
            pool_address: String::new(),
            trade_type: "buy".to_string(),
            amount_in: "1000".to_string(),
            amount_out: "250".to_string(),
            minimum_out: "200".to_string(),
            expected_out: "250".to_string(),
            actual_out: None,
            token_decimals: 6,
            quote_asset_decimals: 9,
            price: "0".to_string(),
            price_impact_bps: 0,
            priority_fee: None,
            recipient_address: None,
            created_at_ms: 1_700_000_000_000,
            status: "confirmed".to_string(),
            signature: Some("sig-1".to_string()),
            error_message: None,
            adapter: Some("pump_stm".to_string()),
            provider: Some("streamfun".to_string()),
            quote_id: Some("quote-1".to_string()),
            route_fingerprint: Some("route-1".to_string()),
            error_class: None,
            retryable: None,
            unsupported_reason: None,
            effective_signer_mode: None,
            fallback_to_privy: None,
            fallback_reason: None,
            confirmation_registered_at_ms: Some(1_700_000_000_050),
            pending_published_at_ms: Some(1_700_000_000_100),
            requested_rail: None,
            accepted_rail: None,
            fee_policy_label: None,
            compute_priority_fee_micro_lamports: None,
            jito_tip_lamports: None,
            optimistic_state: None,
            jito_bundle_id: None,
            jito_accepted_at_ms: None,
            jito_retry_count: None,
            jito_retry_reasons: None,
            optimistic_applied_at_ms: None,
            optimistic_reverted_at_ms: None,
            final_truth_source: None,
            final_truth_at_ms: None,
            execution_constraints: None,
        };

        let params = create_order_params_from_pending_payload(&payload, order_id)
            .expect("pending payload should rebuild projected order params");

        assert_eq!(params.order_id, order_id);
        assert_eq!(params.user_id, user_id);
        assert_eq!(params.status, "pending");
        assert_eq!(params.adapter, "pump_stm");
        assert_eq!(params.provider, "streamfun");
        assert_eq!(params.amount_in, Decimal::from_str("1000").unwrap());
        assert_eq!(params.minimum_out, Decimal::from_str("200").unwrap());
        assert_eq!(params.expected_out, Some(Decimal::from_str("250").unwrap()));
        assert_eq!(
            params.execution_constraints["server_wallet_address"],
            serde_json::Value::String("wallet-1".to_string())
        );
    }

    #[test]
    fn pre_registered_payload_defers_terminal_lifecycle_until_pending_publish() {
        let payload = PendingTradePayload {
            order_id: "order-1".to_string(),
            user_id: Uuid::new_v4(),
            wallet_address: "wallet-1".to_string(),
            token_mint: "mint-1".to_string(),
            pool_address: String::new(),
            trade_type: "buy".to_string(),
            amount_in: "100".to_string(),
            amount_out: "250".to_string(),
            minimum_out: "250".to_string(),
            expected_out: "250".to_string(),
            actual_out: None,
            token_decimals: 6,
            quote_asset_decimals: 9,
            price: "0".to_string(),
            price_impact_bps: 0,
            priority_fee: None,
            recipient_address: None,
            created_at_ms: 1_700_000_000_000,
            status: "pending".to_string(),
            signature: Some("sig-1".to_string()),
            error_message: None,
            adapter: Some("pump_stm".to_string()),
            provider: Some("streamfun".to_string()),
            quote_id: None,
            route_fingerprint: None,
            error_class: None,
            retryable: None,
            unsupported_reason: None,
            effective_signer_mode: None,
            fallback_to_privy: None,
            fallback_reason: None,
            confirmation_registered_at_ms: Some(1_700_000_000_100),
            pending_published_at_ms: None,
            requested_rail: None,
            accepted_rail: None,
            fee_policy_label: None,
            compute_priority_fee_micro_lamports: None,
            jito_tip_lamports: None,
            optimistic_state: None,
            jito_bundle_id: None,
            jito_accepted_at_ms: None,
            jito_retry_count: None,
            jito_retry_reasons: None,
            optimistic_applied_at_ms: None,
            optimistic_reverted_at_ms: None,
            final_truth_source: None,
            final_truth_at_ms: None,
            execution_constraints: None,
        };

        assert!(should_defer_terminal_lifecycle(&payload));
        assert!(should_defer_terminal_lifecycle(&PendingTradePayload {
            pending_published_at_ms: None,
            ..payload.clone()
        }));
        assert!(!should_defer_terminal_lifecycle(&PendingTradePayload {
            pending_published_at_ms: Some(1_700_000_000_200),
            ..payload
        }));
    }

    #[test]
    fn terminal_resolution_prefers_order_payload_when_signature_copy_is_stale() {
        let base_payload = PendingTradePayload {
            order_id: "order-1".to_string(),
            user_id: Uuid::new_v4(),
            wallet_address: "wallet-1".to_string(),
            token_mint: "mint-1".to_string(),
            pool_address: String::new(),
            trade_type: "buy".to_string(),
            amount_in: "100".to_string(),
            amount_out: "250".to_string(),
            minimum_out: "250".to_string(),
            expected_out: "250".to_string(),
            actual_out: None,
            token_decimals: 6,
            quote_asset_decimals: 9,
            price: "0".to_string(),
            price_impact_bps: 0,
            priority_fee: None,
            recipient_address: None,
            created_at_ms: 1_700_000_000_000,
            status: "pending".to_string(),
            signature: Some("sig-1".to_string()),
            error_message: None,
            adapter: Some("pump_stm".to_string()),
            provider: Some("streamfun".to_string()),
            quote_id: None,
            route_fingerprint: None,
            error_class: None,
            retryable: None,
            unsupported_reason: None,
            effective_signer_mode: None,
            fallback_to_privy: None,
            fallback_reason: None,
            confirmation_registered_at_ms: Some(1_700_000_000_050),
            pending_published_at_ms: None,
            requested_rail: None,
            accepted_rail: None,
            fee_policy_label: None,
            compute_priority_fee_micro_lamports: None,
            jito_tip_lamports: None,
            optimistic_state: None,
            jito_bundle_id: None,
            jito_accepted_at_ms: None,
            jito_retry_count: None,
            jito_retry_reasons: None,
            optimistic_applied_at_ms: None,
            optimistic_reverted_at_ms: None,
            final_truth_source: None,
            final_truth_at_ms: None,
            execution_constraints: None,
        };
        let fresher_order_payload = PendingTradePayload {
            pending_published_at_ms: Some(1_700_000_000_120),
            ..base_payload.clone()
        };

        let resolved = resolve_pending_trade_payload_for_terminal(
            base_payload,
            Some(fresher_order_payload.clone()),
        );

        assert!(resolved.signature_payload_stale_while_order_pending_visible);
        assert_eq!(
            resolved.payload.pending_published_at_ms,
            fresher_order_payload.pending_published_at_ms
        );
    }

    #[test]
    fn resolved_confirmed_amount_out_prefers_fetched_actual_out() {
        let payload = PendingTradePayload {
            order_id: "order-1".to_string(),
            user_id: Uuid::new_v4(),
            wallet_address: "wallet-1".to_string(),
            token_mint: "mint-1".to_string(),
            pool_address: String::new(),
            trade_type: "sell".to_string(),
            amount_in: "100".to_string(),
            amount_out: "250".to_string(),
            minimum_out: "250".to_string(),
            expected_out: "250".to_string(),
            actual_out: None,
            token_decimals: 6,
            quote_asset_decimals: 9,
            price: "0".to_string(),
            price_impact_bps: 0,
            priority_fee: None,
            recipient_address: None,
            created_at_ms: 1_700_000_000_000,
            status: "pending".to_string(),
            signature: Some("sig-1".to_string()),
            error_message: None,
            adapter: Some("pump_stm".to_string()),
            provider: Some("streamfun".to_string()),
            quote_id: None,
            route_fingerprint: None,
            error_class: None,
            retryable: None,
            unsupported_reason: None,
            effective_signer_mode: None,
            fallback_to_privy: None,
            fallback_reason: None,
            confirmation_registered_at_ms: Some(1_700_000_000_050),
            pending_published_at_ms: Some(1_700_000_000_120),
            requested_rail: None,
            accepted_rail: None,
            fee_policy_label: None,
            compute_priority_fee_micro_lamports: None,
            jito_tip_lamports: None,
            optimistic_state: None,
            jito_bundle_id: None,
            jito_accepted_at_ms: None,
            jito_retry_count: None,
            jito_retry_reasons: None,
            optimistic_applied_at_ms: None,
            optimistic_reverted_at_ms: None,
            final_truth_source: None,
            final_truth_at_ms: None,
            execution_constraints: None,
        };

        assert_eq!(resolved_confirmed_amount_out(&payload, Some(375)), 375);
        assert_eq!(resolved_confirmed_amount_out(&payload, None), 250);
    }

    #[test]
    fn apply_confirmed_terminal_payload_sets_actual_out_before_publish() {
        let mut payload = PendingTradePayload {
            order_id: "order-1".to_string(),
            user_id: Uuid::new_v4(),
            wallet_address: "wallet-1".to_string(),
            token_mint: "mint-1".to_string(),
            pool_address: String::new(),
            trade_type: "sell".to_string(),
            amount_in: "100".to_string(),
            amount_out: "250".to_string(),
            minimum_out: "250".to_string(),
            expected_out: "250".to_string(),
            actual_out: None,
            token_decimals: 6,
            quote_asset_decimals: 9,
            price: "0".to_string(),
            price_impact_bps: 0,
            priority_fee: None,
            recipient_address: None,
            created_at_ms: 1_700_000_000_000,
            status: "pending".to_string(),
            signature: Some("sig-1".to_string()),
            error_message: Some("old error".to_string()),
            adapter: Some("pump_stm".to_string()),
            provider: Some("streamfun".to_string()),
            quote_id: None,
            route_fingerprint: None,
            error_class: None,
            retryable: None,
            unsupported_reason: None,
            effective_signer_mode: None,
            fallback_to_privy: None,
            fallback_reason: None,
            confirmation_registered_at_ms: Some(1_700_000_000_050),
            pending_published_at_ms: Some(1_700_000_000_120),
            requested_rail: None,
            accepted_rail: None,
            fee_policy_label: None,
            compute_priority_fee_micro_lamports: None,
            jito_tip_lamports: None,
            optimistic_state: None,
            jito_bundle_id: None,
            jito_accepted_at_ms: None,
            jito_retry_count: None,
            jito_retry_reasons: None,
            optimistic_applied_at_ms: None,
            optimistic_reverted_at_ms: None,
            final_truth_source: None,
            final_truth_at_ms: None,
            execution_constraints: None,
        };

        apply_confirmed_terminal_payload(&mut payload, 375);

        assert_eq!(payload.status, "confirmed");
        assert_eq!(payload.amount_out, "375");
        assert_eq!(payload.actual_out.as_deref(), Some("375"));
        assert_eq!(payload.error_message, None);
    }

    #[test]
    fn confirmed_trade_price_sol_uses_authoritative_spot_for_pump_stm() {
        let authoritative_price = Decimal::from_str("0.00000305").unwrap();
        let fill_ratio_price = Decimal::from_str("0.00000425").unwrap();
        let amount_token = Decimal::ONE;
        let amount_sol = fill_ratio_price * amount_token;

        let price =
            confirmed_trade_price_sol("pump_stm", authoritative_price, amount_sol, amount_token);

        assert_eq!(price, authoritative_price);
    }

    #[test]
    fn confirmed_trade_price_sol_keeps_fill_ratio_for_non_stm() {
        let authoritative_price = Decimal::from_str("0.00000305").unwrap();
        let amount_token = Decimal::from_str("2").unwrap();
        let amount_sol = Decimal::from_str("0.00000850").unwrap();

        let price =
            confirmed_trade_price_sol("jupiter", authoritative_price, amount_sol, amount_token);

        assert_eq!(price, Decimal::from_str("0.00000425").unwrap());
    }

    #[test]
    fn pump_stm_market_cap_uses_full_supply() {
        let total_supply_raw = 1_000_000_000_000_000u64;
        let market_cap = calculate_full_supply_market_cap(total_supply_raw, 6, 0.00000318);

        assert!((market_cap - 3180.0).abs() < f64::EPSILON);
    }
}
