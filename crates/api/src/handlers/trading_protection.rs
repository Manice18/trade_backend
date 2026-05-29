use crate::jobs::types::{JobDefinition, JobType};
use crate::metrics::trading_protection_metrics;
use crate::runtime_config::runtime_config;
use crate::state::AppState;
use db::TradeV2Queries;
use shared::AppError;
use trading_stream::TradeFlowFamily;
use uuid::Uuid;

pub fn trading_queue_reject_depth() -> i64 {
    runtime_config().trading_queue.queue_reject_depth
}

pub fn trading_hot_queue_reject_age_ms() -> u64 {
    runtime_config().trading_queue.hot_queue_reject_age_ms
}

pub fn trading_cold_queue_reject_age_ms() -> u64 {
    runtime_config().trading_queue.cold_queue_reject_age_ms
}

pub fn trading_queue_reject_age_ms_for_family(flow_family: TradeFlowFamily) -> u64 {
    match flow_family {
        TradeFlowFamily::StmHot => trading_hot_queue_reject_age_ms(),
        TradeFlowFamily::StmCold => trading_cold_queue_reject_age_ms(),
        TradeFlowFamily::JupiterManaged => std::env::var("TRADING_JUPITER_QUEUE_REJECT_AGE_MS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or_else(trading_cold_queue_reject_age_ms),
    }
}

pub fn trading_user_max_inflight() -> u64 {
    runtime_config().trading_queue.user_max_inflight
}

pub fn trading_user_max_inflight_for_family(flow_family: TradeFlowFamily) -> u64 {
    let env_name = match flow_family {
        TradeFlowFamily::StmHot | TradeFlowFamily::StmCold => "TRADING_STM_USER_MAX_INFLIGHT",
        TradeFlowFamily::JupiterManaged => "TRADING_JUPITER_USER_MAX_INFLIGHT",
    };

    std::env::var(env_name)
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .unwrap_or_else(|| flow_family.per_user_inflight_limit())
        .max(1)
}

pub fn trade_queued_timeout_secs() -> u64 {
    runtime_config().trading_queue.queued_timeout_secs
}

pub fn trade_overload_retry_after_secs() -> u64 {
    runtime_config().trading_queue.overload_retry_after_secs
}

pub fn trade_pending_timeout_secs() -> u64 {
    runtime_config().trading_queue.pending_timeout_secs
}

pub fn trade_confirm_poll_interval_ms() -> u64 {
    runtime_config().trading_queue.confirm_poll_interval_ms
}

pub fn trade_confirm_batch_size() -> usize {
    runtime_config().trading_queue.confirm_batch_size
}

pub fn trade_confirm_lock_ttl_secs() -> u64 {
    runtime_config().trading_queue.confirm_lock_ttl_secs
}

pub fn trading_user_inflight_ttl_secs() -> u64 {
    runtime_config().trading_queue.user_inflight_ttl_secs
}

pub async fn enforce_trade_admission(
    state: &AppState,
    user_id: Uuid,
    flow_family: TradeFlowFamily,
) -> Result<(), AppError> {
    let metrics = trading_protection_metrics();

    let (queue_depth, family_queue_oldest_age_ms) = if broker_first_backlog_protection_enabled() {
        let trade_v2_queries = TradeV2Queries::new(state.db_manager.read_pool().clone());
        let stats = trade_v2_queries
            .get_active_trade_backlog_stats()
            .await
            .map_err(|e| {
                tracing::error!(error = %e, "Failed to read active trade backlog");
                metrics.increment_write_fail_closed();
                AppError::TradingProtectionUnavailable(
                    "Trading backlog protection is unavailable".to_string(),
                )
            })?;
        let mut family_depth = 0_i64;
        let mut family_age = 0_u64;
        for row in stats {
            if row.flow_family == flow_family.as_str() {
                family_depth = row.active_count;
                family_age = row.oldest_age_ms.unwrap_or(0).max(0) as u64;
            }
        }
        (family_depth, family_age)
    } else if redpanda_submit_enabled() {
        let trade_v2_queries = TradeV2Queries::new(state.db_manager.read_pool().clone());
        let stats = trade_v2_queries
            .get_submit_outbox_backlog_stats()
            .await
            .map_err(|e| {
                tracing::error!(error = %e, "Failed to read trade submit outbox backlog");
                metrics.increment_write_fail_closed();
                AppError::TradingProtectionUnavailable(
                    "Trading submit backlog protection is unavailable".to_string(),
                )
            })?;
        let mut family_depth = 0_i64;
        let mut family_age = 0_u64;
        for row in stats {
            if row.flow_family == flow_family.as_str() {
                family_depth = row.pending_count;
                family_age = row.oldest_age_ms.unwrap_or(0).max(0) as u64;
            }
        }
        (family_depth, family_age)
    } else {
        let cache_service = state.cache_service.as_ref().ok_or_else(|| {
            metrics.increment_write_fail_closed();
            AppError::TradingProtectionUnavailable(
                "Trading queue protection is unavailable".to_string(),
            )
        })?;

        let queue_name = match flow_family {
            TradeFlowFamily::StmHot => "jobs:trading_submit_hot",
            TradeFlowFamily::StmCold => "jobs:trading_submit_cold",
            TradeFlowFamily::JupiterManaged => "jobs:trading_submit_jupiter",
        };
        let queue_depth = cache_service
                .job_queue
                .get_queue_depth(queue_name)
                .await
                .map_err(|e| {
                    tracing::error!(error = %e, queue = queue_name, "Failed to read trading queue depth");
                    metrics.increment_write_fail_closed();
                    AppError::TradingProtectionUnavailable(
                        "Trading queue protection is unavailable".to_string(),
                    )
                })?;
        let queue_oldest_age_ms = get_submit_queue_oldest_age_ms(cache_service, queue_name).await;
        (queue_depth, queue_oldest_age_ms)
    };
    metrics.set_family_submit_queue_oldest_age_ms(flow_family.as_str(), family_queue_oldest_age_ms);

    let trading_cache = state.trading_cache.as_ref().ok_or_else(|| {
        metrics.increment_write_fail_closed();
        AppError::TradingProtectionUnavailable(
            "Trading inflight protection is unavailable".to_string(),
        )
    })?;

    let oldest_age = trading_cache
        .get_oldest_pending_signature_age_seconds()
        .await
        .ok()
        .flatten()
        .unwrap_or(0);
    metrics.set_queue_oldest_age_seconds(oldest_age);

    let queue_threshold = trading_queue_reject_depth();
    if queue_depth >= queue_threshold {
        metrics.increment_queue_rejections();
        return Err(AppError::TradeQueueOverloaded {
            message: format!(
                "Trading queue overloaded (depth: {queue_depth}, threshold: {queue_threshold})"
            ),
            retry_after_secs: trade_overload_retry_after_secs(),
        });
    }

    let family_age_threshold = trading_queue_reject_age_ms_for_family(flow_family);
    if family_queue_oldest_age_ms >= family_age_threshold && family_queue_oldest_age_ms > 0 {
        metrics.increment_queue_rejections();
        return Err(AppError::TradeQueueOverloaded {
            message: format!(
                "Trading queue overloaded by age for family {} (oldest: {}ms, threshold: {}ms)",
                flow_family.as_str(),
                family_queue_oldest_age_ms,
                family_age_threshold
            ),
            retry_after_secs: trade_overload_retry_after_secs(),
        });
    }

    let inflight_ttl = trading_user_inflight_ttl_secs();
    let user_inflight = trading_cache
        .get_user_inflight_count_for_family(user_id, inflight_ttl, Some(flow_family.as_str()))
        .await
        .map_err(|e| {
            tracing::error!(error = %e, user_id = %user_id, "Failed to read user inflight count");
            metrics.increment_write_fail_closed();
            AppError::TradingProtectionUnavailable(
                "Trading inflight protection is unavailable".to_string(),
            )
        })?;

    let user_limit = trading_user_max_inflight_for_family(flow_family);
    if user_inflight >= user_limit {
        metrics.increment_queue_rejections();
        return Err(AppError::TradeQueueOverloaded {
            message: format!(
                "Too many in-flight trades for user and family (family: {}, inflight: {user_inflight}, limit: {user_limit})",
                flow_family.as_str()
            ),
            retry_after_secs: trade_overload_retry_after_secs(),
        });
    }

    let global_user_inflight = trading_cache
        .get_user_inflight_count(user_id, inflight_ttl)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, user_id = %user_id, "Failed to read global user inflight count");
            metrics.increment_write_fail_closed();
            AppError::TradingProtectionUnavailable(
                "Trading inflight protection is unavailable".to_string(),
            )
        })?;
    let global_user_limit = trading_user_max_inflight();
    if global_user_inflight >= global_user_limit {
        metrics.increment_queue_rejections();
        return Err(AppError::TradeQueueOverloaded {
            message: format!(
                "Too many total in-flight trades for user (inflight: {global_user_inflight}, limit: {global_user_limit})"
            ),
            retry_after_secs: trade_overload_retry_after_secs(),
        });
    }

    Ok(())
}

fn redpanda_submit_enabled() -> bool {
    std::env::var("TRADING_REDPANDA_ENABLED")
        .map(|value| value.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

fn broker_first_backlog_protection_enabled() -> bool {
    redpanda_submit_enabled() && runtime_config().trading_queue.async_submit_enabled
}

async fn get_submit_queue_oldest_age_ms(
    cache_service: &cache::DistributedCacheService,
    queue_name: &str,
) -> u64 {
    let Ok(Some(job_json)) = cache_service.job_queue.peek::<String>(queue_name).await else {
        return 0;
    };

    let Ok(job) = serde_json::from_str::<JobDefinition>(&job_json) else {
        return 0;
    };

    let oldest_at_ms = match job.job_type {
        JobType::SubmitTradeV2 { enqueued_at, .. } => enqueued_at.timestamp_millis(),
        _ => job.scheduled_at.timestamp_millis(),
    };

    chrono::Utc::now()
        .timestamp_millis()
        .saturating_sub(oldest_at_ms)
        .max(0) as u64
}
