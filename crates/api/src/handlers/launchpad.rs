use axum::{
    extract::{Query, State},
    response::Json,
    Extension,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

use crate::state::AppState;
use launchpad_cron::{TRADE_STATS_CACHE_KEY_24H, TRADE_STATS_CACHE_KEY_ALL};
use shared::{AppError, CorrelationId, Result};

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct LaunchpadMetrics {
    pub total_volume_usd: f64,
    pub unique_traders: i64,
    pub total_launched_tokens: i64,
    pub updated_at: String,
}

#[derive(Debug, Deserialize, IntoParams)]
pub struct LaunchpadMetricsQuery {
    /// Timeframe for metrics: "24h" for last 24 hours, "all" for all-time (default: "24h")
    #[serde(default = "default_timeframe")]
    pub timeframe: String,
}

fn default_timeframe() -> String {
    "24h".to_string()
}

fn empty_launchpad_metrics() -> LaunchpadMetrics {
    LaunchpadMetrics {
        total_volume_usd: 0.0,
        unique_traders: 0,
        total_launched_tokens: 0,
        updated_at: Utc::now().to_rfc3339(),
    }
}

#[utoipa::path(
    get,
    path = "/api/v1/launchpad-metrics",
    params(
        ("timeframe" = String, Query, description = "Timeframe: '24h' for last 24 hours, 'all' for all-time (default: '24h')")
    ),
    responses(
        (status = 200, description = "Launchpad metrics", body = LaunchpadMetrics),
        (status = 400, description = "Invalid timeframe parameter"),
        (status = 503, description = "Cache unavailable"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Launchpad"
)]
pub async fn get_launchpad_metrics(
    State(state): State<AppState>,
    Extension(_correlation_id): Extension<CorrelationId>,
    Query(params): Query<LaunchpadMetricsQuery>,
) -> Result<Json<LaunchpadMetrics>> {
    // Validate timeframe parameter
    let timeframe = params.timeframe.to_lowercase();
    if timeframe != "24h" && timeframe != "all" {
        return Err(AppError::BadRequest(format!(
            "Invalid timeframe parameter: {}. Must be '24h' or 'all'",
            params.timeframe
        )));
    }

    // 0. Try Redis hot store first (TradingCache)
    if let Some(ref trading_cache) = state.trading_cache {
        if let Ok(Some(stats)) = trading_cache.get_trade_stats(&timeframe).await {
            tracing::debug!(timeframe = %timeframe, "Returning launchpad metrics from Redis hot store");
            return Ok(Json(LaunchpadMetrics {
                total_volume_usd: stats.total_volume_usd.parse().unwrap_or(0.0),
                unique_traders: stats.unique_traders,
                total_launched_tokens: stats.total_launched_tokens,
                updated_at: stats.updated_at,
            }));
        }
    }

    // 1. Fallback to existing launchpad cache
    let cache_client = state
        .cache_client
        .clone()
        .ok_or_else(|| AppError::ServiceUnavailable("Cache is unavailable".to_string()))?;

    // Select cache key based on timeframe
    let cache_key = if timeframe == "24h" {
        TRADE_STATS_CACHE_KEY_24H
    } else {
        TRADE_STATS_CACHE_KEY_ALL
    };

    let metrics: Option<LaunchpadMetrics> = cache_client
        .get(cache_key)
        .await
        .map_err(|e| AppError::Cache(format!("Failed to read launchpad metrics: {e}")))?;

    match metrics {
        Some(data) => Ok(Json(data)),
        None => {
            tracing::info!(
                timeframe = %timeframe,
                "Launchpad metrics cache cold, returning empty metrics payload"
            );
            Ok(Json(empty_launchpad_metrics()))
        }
    }
}
