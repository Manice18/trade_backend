//! Chart data handlers for TradingView-compatible OHLC data

use axum::{
    extract::{Query, State},
    response::Json,
    Extension,
};
use serde::{Deserialize, Serialize};
use shared::{AppError, CorrelationId, Result};
use utoipa::{IntoParams, ToSchema};

use crate::state::AppState;

const MAX_RETRIES: usize = 3;
const RETRY_DELAY_MS: u64 = 200;
const RECENT_TRADE_WINDOW_MS: i64 = 10_000;

/// Supported chart intervals
#[derive(Debug, Clone, Copy, Deserialize, ToSchema)]
pub enum ChartInterval {
    #[serde(rename = "1s")]
    OneSecond,
    #[serde(rename = "1m")]
    OneMinute,
    #[serde(rename = "5m")]
    FiveMinutes,
    #[serde(rename = "15m")]
    FifteenMinutes,
    #[serde(rename = "1h")]
    OneHour,
    #[serde(rename = "4h")]
    FourHours,
    #[serde(rename = "1d")]
    OneDay,
}

impl ChartInterval {
    /// Convert to milliseconds
    pub fn to_ms(self) -> i64 {
        match self {
            Self::OneSecond => 1_000,
            Self::OneMinute => 60_000,
            Self::FiveMinutes => 300_000,
            Self::FifteenMinutes => 900_000,
            Self::OneHour => 3_600_000,
            Self::FourHours => 14_400_000,
            Self::OneDay => 86_400_000,
        }
    }

    /// Convert to string representation
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::OneSecond => "1s",
            Self::OneMinute => "1m",
            Self::FiveMinutes => "5m",
            Self::FifteenMinutes => "15m",
            Self::OneHour => "1h",
            Self::FourHours => "4h",
            Self::OneDay => "1d",
        }
    }
}

/// Query parameters for chart history endpoint
#[derive(Debug, Deserialize, IntoParams)]
pub struct ChartHistoryQuery {
    /// Token mint address (required)
    pub token_mint: String,

    /// Candle interval (required): 1s, 1m, 5m, 15m, 1h, 4h, 1d
    pub interval: ChartInterval,

    /// Start timestamp in milliseconds (optional)
    pub from: Option<i64>,

    /// End timestamp in milliseconds (optional)
    pub to: Option<i64>,

    /// Number of candles to return (default: 300, max: 1000)
    #[serde(default = "default_limit")]
    pub limit: i64,
}

fn default_limit() -> i64 {
    300
}

fn current_bucket_ts(now_ms: i64, interval_ms: i64) -> i64 {
    (now_ms / interval_ms) * interval_ms
}

fn is_near_realtime_request(query_to: Option<i64>, now_ms: i64) -> bool {
    query_to
        .map(|to| to >= now_ms - RECENT_TRADE_WINDOW_MS)
        .unwrap_or(true)
}

fn should_retry_reason(
    candles: &[CandleResponse],
    interval_ms: i64,
    now_ms: i64,
    query_to: Option<i64>,
    latest_trade_ts: Option<i64>,
) -> Option<&'static str> {
    if !is_near_realtime_request(query_to, now_ms) {
        return None;
    }

    let latest_trade_ts = latest_trade_ts?;
    if now_ms.saturating_sub(latest_trade_ts) > RECENT_TRADE_WINDOW_MS {
        return None;
    }

    if candles.is_empty() {
        return Some("empty");
    }

    let latest_bucket = candles.iter().map(|c| c.time).max()?;
    let current_bucket = current_bucket_ts(now_ms, interval_ms);
    let latest_trade_bucket = current_bucket_ts(latest_trade_ts, interval_ms);
    if latest_trade_bucket < current_bucket {
        return None;
    }
    if latest_bucket < current_bucket {
        Some("stale")
    } else {
        None
    }
}

async fn fetch_candles_with_current(
    state: &AppState,
    token_mint: &str,
    interval_ms: i64,
    limit: i64,
    from: Option<i64>,
    to: Option<i64>,
) -> Result<Vec<CandleResponse>> {
    // Query Postgres as source of truth for historical candles.
    let db_candles = state
        .trade_indexing_queries
        .get_ohlc_candles(token_mint, interval_ms, Some(limit), from, to)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, token_mint = %token_mint, "Failed to fetch OHLC candles");
            AppError::Internal("Failed to fetch chart data".into())
        })?;

    let mut candles: Vec<CandleResponse> = db_candles
        .into_iter()
        .map(|c| CandleResponse {
            time: c.bucket_ts,
            open: c.open.to_string(),
            high: c.high.to_string(),
            low: c.low.to_string(),
            close: c.close.to_string(),
            volume: c.volume.to_string(),
        })
        .collect();

    // Merge in current in-progress candle from Redis, if present.
    if let Some(ref trading_cache) = state.trading_cache {
        if let Ok(Some(current)) = trading_cache
            .ohlc
            .get_current_candle(token_mint, interval_ms)
            .await
        {
            if !candles.iter().any(|c| c.time == current.bucket_ts) {
                candles.push(CandleResponse {
                    time: current.bucket_ts,
                    open: current.open,
                    high: current.high,
                    low: current.low,
                    close: current.close,
                    volume: current.volume,
                });
            }
        }
    }

    candles.sort_by_key(|c| c.time);
    Ok(candles)
}

/// Single candle in response
#[derive(Debug, Serialize, ToSchema)]
pub struct CandleResponse {
    /// Candle start timestamp (epoch ms)
    pub time: i64,
    /// Opening price
    pub open: String,
    /// Highest price
    pub high: String,
    /// Lowest price
    pub low: String,
    /// Closing price
    pub close: String,
    /// Total volume
    pub volume: String,
}

/// Response data for chart history
#[derive(Debug, Serialize, ToSchema)]
pub struct ChartHistoryResponse {
    /// Token mint address
    pub token_mint: String,
    /// Human-readable interval
    pub interval: String,
    /// Interval in milliseconds
    pub interval_ms: i64,
    /// Array of candles (oldest first for charting)
    pub candles: Vec<CandleResponse>,
}

/// GET /api/v1/chart/history
///
/// Retrieve historical OHLC candlestick data for a token.
#[utoipa::path(
    get,
    path = "/api/v1/chart/history",
    params(ChartHistoryQuery),
    responses(
        (status = 200, description = "Historical OHLC candles", body = ChartHistoryResponse),
        (status = 400, description = "Invalid parameters"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Chart"
)]
pub async fn get_chart_history(
    State(state): State<AppState>,
    Extension(_correlation_id): Extension<CorrelationId>,
    Query(query): Query<ChartHistoryQuery>,
) -> Result<Json<ChartHistoryResponse>> {
    let start_time = std::time::Instant::now();

    // Validate token_mint format (Solana addresses are 32-44 characters)
    if query.token_mint.len() < 32 || query.token_mint.len() > 44 {
        state.chart_metrics.record_query_error();
        return Err(AppError::BadRequest(
            "Token mint must be 32-44 characters".into(),
        ));
    }

    // Validate and clamp limit
    let limit = query.limit.clamp(1, 1000);

    // Validate time range
    const MAX_TIME_WINDOW_MS: i64 = 30 * 24 * 60 * 60 * 1000; // 30 days max
    if let (Some(from), Some(to)) = (query.from, query.to) {
        if from > to {
            return Err(AppError::BadRequest("'from' must be less than 'to'".into()));
        }
        if to - from > MAX_TIME_WINDOW_MS {
            state.chart_metrics.record_query_error();
            return Err(AppError::BadRequest(
                "Time window cannot exceed 30 days".into(),
            ));
        }
    }

    let interval_ms = query.interval.to_ms();
    let latest_trade_ts = if let Some(ref trading_cache) = state.trading_cache {
        match trading_cache.get_recent_trades(&query.token_mint, 1).await {
            Ok(trades) => trades.first().map(|trade| trade.timestamp_ms),
            Err(e) => {
                tracing::debug!(
                    error = %e,
                    token_mint = %query.token_mint,
                    "Failed to fetch recent trades for chart retry heuristics"
                );
                None
            }
        }
    } else {
        None
    };

    let mut candles = fetch_candles_with_current(
        &state,
        &query.token_mint,
        interval_ms,
        limit,
        query.from,
        query.to,
    )
    .await
    .map_err(|e| {
        state.chart_metrics.record_query_error();
        e
    })?;

    let mut retry_count = 0usize;
    let mut retry_reason: Option<&'static str> = None;
    while retry_count < MAX_RETRIES {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let reason = should_retry_reason(&candles, interval_ms, now_ms, query.to, latest_trade_ts);
        if let Some(reason) = reason {
            retry_reason = Some(reason);
            retry_count += 1;
            tokio::time::sleep(std::time::Duration::from_millis(RETRY_DELAY_MS)).await;
            candles = fetch_candles_with_current(
                &state,
                &query.token_mint,
                interval_ms,
                limit,
                query.from,
                query.to,
            )
            .await
            .map_err(|e| {
                state.chart_metrics.record_query_error();
                e
            })?;
            continue;
        }
        break;
    }

    let cache_hit = false;

    // Record metrics
    let latency_ms = start_time.elapsed().as_millis() as f64;
    state
        .chart_metrics
        .record_query(
            query.interval.as_str(),
            cache_hit,
            latency_ms,
            candles.len(),
        )
        .await;

    tracing::debug!(
        token_mint = %query.token_mint,
        interval = query.interval.as_str(),
        count = candles.len(),
        cache_hit = cache_hit,
        latency_ms = latency_ms,
        retry_count = retry_count,
        retry_reason = retry_reason.unwrap_or("none"),
        latest_trade_ts = latest_trade_ts,
        "Chart history query completed"
    );

    Ok(Json(ChartHistoryResponse {
        token_mint: query.token_mint,
        interval: query.interval.as_str().to_string(),
        interval_ms,
        candles,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn candle(time: i64) -> CandleResponse {
        CandleResponse {
            time,
            open: "1".to_string(),
            high: "1".to_string(),
            low: "1".to_string(),
            close: "1".to_string(),
            volume: "1".to_string(),
        }
    }

    #[test]
    fn test_interval_to_ms() {
        assert_eq!(ChartInterval::OneSecond.to_ms(), 1_000);
        assert_eq!(ChartInterval::OneMinute.to_ms(), 60_000);
        assert_eq!(ChartInterval::FiveMinutes.to_ms(), 300_000);
        assert_eq!(ChartInterval::FifteenMinutes.to_ms(), 900_000);
        assert_eq!(ChartInterval::OneHour.to_ms(), 3_600_000);
        assert_eq!(ChartInterval::FourHours.to_ms(), 14_400_000);
        assert_eq!(ChartInterval::OneDay.to_ms(), 86_400_000);
    }

    #[test]
    fn test_interval_as_str() {
        assert_eq!(ChartInterval::OneSecond.as_str(), "1s");
        assert_eq!(ChartInterval::OneMinute.as_str(), "1m");
        assert_eq!(ChartInterval::FiveMinutes.as_str(), "5m");
        assert_eq!(ChartInterval::FifteenMinutes.as_str(), "15m");
        assert_eq!(ChartInterval::OneHour.as_str(), "1h");
        assert_eq!(ChartInterval::FourHours.as_str(), "4h");
        assert_eq!(ChartInterval::OneDay.as_str(), "1d");
    }

    #[test]
    fn test_retry_reason_recent_trade_with_empty_candles() {
        let now_ms = 1_000_000;
        let latest_trade_ts = Some(now_ms - 1000);
        let result = should_retry_reason(&[], 60_000, now_ms, None, latest_trade_ts);
        assert_eq!(result, Some("empty"));
    }

    #[test]
    fn test_retry_reason_recent_trade_with_stale_candle() {
        let now_ms = 1_000_123;
        let interval_ms = 60_000;
        let stale_bucket = current_bucket_ts(now_ms, interval_ms) - interval_ms;
        let candles = vec![candle(stale_bucket)];
        let latest_trade_ts = Some(now_ms - 500);
        let result = should_retry_reason(&candles, interval_ms, now_ms, None, latest_trade_ts);
        assert_eq!(result, Some("stale"));
    }

    #[test]
    fn test_retry_reason_no_recent_trade() {
        let now_ms = 1_000_000;
        let latest_trade_ts = None;
        let result = should_retry_reason(&[], 60_000, now_ms, None, latest_trade_ts);
        assert_eq!(result, None);
    }

    #[test]
    fn test_retry_reason_recent_trade_with_fresh_candle() {
        let now_ms = 1_000_123;
        let interval_ms = 60_000;
        let fresh_bucket = current_bucket_ts(now_ms, interval_ms);
        let candles = vec![candle(fresh_bucket)];
        let latest_trade_ts = Some(now_ms - 500);
        let result = should_retry_reason(&candles, interval_ms, now_ms, None, latest_trade_ts);
        assert_eq!(result, None);
    }

    #[test]
    fn test_retry_reason_all_intervals() {
        let intervals = [
            1_000, 60_000, 300_000, 900_000, 3_600_000, 14_400_000, 86_400_000,
        ];
        for interval_ms in intervals {
            let now_ms = (interval_ms * 100) + 123;
            let stale_bucket = current_bucket_ts(now_ms, interval_ms) - interval_ms;
            let candles = vec![candle(stale_bucket)];
            let latest_trade_ts = Some(current_bucket_ts(now_ms, interval_ms) + 1);
            let result = should_retry_reason(&candles, interval_ms, now_ms, None, latest_trade_ts);
            assert_eq!(result, Some("stale"));
        }
    }

    #[test]
    fn test_retry_reason_historical_query_does_not_retry() {
        let now_ms = 2_000_000;
        let latest_trade_ts = Some(now_ms - 100);
        let historical_to = Some(now_ms - RECENT_TRADE_WINDOW_MS - 1);
        let result = should_retry_reason(&[], 60_000, now_ms, historical_to, latest_trade_ts);
        assert_eq!(result, None);
    }

    #[test]
    fn test_retry_reason_latest_trade_in_previous_bucket_does_not_retry() {
        let interval_ms = 60_000;
        let now_ms = 3_660_000; // one minute into the next bucket
        let previous_bucket = current_bucket_ts(now_ms, interval_ms) - interval_ms;
        let candles = vec![candle(previous_bucket)];
        let latest_trade_ts = Some(previous_bucket + (interval_ms - 1)); // previous bucket
        let result = should_retry_reason(&candles, interval_ms, now_ms, None, latest_trade_ts);
        assert_eq!(result, None);
    }
}
