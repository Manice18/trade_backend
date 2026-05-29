//! v2 chart routing and source selection.
//!
//! For stream-native/devnet tokens, `/api/v2/chart/history` is authoritative from
//! the internal read path: confirmed `TradeEvent.price_sol` updates the internal
//! OHLC pipeline, and those candles are what the chart endpoint returns.

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use cache::cluster_scoped_prefix;
use cache::modules::ohlc_cache::CachedOhlcCandle;
use cache::CacheClient;
use chrono::Utc;
#[cfg(test)]
use db::TokenPolicy;
use db::{TradeV2Queries, VirtualPoolQueries};
use reqwest::Client;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use shared::{
    types::{OhlcCandleData, RollingChangeData},
    AppError,
};

use crate::chart_metrics::ChartMetrics;
use crate::services::clickhouse::ClickHouseClient;
use crate::services::external_live_hub::ExternalLiveHub;
use crate::services::token_market::{
    build_market_profile, majors_allowlist_from_env, owned_read_majors_allowlist_from_env,
    TokenMarketProfile,
};
use crate::services::token_stats::TokenStatsResolver;
use crate::state::AppState;

const MAX_TIME_WINDOW_MS: i64 = 180 * 24 * 60 * 60 * 1000;
const INTERVAL_1D_MS: i64 = 86_400_000;
const INTERVAL_7D_MS: i64 = 604_800_000;
const DRIFT_CLOSE_THRESHOLD: f64 = 0.015;
const DRIFT_VOLUME_THRESHOLD: f64 = 0.05;
const TRACKER_ERROR_PREFIX: &str = "solana_tracker_failure_class=";
const TRACKER_CIRCUIT_FAILURE_KEY: &str = "chart:v2:tracker:circuit:failure_count";
const TRACKER_CIRCUIT_OPEN_UNTIL_KEY: &str = "chart:v2:tracker:circuit:open_until_ms";
pub(crate) const ROLLING_CHANGE_BASIS_REQUESTED_RANGE: &str = "requested_range";
pub(crate) const ROLLING_CHANGE_BASIS_SUBSCRIPTION_WINDOW: &str = "subscription_window";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SolanaTrackerFailureClass {
    Timeout,
    Upstream4xx,
    Upstream5xx,
    NetworkUnavailable,
    CircuitOpen,
}

impl SolanaTrackerFailureClass {
    fn as_str(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Upstream4xx => "upstream_4xx",
            Self::Upstream5xx => "upstream_5xx",
            Self::NetworkUnavailable => "network_unavailable",
            Self::CircuitOpen => "circuit_open",
        }
    }

    fn participates_in_breaker(self) -> bool {
        matches!(
            self,
            Self::Timeout | Self::Upstream5xx | Self::NetworkUnavailable
        )
    }
}

fn build_tracker_error(class: SolanaTrackerFailureClass, message: impl Into<String>) -> AppError {
    AppError::ServiceUnavailable(format!(
        "{TRACKER_ERROR_PREFIX}{}; {}",
        class.as_str(),
        message.into()
    ))
}

pub(crate) fn tracker_interval_label(label: &str) -> &str {
    match label {
        "7d" => "1w",
        _ => label,
    }
}

fn parse_tracker_failure_class(error: &AppError) -> Option<String> {
    let AppError::ServiceUnavailable(message) = error else {
        return None;
    };

    let suffix = message.strip_prefix(TRACKER_ERROR_PREFIX)?;
    let class = suffix.split(';').next()?.trim();
    if class.is_empty() {
        return None;
    }
    Some(class.to_string())
}

#[derive(Debug, Clone)]
pub struct ChartHistoryRequestV2 {
    pub token_mint: String,
    pub interval_label: String,
    pub interval_ms: i64,
    pub from: Option<i64>,
    pub to: Option<i64>,
    pub limit: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ChartCandleV2 {
    pub time: i64,
    pub open: String,
    pub high: String,
    pub low: String,
    pub close: String,
    pub volume: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChartSource {
    Internal,
    SolanaTrackerHttp,
    SolanaTrackerStream,
}

impl ChartSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Internal => "internal",
            Self::SolanaTrackerHttp => "solana_tracker_http",
            Self::SolanaTrackerStream => "solana_tracker_stream",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChartQuality {
    Ok,
    Degraded,
    Reconciling,
}

impl ChartQuality {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Degraded => "degraded",
            Self::Reconciling => "reconciling",
        }
    }
}

#[derive(Debug, Clone)]
pub struct ChartHistoryResultV2 {
    pub token_mint: String,
    pub interval_label: String,
    pub interval_ms: i64,
    pub candles: Vec<ChartCandleV2>,
    pub market_cap_usd: Option<String>,
    pub volume: String,
    pub volume_24h: Option<String>,
    pub ath_usd: Option<String>,
    pub rolling_change: Option<RollingChangeData>,
    pub source: ChartSource,
    pub as_of_ts: i64,
    pub freshness_ms: i64,
    pub stale: bool,
    pub quality: ChartQuality,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CachedChartHistoryV2 {
    token_mint: String,
    interval_label: String,
    interval_ms: i64,
    candles: Vec<ChartCandleV2>,
    market_cap_usd: Option<String>,
    volume: String,
    volume_24h: Option<String>,
    ath_usd: Option<String>,
    rolling_change: Option<RollingChangeData>,
    source: ChartSource,
    as_of_ts: i64,
    freshness_ms: i64,
    stale: bool,
    quality: ChartQuality,
}

impl CachedChartHistoryV2 {
    fn to_result(self) -> ChartHistoryResultV2 {
        ChartHistoryResultV2 {
            token_mint: self.token_mint,
            interval_label: self.interval_label,
            interval_ms: self.interval_ms,
            candles: self.candles,
            market_cap_usd: self.market_cap_usd,
            volume: self.volume,
            volume_24h: self.volume_24h,
            ath_usd: self.ath_usd,
            rolling_change: self.rolling_change,
            source: self.source,
            as_of_ts: self.as_of_ts,
            freshness_ms: self.freshness_ms,
            stale: self.stale,
            quality: self.quality,
        }
    }
}

#[async_trait]
pub trait ChartDataSource: Send + Sync {
    fn source(&self) -> ChartSource;
    async fn fetch(&self, request: &ChartHistoryRequestV2) -> Result<Vec<ChartCandleV2>, AppError>;
}

#[derive(Clone)]
pub struct InternalChartProvider {
    trade_indexing_queries: db::TradeIndexingQueries,
    trading_cache: Option<Arc<cache::TradingCache>>,
    clickhouse_client: Option<ClickHouseClient>,
    metrics: Arc<ChartMetrics>,
}

impl InternalChartProvider {
    pub fn new(state: &AppState) -> Self {
        Self {
            trade_indexing_queries: state.trade_indexing_queries.clone(),
            trading_cache: state.trading_cache.clone(),
            clickhouse_client: ClickHouseClient::from_env(),
            metrics: state.chart_metrics.clone(),
        }
    }

    async fn fetch_postgres_history(
        &self,
        request: &ChartHistoryRequestV2,
    ) -> Result<Vec<ChartCandleV2>, AppError> {
        let db_candles = self
            .trade_indexing_queries
            .get_ohlc_candles(
                &request.token_mint,
                request.interval_ms,
                Some(request.limit),
                request.from,
                request.to,
            )
            .await
            .map_err(|e| {
                AppError::Internal(format!("Failed to fetch internal chart candles: {e}"))
            })?;

        Ok(db_candles
            .into_iter()
            .map(|c| ChartCandleV2 {
                time: c.bucket_ts,
                open: c.open.to_string(),
                high: c.high.to_string(),
                low: c.low.to_string(),
                close: c.close.to_string(),
                volume: c.volume.to_string(),
            })
            .collect())
    }

    async fn fetch_redis_history(
        &self,
        request: &ChartHistoryRequestV2,
    ) -> Result<Vec<ChartCandleV2>, AppError> {
        let Some(trading_cache) = self.trading_cache.as_ref() else {
            return Ok(Vec::new());
        };

        let cached = trading_cache
            .ohlc
            .get_candles(
                &request.token_mint,
                request.interval_ms,
                request.limit as isize,
            )
            .await
            .map_err(|e| AppError::Internal(format!("Failed to fetch Redis chart candles: {e}")))?;

        Ok(cached
            .into_iter()
            .map(|c| ChartCandleV2 {
                time: c.bucket_ts,
                open: c.open,
                high: c.high,
                low: c.low,
                close: c.close,
                volume: c.volume,
            })
            .collect())
    }

    async fn fetch_redis_current_candle(
        &self,
        request: &ChartHistoryRequestV2,
    ) -> Result<Option<ChartCandleV2>, AppError> {
        let Some(trading_cache) = self.trading_cache.as_ref() else {
            return Ok(None);
        };

        let current = trading_cache
            .ohlc
            .get_current_candle(&request.token_mint, request.interval_ms)
            .await
            .map_err(|e| {
                AppError::Internal(format!("Failed to fetch Redis current chart candle: {e}"))
            })?;

        Ok(current.map(|c| ChartCandleV2 {
            time: c.bucket_ts,
            open: c.open,
            high: c.high,
            low: c.low,
            close: c.close,
            volume: c.volume,
        }))
    }

    fn merge_recent_redis_candles(
        &self,
        request: &ChartHistoryRequestV2,
        primary: Vec<ChartCandleV2>,
        redis_history: Vec<ChartCandleV2>,
        redis_current: Option<ChartCandleV2>,
    ) -> Vec<ChartCandleV2> {
        merge_recent_redis_candles(request, primary, redis_history, redis_current)
    }
}

fn merge_recent_redis_candles(
    request: &ChartHistoryRequestV2,
    primary: Vec<ChartCandleV2>,
    redis_history: Vec<ChartCandleV2>,
    redis_current: Option<ChartCandleV2>,
) -> Vec<ChartCandleV2> {
    let mut merged: HashMap<i64, ChartCandleV2> = primary
        .into_iter()
        .map(|candle| (candle.time, candle))
        .collect();

    for candle in redis_history {
        merged.insert(candle.time, candle);
    }

    if let Some(current) = redis_current {
        merged.insert(current.time, current);
    }

    let mut candles = merged
        .into_values()
        .filter(|candle| request.from.map(|from| candle.time >= from).unwrap_or(true))
        .filter(|candle| request.to.map(|to| candle.time <= to).unwrap_or(true))
        .collect::<Vec<_>>();

    candles.sort_by_key(|c| c.time);

    if candles.len() > request.limit as usize {
        candles = candles.split_off(candles.len() - request.limit as usize);
    }

    candles
}

fn chart_candle_from_cached_ohlc(candle: CachedOhlcCandle) -> ChartCandleV2 {
    ChartCandleV2 {
        time: candle.bucket_ts,
        open: candle.open,
        high: candle.high,
        low: candle.low,
        close: candle.close,
        volume: candle.volume,
    }
}

fn merge_external_primary_with_internal_fast_path(
    market_profile: &TokenMarketProfile,
    source: ChartSource,
    request: &ChartHistoryRequestV2,
    primary: Vec<ChartCandleV2>,
    internal_history: Vec<ChartCandleV2>,
    internal_current: Option<ChartCandleV2>,
) -> Vec<ChartCandleV2> {
    if market_profile.is_external_spl()
        && matches!(
            source,
            ChartSource::SolanaTrackerHttp | ChartSource::SolanaTrackerStream
        )
        && (!internal_history.is_empty() || internal_current.is_some())
    {
        merge_recent_redis_candles(request, primary, internal_history, internal_current)
    } else {
        primary
    }
}

fn build_tracker_history_query(request: &ChartHistoryRequestV2) -> Vec<(String, String)> {
    let mut query = vec![
        (
            "type".to_string(),
            tracker_interval_label(&request.interval_label).to_string(),
        ),
        ("currency".to_string(), "usd".to_string()),
        ("removeOutliers".to_string(), "true".to_string()),
        ("dynamicPools".to_string(), "true".to_string()),
    ];

    if let Some(from) = request.from {
        query.push(("time_from".to_string(), (from / 1000).to_string()));
    }
    if let Some(to) = request.to {
        query.push(("time_to".to_string(), (to / 1000).to_string()));
    }

    query
}

fn convert_price_string_from_sol_to_usd(value: &str, sol_usd_price: Decimal) -> Option<String> {
    let value = Decimal::from_str(value).ok()?;
    Some((value * sol_usd_price).normalize().to_string())
}

fn convert_chart_candle_from_sol_to_usd(
    candle: ChartCandleV2,
    sol_usd_price: Decimal,
) -> Option<ChartCandleV2> {
    Some(ChartCandleV2 {
        time: candle.time,
        open: convert_price_string_from_sol_to_usd(&candle.open, sol_usd_price)?,
        high: convert_price_string_from_sol_to_usd(&candle.high, sol_usd_price)?,
        low: convert_price_string_from_sol_to_usd(&candle.low, sol_usd_price)?,
        close: convert_price_string_from_sol_to_usd(&candle.close, sol_usd_price)?,
        volume: candle.volume,
    })
}

fn convert_chart_candles_from_sol_to_usd(
    candles: Vec<ChartCandleV2>,
    sol_usd_price: f64,
) -> Option<Vec<ChartCandleV2>> {
    if !sol_usd_price.is_finite() || sol_usd_price <= 0.0 {
        return None;
    }

    let sol_usd_price = Decimal::from_str(&sol_usd_price.to_string()).ok()?;
    candles
        .into_iter()
        .map(|candle| convert_chart_candle_from_sol_to_usd(candle, sol_usd_price))
        .collect()
}

fn relative_price_distance(value: Decimal, reference: Decimal) -> Decimal {
    if reference <= Decimal::ZERO {
        return Decimal::MAX;
    }
    ((value - reference).abs() / reference).normalize()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExternalPriceUnit {
    Usd,
    Sol,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExternalCacheUnitAssessmentKind {
    Clean,
    LegacySol,
    Mixed,
}

#[derive(Debug, Clone, Copy)]
struct ExternalPriceReferences {
    price_sol: Decimal,
    price_usd: Decimal,
}

#[derive(Debug, Clone, Copy)]
struct ExternalCacheUnitAssessment {
    kind: ExternalCacheUnitAssessmentKind,
    usd_count: usize,
    sol_count: usize,
    unknown_count: usize,
}

async fn load_external_price_references(
    trading_cache: &cache::TradingCache,
    token_mint: &str,
) -> Option<ExternalPriceReferences> {
    let Some(details) = trading_cache
        .get_token_details(token_mint)
        .await
        .ok()
        .flatten()
    else {
        return None;
    };
    let Some(price_sol) = Decimal::from_str(&details.price_sol)
        .ok()
        .filter(|value| *value > Decimal::ZERO)
    else {
        return None;
    };
    let Some(price_usd) = Decimal::from_str(&details.price_usd)
        .ok()
        .filter(|value| *value > Decimal::ZERO)
    else {
        return None;
    };

    Some(ExternalPriceReferences {
        price_sol,
        price_usd,
    })
}

fn classify_external_price_unit(
    value: &str,
    references: &ExternalPriceReferences,
) -> ExternalPriceUnit {
    let Some(value) = Decimal::from_str(value)
        .ok()
        .filter(|value| *value > Decimal::ZERO)
    else {
        return ExternalPriceUnit::Unknown;
    };

    if relative_price_distance(value, references.price_usd)
        <= relative_price_distance(value, references.price_sol)
    {
        ExternalPriceUnit::Usd
    } else {
        ExternalPriceUnit::Sol
    }
}

fn assess_external_cache_units(
    candles: &[ChartCandleV2],
    references: &ExternalPriceReferences,
) -> ExternalCacheUnitAssessment {
    let mut usd_count = 0usize;
    let mut sol_count = 0usize;
    let mut unknown_count = 0usize;

    for candle in candles {
        match classify_external_price_unit(&candle.close, references) {
            ExternalPriceUnit::Usd => usd_count += 1,
            ExternalPriceUnit::Sol => sol_count += 1,
            ExternalPriceUnit::Unknown => unknown_count += 1,
        }
    }

    let kind = if usd_count > 0 && sol_count > 0 {
        ExternalCacheUnitAssessmentKind::Mixed
    } else if sol_count > 0 {
        ExternalCacheUnitAssessmentKind::LegacySol
    } else {
        ExternalCacheUnitAssessmentKind::Clean
    };

    ExternalCacheUnitAssessment {
        kind,
        usd_count,
        sol_count,
        unknown_count,
    }
}

pub(crate) async fn external_live_candle_uses_canonical_usd(
    trading_cache: &cache::TradingCache,
    token_mint: &str,
    candle: &CachedOhlcCandle,
) -> bool {
    let Some(references) = load_external_price_references(trading_cache, token_mint).await else {
        return true;
    };

    matches!(
        classify_external_price_unit(&candle.close, &references),
        ExternalPriceUnit::Usd | ExternalPriceUnit::Unknown
    )
}

fn overlay_external_live_chart_candle(
    request: &ChartHistoryRequestV2,
    mut candles: Vec<ChartCandleV2>,
    current: ChartCandleV2,
    open_bucket_ts: i64,
) -> Vec<ChartCandleV2> {
    if current.time != open_bucket_ts {
        return candles;
    }
    if request.from.is_some_and(|from| current.time < from) {
        return candles;
    }

    if let Some(existing) = candles
        .iter_mut()
        .find(|candle| candle.time == current.time)
    {
        *existing = current;
    } else {
        candles.push(current);
        candles.sort_by_key(|candle| candle.time);
        if candles.len() > request.limit as usize {
            candles = candles.split_off(candles.len() - request.limit as usize);
        }
    }

    candles
}

impl InternalChartProvider {}

#[derive(Clone)]
pub struct ExternalLiveChartProvider {
    trading_cache: Option<Arc<cache::TradingCache>>,
}

impl ExternalLiveChartProvider {
    pub fn new(state: &AppState) -> Self {
        Self {
            trading_cache: state.trading_cache.clone(),
        }
    }
}

#[async_trait]
impl ChartDataSource for ExternalLiveChartProvider {
    fn source(&self) -> ChartSource {
        ChartSource::SolanaTrackerStream
    }

    async fn fetch(&self, request: &ChartHistoryRequestV2) -> Result<Vec<ChartCandleV2>, AppError> {
        let Some(trading_cache) = self.trading_cache.as_ref() else {
            return Err(AppError::ServiceUnavailable(
                "external_live_cache_unavailable".to_string(),
            ));
        };

        let mut candles = trading_cache
            .external_ohlc
            .get_candles(
                &request.token_mint,
                request.interval_ms,
                request.limit as isize,
            )
            .await
            .map_err(|error| {
                AppError::Internal(format!(
                    "Failed to fetch external live chart candles from Redis: {error}"
                ))
            })?
            .into_iter()
            .map(|c| ChartCandleV2 {
                time: c.bucket_ts,
                open: c.open,
                high: c.high,
                low: c.low,
                close: c.close,
                volume: c.volume,
            })
            .collect::<Vec<_>>();

        if let Ok(Some(current)) = trading_cache
            .external_ohlc
            .get_current_candle(&request.token_mint, request.interval_ms)
            .await
        {
            if let Some(existing) = candles.iter_mut().find(|c| c.time == current.bucket_ts) {
                *existing = ChartCandleV2 {
                    time: current.bucket_ts,
                    open: current.open,
                    high: current.high,
                    low: current.low,
                    close: current.close,
                    volume: current.volume,
                };
            } else {
                candles.push(ChartCandleV2 {
                    time: current.bucket_ts,
                    open: current.open,
                    high: current.high,
                    low: current.low,
                    close: current.close,
                    volume: current.volume,
                });
            }
        }

        if candles.is_empty() {
            return Err(AppError::ServiceUnavailable(
                "external_live_cache_miss".to_string(),
            ));
        }

        candles.sort_by_key(|c| c.time);
        if candles.len() > request.limit as usize {
            candles = candles.split_off(candles.len() - request.limit as usize);
        }

        Ok(candles)
    }
}

#[derive(Clone)]
pub struct ChartReadContext {
    router: ChartRouter,
}

impl ChartReadContext {
    pub fn from_state(state: &AppState) -> Self {
        Self {
            router: ChartRouter::from_state(state),
        }
    }
}

#[async_trait]
impl ChartDataSource for InternalChartProvider {
    fn source(&self) -> ChartSource {
        ChartSource::Internal
    }

    async fn fetch(&self, request: &ChartHistoryRequestV2) -> Result<Vec<ChartCandleV2>, AppError> {
        let (candles, history_source): (Vec<ChartCandleV2>, &'static str) =
            match &self.clickhouse_client {
                Some(clickhouse) => match clickhouse
                    .fetch_chart_ohlc_history(
                        &request.token_mint,
                        request.interval_ms,
                        request.from,
                        request.to,
                        request.limit,
                    )
                    .await
                {
                    Ok(rows) if !rows.is_empty() => (
                        rows.into_iter()
                            .map(|row| ChartCandleV2 {
                                time: row.bucket_ts,
                                open: row.open,
                                high: row.high,
                                low: row.low,
                                close: row.close,
                                volume: row.volume,
                            })
                            .collect::<Vec<_>>(),
                        "clickhouse",
                    ),
                    Ok(_) => (
                        {
                            let redis = self.fetch_redis_history(request).await?;
                            if redis.is_empty() {
                                self.fetch_postgres_history(request).await?
                            } else {
                                redis
                            }
                        },
                        "redis_or_postgres_fallback_empty",
                    ),
                    Err(error) => {
                        tracing::warn!(
                            error = %error,
                            token_mint = %request.token_mint,
                            interval_ms = request.interval_ms,
                            "ClickHouse chart history fetch failed; falling back to Postgres"
                        );
                        let redis = self.fetch_redis_history(request).await?;
                        if redis.is_empty() {
                            (
                                self.fetch_postgres_history(request).await?,
                                "postgres_fallback_error",
                            )
                        } else {
                            (redis, "redis_fallback_error")
                        }
                    }
                },
                None => (
                    {
                        let redis = self.fetch_redis_history(request).await?;
                        if redis.is_empty() {
                            self.fetch_postgres_history(request).await?
                        } else {
                            redis
                        }
                    },
                    "redis_or_postgres_no_clickhouse",
                ),
            };

        tracing::debug!(
            token_mint = %request.token_mint,
            interval_ms = request.interval_ms,
            source = history_source,
            candle_count = candles.len(),
            "Chart history loaded"
        );
        self.metrics
            .record_v2_internal_history_source(history_source)
            .await;

        let redis_history = self.fetch_redis_history(request).await.unwrap_or_default();
        let redis_current = self
            .fetch_redis_current_candle(request)
            .await
            .unwrap_or(None);

        Ok(self.merge_recent_redis_candles(request, candles, redis_history, redis_current))
    }
}

#[derive(Clone)]
pub struct SolanaTrackerChartProvider {
    client: Client,
    base_url: String,
    api_key: Option<String>,
    ohlc_path: String,
    cache_client: Option<Arc<CacheClient>>,
    trading_cache: Option<Arc<cache::TradingCache>>,
    retry_count: u32,
    failure_threshold: i64,
    open_interval_secs: u64,
    failure_window_secs: u64,
}

impl SolanaTrackerChartProvider {
    pub fn from_env(
        cache_client: Option<Arc<CacheClient>>,
        trading_cache: Option<Arc<cache::TradingCache>>,
    ) -> Self {
        let base_url = std::env::var("SOLANA_TRACKER_BASE_URL")
            .unwrap_or_else(|_| "https://data.solanatracker.io".to_string());
        let api_key = std::env::var("SOLANA_TRACKER_API_KEY").ok();
        let ohlc_path =
            std::env::var("SOLANA_TRACKER_OHLC_PATH").unwrap_or_else(|_| "/chart".to_string());
        let timeout_secs = std::env::var("SOLANA_TRACKER_TIMEOUT_SECS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(4)
            .max(1);

        let client = Client::builder()
            .timeout(Duration::from_secs(timeout_secs))
            .build()
            .unwrap_or_else(|_| Client::new());
        let retry_count = std::env::var("SOLANA_TRACKER_RETRY_COUNT")
            .ok()
            .and_then(|raw| raw.parse::<u32>().ok())
            .unwrap_or(2)
            .clamp(0, 5);
        let failure_threshold = std::env::var("SOLANA_TRACKER_CIRCUIT_FAILURE_THRESHOLD")
            .ok()
            .and_then(|raw| raw.parse::<i64>().ok())
            .unwrap_or(5)
            .max(1);
        let open_interval_secs = std::env::var("SOLANA_TRACKER_CIRCUIT_OPEN_SECS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(30)
            .max(1);
        let failure_window_secs = std::env::var("SOLANA_TRACKER_CIRCUIT_FAILURE_WINDOW_SECS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(60)
            .max(1);

        Self {
            client,
            base_url,
            api_key,
            ohlc_path,
            cache_client,
            trading_cache,
            retry_count,
            failure_threshold,
            open_interval_secs,
            failure_window_secs,
        }
    }

    async fn fetch_once(
        &self,
        request: &ChartHistoryRequestV2,
    ) -> Result<Vec<ChartCandleV2>, (SolanaTrackerFailureClass, String)> {
        let query = build_tracker_history_query(request);

        let url = format!(
            "{}{}/{}",
            self.base_url.trim_end_matches('/'),
            self.ohlc_path,
            request.token_mint
        );

        let mut request_builder = self.client.get(url).query(&query);
        if let Some(api_key) = self.api_key.as_ref() {
            request_builder = request_builder.header("x-api-key", api_key);
        }

        let response = request_builder.send().await.map_err(|e| {
            if e.is_timeout() {
                (
                    SolanaTrackerFailureClass::Timeout,
                    format!("request timed out: {e}"),
                )
            } else {
                (
                    SolanaTrackerFailureClass::NetworkUnavailable,
                    format!("request failed: {e}"),
                )
            }
        })?;

        if !response.status().is_success() {
            let status = response.status();
            let class = if status.is_client_error() {
                SolanaTrackerFailureClass::Upstream4xx
            } else {
                SolanaTrackerFailureClass::Upstream5xx
            };
            let body = response.text().await.unwrap_or_default();
            return Err((
                class,
                format!("request failed with status {status} body={body}"),
            ));
        }

        let payload = response.json::<Value>().await.map_err(|e| {
            (
                SolanaTrackerFailureClass::Upstream5xx,
                format!("invalid response payload: {e}"),
            )
        })?;

        parse_solana_tracker_candles(&payload).map_err(|e| {
            (
                SolanaTrackerFailureClass::Upstream5xx,
                format!("failed to normalize candles: {e}"),
            )
        })
    }

    async fn seed_external_cache(
        &self,
        request: &ChartHistoryRequestV2,
        candles: &[ChartCandleV2],
    ) {
        let Some(trading_cache) = self.trading_cache.as_ref() else {
            return;
        };
        if candles.is_empty() {
            return;
        }

        let cached = candles
            .iter()
            .map(|c| CachedOhlcCandle {
                bucket_ts: c.time,
                open: c.open.clone(),
                high: c.high.clone(),
                low: c.low.clone(),
                close: c.close.clone(),
                volume: c.volume.clone(),
                vwap: c.close.clone(),
                trade_count: 0,
                pending_volume: String::new(),
                pending_trade_count: 0,
            })
            .collect::<Vec<_>>();

        if let Err(error) = trading_cache
            .external_ohlc
            .set_history(&request.token_mint, request.interval_ms, &cached)
            .await
        {
            tracing::debug!(
                error = %error,
                token_mint = %request.token_mint,
                interval_ms = request.interval_ms,
                "Failed to seed external OHLC history cache"
            );
        }

        if let Some(last) = cached.last() {
            let _ = trading_cache
                .external_ohlc
                .set_current_candle(&request.token_mint, request.interval_ms, last)
                .await;
        }
    }

    fn singleflight_lock_key(request: &ChartHistoryRequestV2) -> String {
        format!(
            "chart:v2:tracker:backfill:{}:{}:{}:{}:{}",
            request.token_mint,
            request.interval_ms,
            request.from.unwrap_or_default(),
            request.to.unwrap_or_default(),
            request.limit
        )
    }

    async fn wait_for_seeded_cache(
        &self,
        request: &ChartHistoryRequestV2,
    ) -> Option<Vec<ChartCandleV2>> {
        let trading_cache = self.trading_cache.as_ref()?;
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            match trading_cache
                .external_ohlc
                .get_candles(
                    &request.token_mint,
                    request.interval_ms,
                    request.limit as isize,
                )
                .await
            {
                Ok(cached) if !cached.is_empty() => {
                    let mut candles = cached
                        .into_iter()
                        .map(|c| ChartCandleV2 {
                            time: c.bucket_ts,
                            open: c.open,
                            high: c.high,
                            low: c.low,
                            close: c.close,
                            volume: c.volume,
                        })
                        .collect::<Vec<_>>();
                    candles.sort_by_key(|c| c.time);
                    return Some(candles);
                }
                _ => {}
            }
        }
        None
    }

    async fn is_circuit_open(&self) -> bool {
        let Some(cache_client) = self.cache_client.as_ref() else {
            return false;
        };

        match cache_client
            .get::<i64>(TRACKER_CIRCUIT_OPEN_UNTIL_KEY)
            .await
        {
            Ok(Some(open_until_ms)) => {
                let now_ms = Utc::now().timestamp_millis();
                if open_until_ms > now_ms {
                    true
                } else {
                    let _ = cache_client.delete(TRACKER_CIRCUIT_OPEN_UNTIL_KEY).await;
                    false
                }
            }
            _ => false,
        }
    }

    async fn record_failure(&self, class: SolanaTrackerFailureClass) {
        if !class.participates_in_breaker() {
            return;
        }
        let Some(cache_client) = self.cache_client.as_ref() else {
            return;
        };

        let count = match cache_client.increment(TRACKER_CIRCUIT_FAILURE_KEY, 1).await {
            Ok(value) => value,
            Err(e) => {
                tracing::debug!(error = %e, "Failed to increment tracker circuit failure counter");
                return;
            }
        };

        if count == 1 {
            let _ = cache_client
                .expire(
                    TRACKER_CIRCUIT_FAILURE_KEY,
                    self.failure_window_secs as usize,
                )
                .await;
        }

        if count >= self.failure_threshold {
            let open_until_ms =
                Utc::now().timestamp_millis() + self.open_interval_secs as i64 * 1000;
            if let Err(e) = cache_client
                .set(
                    TRACKER_CIRCUIT_OPEN_UNTIL_KEY,
                    &open_until_ms,
                    Duration::from_secs(self.open_interval_secs),
                )
                .await
            {
                tracing::debug!(error = %e, "Failed to open tracker circuit");
            } else {
                tracing::warn!(
                    failure_class = class.as_str(),
                    failure_count = count,
                    open_interval_secs = self.open_interval_secs,
                    "Opened Solana Tracker circuit due to repeated failures"
                );
            }
        }
    }

    async fn record_success(&self) {
        let Some(cache_client) = self.cache_client.as_ref() else {
            return;
        };
        let _ = cache_client.delete(TRACKER_CIRCUIT_FAILURE_KEY).await;
    }

    async fn fetch_with_retry(
        &self,
        request: &ChartHistoryRequestV2,
    ) -> Result<Vec<ChartCandleV2>, AppError> {
        if self.is_circuit_open().await {
            return Err(build_tracker_error(
                SolanaTrackerFailureClass::CircuitOpen,
                "circuit is open",
            ));
        }

        let mut last_failure: Option<(SolanaTrackerFailureClass, String)> = None;
        for attempt in 0..=self.retry_count {
            match self.fetch_once(request).await {
                Ok(candles) => {
                    self.record_success().await;
                    return Ok(candles);
                }
                Err((class, message)) => {
                    last_failure = Some((class, message));
                    if attempt < self.retry_count {
                        tokio::time::sleep(Duration::from_millis(100 * (attempt as u64 + 1))).await;
                    }
                }
            }
        }

        if let Some((class, message)) = last_failure {
            self.record_failure(class).await;
            return Err(build_tracker_error(class, message));
        }

        Err(build_tracker_error(
            SolanaTrackerFailureClass::NetworkUnavailable,
            "request failed without a classified error",
        ))
    }

    async fn fetch_derived_weekly_history(
        &self,
        request: &ChartHistoryRequestV2,
    ) -> Result<Vec<ChartCandleV2>, AppError> {
        let now_ms = Utc::now().timestamp_millis();
        let to = request.to.unwrap_or(now_ms);
        let lookback_ms = request
            .limit
            .max(1)
            .saturating_mul(INTERVAL_7D_MS)
            .min(MAX_TIME_WINDOW_MS);
        let derived_request = ChartHistoryRequestV2 {
            token_mint: request.token_mint.clone(),
            interval_label: "1d".to_string(),
            interval_ms: INTERVAL_1D_MS,
            from: request.from.or(Some(to.saturating_sub(lookback_ms))),
            to: Some(to),
            limit: request.limit.saturating_mul(7).clamp(7, 1000),
        };

        let daily_candles = self.fetch_with_retry(&derived_request).await?;
        let aggregated = aggregate_chart_candles_by_interval(&daily_candles, INTERVAL_7D_MS)?;
        let aggregated = filter_and_limit_chart_candles(aggregated, request);
        if aggregated.is_empty() {
            return Err(AppError::ServiceUnavailable(
                "solana_tracker_weekly_fallback_empty".to_string(),
            ));
        }
        Ok(aggregated)
    }

    async fn fetch_with_weekly_fallback(
        &self,
        request: &ChartHistoryRequestV2,
    ) -> Result<Vec<ChartCandleV2>, AppError> {
        let native_result = self.fetch_with_retry(request).await;
        match native_result {
            Ok(candles) if request.interval_ms != INTERVAL_7D_MS || !candles.is_empty() => {
                Ok(candles)
            }
            Ok(_) => self.fetch_derived_weekly_history(request).await,
            Err(native_error) if request.interval_ms == INTERVAL_7D_MS => {
                tracing::warn!(
                    error = %native_error,
                    token_mint = %request.token_mint,
                    interval_ms = request.interval_ms,
                    "Native tracker weekly fetch failed; attempting derived weekly fallback"
                );
                match self.fetch_derived_weekly_history(request).await {
                    Ok(candles) => Ok(candles),
                    Err(derived_error) => {
                        tracing::warn!(
                            error = %derived_error,
                            token_mint = %request.token_mint,
                            interval_ms = request.interval_ms,
                            "Derived weekly fallback failed after native tracker fetch failure"
                        );
                        Err(native_error)
                    }
                }
            }
            Err(error) => Err(error),
        }
    }
}

#[async_trait]
impl ChartDataSource for SolanaTrackerChartProvider {
    fn source(&self) -> ChartSource {
        ChartSource::SolanaTrackerHttp
    }

    async fn fetch(&self, request: &ChartHistoryRequestV2) -> Result<Vec<ChartCandleV2>, AppError> {
        self.fetch_with_weekly_fallback(request).await
    }
}

#[derive(Clone)]
pub struct ChartRouter {
    cache_client: Option<Arc<CacheClient>>,
    trading_cache: Option<Arc<cache::TradingCache>>,
    external_live_hub: Arc<ExternalLiveHub>,
    trade_v2_queries: Option<TradeV2Queries>,
    virtual_pool_queries: Option<VirtualPoolQueries>,
    token_stats_resolver: TokenStatsResolver,
    chart_metrics: Arc<ChartMetrics>,
    majors_allowlist: std::collections::HashSet<String>,
    owned_read_allowlist: std::collections::HashSet<String>,
    internal_source: Arc<dyn ChartDataSource>,
    tracker_http_source: Arc<dyn ChartDataSource>,
    tracker_stream_source: Arc<dyn ChartDataSource>,
    hot_cache_ttl_secs: u64,
    cold_cache_ttl_secs: u64,
    #[cfg(test)]
    test_market_profile: Option<TokenMarketProfile>,
}

impl ChartRouter {
    pub fn from_state(state: &AppState) -> Self {
        let hot_cache_ttl_secs = std::env::var("CHART_V2_HOT_CACHE_TTL_SECS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(10)
            .max(1);
        let cold_cache_ttl_secs = std::env::var("CHART_V2_COLD_CACHE_TTL_SECS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(60)
            .max(1);

        Self {
            cache_client: state.cache_client.clone(),
            trading_cache: state.trading_cache.clone(),
            external_live_hub: state.external_live_hub.clone(),
            trade_v2_queries: Some(TradeV2Queries::new(state.db_manager.read_pool().clone())),
            virtual_pool_queries: Some(VirtualPoolQueries::new(
                state.db_manager.read_pool().clone(),
            )),
            token_stats_resolver: TokenStatsResolver::from_state(state),
            chart_metrics: state.chart_metrics.clone(),
            majors_allowlist: majors_allowlist_from_env(),
            owned_read_allowlist: owned_read_majors_allowlist_from_env(),
            internal_source: Arc::new(InternalChartProvider::new(state)),
            tracker_http_source: Arc::new(SolanaTrackerChartProvider::from_env(
                state.cache_client.clone(),
                state.trading_cache.clone(),
            )),
            tracker_stream_source: Arc::new(ExternalLiveChartProvider::new(state)),
            hot_cache_ttl_secs,
            cold_cache_ttl_secs,
            #[cfg(test)]
            test_market_profile: None,
        }
    }

    #[cfg(test)]
    pub fn with_sources(
        cache_client: Option<Arc<CacheClient>>,
        trading_cache: Option<Arc<cache::TradingCache>>,
        external_live_hub: Arc<ExternalLiveHub>,
        trade_indexing_queries: Option<db::TradeIndexingQueries>,
        trade_v2_queries: Option<TradeV2Queries>,
        virtual_pool_queries: Option<VirtualPoolQueries>,
        chart_metrics: Arc<ChartMetrics>,
        internal_source: Arc<dyn ChartDataSource>,
        tracker_http_source: Arc<dyn ChartDataSource>,
        tracker_stream_source: Arc<dyn ChartDataSource>,
        hot_cache_ttl_secs: u64,
        cold_cache_ttl_secs: u64,
    ) -> Self {
        Self {
            token_stats_resolver: TokenStatsResolver::from_parts(
                cache_client.clone(),
                trading_cache.clone(),
                trade_indexing_queries,
            ),
            cache_client,
            trading_cache,
            external_live_hub,
            trade_v2_queries,
            virtual_pool_queries,
            chart_metrics,
            majors_allowlist: std::collections::HashSet::new(),
            owned_read_allowlist: std::collections::HashSet::new(),
            internal_source,
            tracker_http_source,
            tracker_stream_source,
            hot_cache_ttl_secs,
            cold_cache_ttl_secs,
            test_market_profile: None,
        }
    }

    pub async fn get_history(
        &self,
        request: ChartHistoryRequestV2,
    ) -> Result<ChartHistoryResultV2, AppError> {
        self.get_history_inner(request, None).await
    }

    async fn get_history_inner(
        &self,
        request: ChartHistoryRequestV2,
        is_hot_override: Option<bool>,
    ) -> Result<ChartHistoryResultV2, AppError> {
        validate_chart_request(&request)?;

        let market_profile = self.resolve_market_profile(&request.token_mint).await;
        let is_external = market_profile.is_external_spl();
        let cache_key = normalized_chart_cache_key(&request);
        if !is_external {
            if let Some(cache_client) = self.cache_client.as_ref() {
                if let Ok(Some(cached)) = cache_client.get::<CachedChartHistoryV2>(&cache_key).await
                {
                    self.chart_metrics
                        .record_query(&request.interval_label, true, 0.0, cached.candles.len())
                        .await;
                    self.chart_metrics
                        .record_v2_source_response(cached.source.as_str(), cached.quality.as_str())
                        .await;
                    if cached.stale {
                        self.chart_metrics.record_v2_stale_response();
                    }
                    return Ok(cached.to_result());
                }
            }
        }

        let start = std::time::Instant::now();
        let is_hot = is_hot_override.unwrap_or_else(|| {
            market_profile.execution_tier.eq_ignore_ascii_case("hot")
                || market_profile.data_tier.eq_ignore_ascii_case("hot")
        });
        let reconciling = self
            .is_reconciling_window(&request.token_mint, request.interval_ms)
            .await;

        if is_external {
            return self
                .get_external_history_from_tracker(request, market_profile, start, reconciling)
                .await;
        }

        let external_stream_warm = self
            .external_stream_warm(&request.token_mint, request.interval_ms)
            .await;
        let (primary, secondary) = if is_hot_override.is_some() {
            if is_hot {
                (&self.internal_source, &self.tracker_http_source)
            } else {
                (&self.tracker_http_source, &self.internal_source)
            }
        } else if market_profile.owns_reads() || market_profile.market_mode == "stream_native" {
            (&self.internal_source, &self.tracker_http_source)
        } else if market_profile.data_provider == "tracker_stream" || external_stream_warm {
            (&self.tracker_stream_source, &self.tracker_http_source)
        } else {
            (&self.tracker_http_source, &self.tracker_stream_source)
        };
        tracing::info!(
            token_mint = %request.token_mint,
            interval_ms = request.interval_ms,
            is_hot,
            market_mode = %market_profile.market_mode,
            data_provider = %market_profile.data_provider,
            data_tier = %market_profile.data_tier,
            read_provider = %market_profile.read_provider,
            read_tier = %market_profile.read_tier,
            external_stream_warm,
            primary = primary.source().as_str(),
            secondary = secondary.source().as_str(),
            reconciling,
            "Selected chart source routing path"
        );

        let primary_outcome = primary.fetch(&request).await;
        let (candles, source, stale, quality) = match primary_outcome {
            Ok(candles) => {
                let empty_internal_history =
                    primary.source() == ChartSource::Internal && candles.is_empty();
                let quality = if empty_internal_history {
                    ChartQuality::Degraded
                } else if reconciling {
                    ChartQuality::Reconciling
                } else {
                    ChartQuality::Ok
                };
                let stale = empty_internal_history;
                if empty_internal_history {
                    tracing::info!(
                        token_mint = %request.token_mint,
                        interval_ms = request.interval_ms,
                        source = primary.source().as_str(),
                        market_mode = %market_profile.market_mode,
                        quality = quality.as_str(),
                        "Internal STM chart history returned no candles; surfacing degraded empty history"
                    );
                }
                (candles, primary.source(), stale, quality)
            }
            Err(primary_error) => {
                let failure_class = if matches!(
                    primary.source(),
                    ChartSource::SolanaTrackerHttp | ChartSource::SolanaTrackerStream
                ) {
                    parse_tracker_failure_class(&primary_error)
                        .unwrap_or_else(|| "unknown".to_string())
                } else {
                    "internal_source_unavailable".to_string()
                };
                self.chart_metrics
                    .record_v2_source_error(primary.source().as_str())
                    .await;
                self.chart_metrics
                    .record_v2_source_error_class(primary.source().as_str(), &failure_class)
                    .await;
                tracing::warn!(
                    error = %primary_error,
                    failure_class = %failure_class,
                    source = primary.source().as_str(),
                    token_mint = %request.token_mint,
                    "Primary chart source failed"
                );

                match secondary.fetch(&request).await {
                    Ok(candles) => {
                        self.chart_metrics
                            .record_v2_source_fallback(
                                primary.source().as_str(),
                                secondary.source().as_str(),
                            )
                            .await;
                        tracing::info!(
                            token_mint = %request.token_mint,
                            primary = primary.source().as_str(),
                            secondary = secondary.source().as_str(),
                            failure_class = %failure_class,
                            stale = true,
                            quality = ChartQuality::Degraded.as_str(),
                            "Chart source fallback succeeded"
                        );
                        (candles, secondary.source(), true, ChartQuality::Degraded)
                    }
                    Err(secondary_error) => {
                        let secondary_failure_class = if matches!(
                            secondary.source(),
                            ChartSource::SolanaTrackerHttp | ChartSource::SolanaTrackerStream
                        ) {
                            parse_tracker_failure_class(&secondary_error)
                                .unwrap_or_else(|| "unknown".to_string())
                        } else {
                            "internal_source_unavailable".to_string()
                        };
                        self.chart_metrics
                            .record_v2_source_error(secondary.source().as_str())
                            .await;
                        self.chart_metrics
                            .record_v2_source_error_class(
                                secondary.source().as_str(),
                                &secondary_failure_class,
                            )
                            .await;
                        tracing::warn!(
                            error = %secondary_error,
                            failure_class = %secondary_failure_class,
                            source = secondary.source().as_str(),
                            token_mint = %request.token_mint,
                            "Secondary chart source failed"
                        );

                        let failure_class = if primary.source() == ChartSource::Internal {
                            "internal_source_unavailable"
                        } else {
                            "external_source_unavailable"
                        };

                        return Err(AppError::ChartSourceUnavailable {
                            class: failure_class.to_string(),
                        });
                    }
                }
            }
        };

        let (candles, source) = self
            .refresh_external_live_history_if_needed(&request, &market_profile, source, candles)
            .await?;
        let candles = self
            .merge_external_fast_path_history(&request, &market_profile, source, candles)
            .await;
        let candles = self
            .normalize_chart_units_for_market_profile(&market_profile, source, candles)
            .await;

        let as_of_ts = Utc::now().timestamp_millis();
        let freshness_ms = derive_freshness_ms(&candles, as_of_ts);
        let rolling_change = compute_rolling_change_from_chart_candles(
            &candles,
            ROLLING_CHANGE_BASIS_REQUESTED_RANGE,
        );
        let snapshot_stats = self
            .token_stats_resolver
            .resolve_chart_snapshot_stats(
                &request.token_mint,
                "chart_v2_history",
                market_profile.is_external_spl(),
            )
            .await;
        let volume = sum_chart_candle_volumes(&candles);

        let result = ChartHistoryResultV2 {
            token_mint: request.token_mint.clone(),
            interval_label: request.interval_label.clone(),
            interval_ms: request.interval_ms,
            candles,
            market_cap_usd: snapshot_stats.market_cap_usd,
            volume,
            volume_24h: snapshot_stats.volume_24h,
            ath_usd: snapshot_stats.ath_usd,
            rolling_change,
            source,
            as_of_ts,
            freshness_ms,
            stale,
            quality,
        };

        self.chart_metrics
            .record_query(
                &request.interval_label,
                false,
                start.elapsed().as_millis() as f64,
                result.candles.len(),
            )
            .await;
        self.chart_metrics
            .record_v2_source_response(result.source.as_str(), result.quality.as_str())
            .await;
        self.chart_metrics
            .set_v2_freshness_age_ms(result.freshness_ms.max(0) as u64);
        if result.stale {
            self.chart_metrics.record_v2_stale_response();
        }

        self.cache_result(&request, is_hot, &result).await;

        Ok(result)
    }

    async fn get_external_history_from_tracker(
        &self,
        request: ChartHistoryRequestV2,
        market_profile: TokenMarketProfile,
        start: std::time::Instant,
        reconciling: bool,
    ) -> Result<ChartHistoryResultV2, AppError> {
        let (mut candles, source, stale, quality) =
            match self.tracker_http_source.fetch(&request).await {
                Ok(candles) => (
                    candles,
                    ChartSource::SolanaTrackerHttp,
                    false,
                    ChartQuality::Ok,
                ),
                Err(error) => {
                    let failure_class = parse_tracker_failure_class(&error)
                        .unwrap_or_else(|| "unknown".to_string());
                    self.chart_metrics
                        .record_v2_source_error(ChartSource::SolanaTrackerHttp.as_str())
                        .await;
                    self.chart_metrics
                        .record_v2_source_error_class(
                            ChartSource::SolanaTrackerHttp.as_str(),
                            &failure_class,
                        )
                        .await;
                    tracing::warn!(
                        error = %error,
                        failure_class = %failure_class,
                        source = ChartSource::SolanaTrackerHttp.as_str(),
                        token_mint = %request.token_mint,
                        "External canonical chart source failed"
                    );
                    match self.internal_source.fetch(&request).await {
                        Ok(candles) => {
                            self.chart_metrics
                                .record_v2_source_fallback(
                                    ChartSource::SolanaTrackerHttp.as_str(),
                                    ChartSource::Internal.as_str(),
                                )
                                .await;
                            tracing::info!(
                                token_mint = %request.token_mint,
                                primary = ChartSource::SolanaTrackerHttp.as_str(),
                                secondary = ChartSource::Internal.as_str(),
                                failure_class = %failure_class,
                                stale = true,
                                quality = ChartQuality::Degraded.as_str(),
                                "External chart source fallback to internal history succeeded"
                            );
                            (candles, ChartSource::Internal, true, ChartQuality::Degraded)
                        }
                        Err(fallback_error) => {
                            self.chart_metrics
                                .record_v2_source_error(ChartSource::Internal.as_str())
                                .await;
                            self.chart_metrics
                                .record_v2_source_error_class(
                                    ChartSource::Internal.as_str(),
                                    "internal_source_unavailable",
                                )
                                .await;
                            tracing::warn!(
                                error = %fallback_error,
                                source = ChartSource::Internal.as_str(),
                                token_mint = %request.token_mint,
                                "External chart source fallback to internal history failed"
                            );
                            return Err(AppError::ChartSourceUnavailable {
                                class: "external_source_unavailable".to_string(),
                            });
                        }
                    }
                }
            };

        if source == ChartSource::SolanaTrackerHttp {
            candles = self
                .overlay_external_live_current_bucket(&request, candles)
                .await;
        }
        let quality = if source == ChartSource::SolanaTrackerHttp && reconciling {
            ChartQuality::Reconciling
        } else {
            quality
        };
        let candles = self
            .normalize_chart_units_for_market_profile(&market_profile, source, candles)
            .await;

        let as_of_ts = Utc::now().timestamp_millis();
        let freshness_ms = derive_freshness_ms(&candles, as_of_ts);
        let rolling_change = compute_rolling_change_from_chart_candles(
            &candles,
            ROLLING_CHANGE_BASIS_REQUESTED_RANGE,
        );
        let snapshot_stats = self
            .token_stats_resolver
            .resolve_chart_snapshot_stats(
                &request.token_mint,
                "chart_v2_history",
                market_profile.is_external_spl(),
            )
            .await;
        let volume = sum_chart_candle_volumes(&candles);

        let result = ChartHistoryResultV2 {
            token_mint: request.token_mint.clone(),
            interval_label: request.interval_label.clone(),
            interval_ms: request.interval_ms,
            candles,
            market_cap_usd: snapshot_stats.market_cap_usd,
            volume,
            volume_24h: snapshot_stats.volume_24h,
            ath_usd: snapshot_stats.ath_usd,
            rolling_change,
            source,
            as_of_ts,
            freshness_ms,
            stale,
            quality,
        };

        self.chart_metrics
            .record_query(
                &request.interval_label,
                false,
                start.elapsed().as_millis() as f64,
                result.candles.len(),
            )
            .await;
        self.chart_metrics
            .record_v2_source_response(result.source.as_str(), result.quality.as_str())
            .await;
        self.chart_metrics
            .set_v2_freshness_age_ms(result.freshness_ms.max(0) as u64);

        Ok(result)
    }

    async fn refresh_external_live_history_if_needed(
        &self,
        request: &ChartHistoryRequestV2,
        market_profile: &TokenMarketProfile,
        source: ChartSource,
        candles: Vec<ChartCandleV2>,
    ) -> Result<(Vec<ChartCandleV2>, ChartSource), AppError> {
        if !market_profile.is_external_spl()
            || source != ChartSource::SolanaTrackerStream
            || candles.is_empty()
        {
            return Ok((candles, source));
        }

        let Some(trading_cache) = self.trading_cache.as_ref() else {
            return Ok((candles, source));
        };

        let Some(references) =
            load_external_price_references(trading_cache, &request.token_mint).await
        else {
            return Ok((candles, source));
        };

        let assessment = assess_external_cache_units(&candles, &references);
        if assessment.kind == ExternalCacheUnitAssessmentKind::Clean {
            return Ok((candles, source));
        }

        tracing::warn!(
            token_mint = %request.token_mint,
            interval_ms = request.interval_ms,
            source = source.as_str(),
            assessment = ?assessment.kind,
            usd_count = assessment.usd_count,
            sol_count = assessment.sol_count,
            unknown_count = assessment.unknown_count,
            "Detected non-canonical external OHLC cache; purging interval and reseeding from tracker HTTP"
        );

        let refreshed = self
            .reseed_external_live_interval_from_tracker(request)
            .await?;

        Ok((refreshed, ChartSource::SolanaTrackerHttp))
    }

    pub(crate) async fn reseed_external_live_interval_from_tracker(
        &self,
        request: &ChartHistoryRequestV2,
    ) -> Result<Vec<ChartCandleV2>, AppError> {
        self.invalidate_external_live_interval(&request.token_mint, request.interval_ms)
            .await;
        self.invalidate_chart_cache_for_interval(&request.token_mint, request.interval_ms)
            .await;

        let candles = self.tracker_http_source.fetch(request).await?;

        self.invalidate_chart_cache_for_interval(&request.token_mint, request.interval_ms)
            .await;

        Ok(candles)
    }

    async fn invalidate_external_live_interval(&self, token_mint: &str, interval_ms: i64) {
        let Some(trading_cache) = self.trading_cache.as_ref() else {
            return;
        };

        if let Err(error) = trading_cache
            .external_ohlc
            .delete_interval(token_mint, interval_ms)
            .await
        {
            tracing::warn!(
                token_mint = %token_mint,
                interval_ms,
                error = %error,
                "Failed to invalidate external OHLC cache interval"
            );
        }
    }

    async fn invalidate_chart_cache_for_interval(&self, token_mint: &str, interval_ms: i64) {
        let Some(cache_client) = self.cache_client.as_ref() else {
            return;
        };

        let pattern = format!(
            "{}:{token_mint}:{interval_ms}:*",
            cluster_scoped_prefix("chart:v2")
        );
        if let Err(error) = cache_client.scan_delete(&pattern, 200).await {
            tracing::warn!(
                token_mint = %token_mint,
                interval_ms,
                pattern = %pattern,
                error = %error,
                "Failed to invalidate chart history cache for external interval"
            );
        }
    }

    async fn fetch_internal_fast_path_overlay_candles(
        &self,
        request: &ChartHistoryRequestV2,
    ) -> Result<(Vec<ChartCandleV2>, Option<ChartCandleV2>), AppError> {
        let Some(trading_cache) = self.trading_cache.as_ref() else {
            return Ok((Vec::new(), None));
        };

        let history = trading_cache
            .ohlc
            .get_candles(
                &request.token_mint,
                request.interval_ms,
                request.limit as isize,
            )
            .await
            .map_err(|error| {
                AppError::Internal(format!(
                    "Failed to fetch internal fast-path chart candles from Redis: {error}"
                ))
            })?
            .into_iter()
            .map(chart_candle_from_cached_ohlc)
            .collect::<Vec<_>>();

        let current = trading_cache
            .ohlc
            .get_current_candle(&request.token_mint, request.interval_ms)
            .await
            .map_err(|error| {
                AppError::Internal(format!(
                    "Failed to fetch internal fast-path current chart candle from Redis: {error}"
                ))
            })?
            .map(chart_candle_from_cached_ohlc);

        Ok((history, current))
    }

    async fn merge_external_fast_path_history(
        &self,
        request: &ChartHistoryRequestV2,
        market_profile: &TokenMarketProfile,
        source: ChartSource,
        primary: Vec<ChartCandleV2>,
    ) -> Vec<ChartCandleV2> {
        if market_profile.is_external_spl()
            || !matches!(
                source,
                ChartSource::SolanaTrackerHttp | ChartSource::SolanaTrackerStream
            )
        {
            return primary;
        }

        match self.fetch_internal_fast_path_overlay_candles(request).await {
            Ok((internal_history, internal_current)) => {
                let sol_usd_price = self
                    .token_stats_resolver
                    .get_sol_usd_price("chart_v2_external_overlay")
                    .await;
                let Some(internal_history) =
                    convert_chart_candles_from_sol_to_usd(internal_history, sol_usd_price)
                else {
                    tracing::warn!(
                        token_mint = %request.token_mint,
                        interval_ms = request.interval_ms,
                        source = source.as_str(),
                        sol_usd_price,
                        "Skipping external fast-path overlay merge because SOL/USD conversion failed"
                    );
                    return primary;
                };
                let internal_current = internal_current.and_then(|candle| {
                    convert_chart_candles_from_sol_to_usd(vec![candle], sol_usd_price)
                        .and_then(|mut candles| candles.pop())
                });
                merge_external_primary_with_internal_fast_path(
                    market_profile,
                    source,
                    request,
                    primary,
                    internal_history,
                    internal_current,
                )
            }
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    token_mint = %request.token_mint,
                    interval_ms = request.interval_ms,
                    source = source.as_str(),
                    "Failed to merge internal fast-path candles into external chart history"
                );
                primary
            }
        }
    }

    async fn overlay_external_live_current_bucket(
        &self,
        request: &ChartHistoryRequestV2,
        candles: Vec<ChartCandleV2>,
    ) -> Vec<ChartCandleV2> {
        let now_ms = Utc::now().timestamp_millis();
        if request
            .to
            .is_some_and(|to| to < now_ms - request.interval_ms)
        {
            return candles;
        }

        let current = if let Some(trading_cache) = self.trading_cache.as_ref() {
            match trading_cache
                .external_live_current_ohlc
                .get_current_candle(&request.token_mint, request.interval_ms)
                .await
            {
                Ok(current) => current,
                Err(error) => {
                    tracing::warn!(
                        token_mint = %request.token_mint,
                        interval_ms = request.interval_ms,
                        error = %error,
                        "Failed to load external live current candle from Redis"
                    );
                    None
                }
            }
        } else {
            self.external_live_hub
                .current_candle(&request.token_mint, request.interval_ms)
        };

        let Some(current) = current else {
            return candles;
        };

        let open_bucket_ts = now_ms - now_ms.rem_euclid(request.interval_ms.max(1));

        let current = ChartCandleV2 {
            time: current.bucket_ts,
            open: current.open,
            high: current.high,
            low: current.low,
            close: current.close,
            volume: current.volume,
        };

        overlay_external_live_chart_candle(request, candles, current, open_bucket_ts)
    }

    async fn normalize_chart_units_for_market_profile(
        &self,
        market_profile: &TokenMarketProfile,
        source: ChartSource,
        candles: Vec<ChartCandleV2>,
    ) -> Vec<ChartCandleV2> {
        if !market_profile.is_external_spl() || source != ChartSource::Internal {
            return candles;
        }

        let sol_usd_price = self
            .token_stats_resolver
            .get_sol_usd_price("chart_v2_internal_external_normalize")
            .await;
        match convert_chart_candles_from_sol_to_usd(candles.clone(), sol_usd_price) {
            Some(converted) => converted,
            None => {
                tracing::warn!(
                    source = source.as_str(),
                    sol_usd_price,
                    "Failed to convert external internal-source chart candles from SOL to USD"
                );
                candles
            }
        }
    }

    async fn resolve_market_profile(&self, token_mint: &str) -> TokenMarketProfile {
        #[cfg(test)]
        if let Some(profile) = self.test_market_profile.clone() {
            return profile;
        }

        let policy = match &self.trade_v2_queries {
            Some(trade_v2_queries) => match trade_v2_queries.get_token_policy(token_mint).await {
                Ok(policy) => policy,
                Err(error) => {
                    tracing::warn!(
                        error = %error,
                        token_mint = %token_mint,
                        "Failed to fetch token policy for chart source routing"
                    );
                    None
                }
            },
            None => None,
        };

        let pool_exists = match &self.virtual_pool_queries {
            Some(virtual_pool_queries) => virtual_pool_queries
                .get_pool_by_token(token_mint)
                .await
                .map(|pool| pool.is_some())
                .unwrap_or(false),
            None => false,
        };

        build_market_profile(
            policy.as_ref(),
            pool_exists,
            &self.majors_allowlist,
            &self.owned_read_allowlist,
            token_mint,
        )
    }

    async fn external_stream_warm(&self, token_mint: &str, interval_ms: i64) -> bool {
        let Some(trading_cache) = self.trading_cache.as_ref() else {
            return false;
        };

        if matches!(
            trading_cache
                .external_ohlc
                .get_current_candle(token_mint, interval_ms)
                .await,
            Ok(Some(_))
        ) {
            return true;
        }

        matches!(
            trading_cache
                .external_ohlc
                .get_candles(token_mint, interval_ms, 1)
                .await,
            Ok(candles) if !candles.is_empty()
        )
    }

    async fn cache_result(
        &self,
        request: &ChartHistoryRequestV2,
        is_hot: bool,
        result: &ChartHistoryResultV2,
    ) {
        let Some(cache_client) = self.cache_client.as_ref() else {
            return;
        };

        let payload = CachedChartHistoryV2 {
            token_mint: result.token_mint.clone(),
            interval_label: result.interval_label.clone(),
            interval_ms: result.interval_ms,
            candles: result.candles.clone(),
            market_cap_usd: result.market_cap_usd.clone(),
            volume: result.volume.clone(),
            volume_24h: result.volume_24h.clone(),
            ath_usd: result.ath_usd.clone(),
            rolling_change: result.rolling_change.clone(),
            source: result.source,
            as_of_ts: result.as_of_ts,
            freshness_ms: result.freshness_ms,
            stale: result.stale,
            quality: result.quality,
        };

        let ttl_secs = if is_hot {
            self.hot_cache_ttl_secs
        } else {
            self.cold_cache_ttl_secs
        };

        let key = normalized_chart_cache_key(request);
        if let Err(e) = cache_client
            .set(&key, &payload, Duration::from_secs(ttl_secs))
            .await
        {
            tracing::debug!(error = %e, key = %key, "Failed to cache v2 chart response");
        }
    }

    async fn is_reconciling_window(&self, token_mint: &str, interval_ms: i64) -> bool {
        let Some(cache_client) = self.cache_client.as_ref() else {
            return false;
        };

        let key = reconciling_marker_key(token_mint, interval_ms);
        match cache_client.get::<bool>(&key).await {
            Ok(Some(value)) => value,
            _ => false,
        }
    }

    pub async fn mark_reconciling_window(&self, token_mint: &str, interval_ms: i64, ttl_secs: u64) {
        let Some(cache_client) = self.cache_client.as_ref() else {
            return;
        };

        let key = reconciling_marker_key(token_mint, interval_ms);
        if let Err(e) = cache_client
            .set(&key, &true, Duration::from_secs(ttl_secs.max(1)))
            .await
        {
            tracing::debug!(error = %e, key = %key, "Failed to mark reconciling window");
        }
    }

    pub async fn clear_reconciling_window(&self, token_mint: &str, interval_ms: i64) {
        let Some(cache_client) = self.cache_client.as_ref() else {
            return;
        };

        let key = reconciling_marker_key(token_mint, interval_ms);
        let _ = cache_client.delete(&key).await;
    }
}

pub fn validate_chart_request(request: &ChartHistoryRequestV2) -> Result<(), AppError> {
    if request.token_mint.len() < 32 || request.token_mint.len() > 44 {
        return Err(AppError::BadRequest(
            "Token mint must be 32-44 characters".to_string(),
        ));
    }

    if request.limit < 1 || request.limit > 1000 {
        return Err(AppError::BadRequest(
            "limit must be between 1 and 1000".to_string(),
        ));
    }

    if let (Some(from), Some(to)) = (request.from, request.to) {
        if from > to {
            return Err(AppError::BadRequest(
                "'from' must be less than 'to'".to_string(),
            ));
        }
        if to - from > MAX_TIME_WINDOW_MS {
            return Err(AppError::BadRequest(
                "Time window cannot exceed 180 days".to_string(),
            ));
        }
    }

    Ok(())
}

pub fn normalized_window_fragment(request: &ChartHistoryRequestV2) -> String {
    match (request.from, request.to) {
        (Some(from), Some(to)) => format!("range:{from}:{to}:limit:{}", request.limit),
        (Some(from), None) => format!("range:{from}:open:limit:{}", request.limit),
        (None, Some(to)) => format!("range:open:{to}:limit:{}", request.limit),
        (None, None) => format!("limit:{}", request.limit),
    }
}

pub fn normalized_chart_cache_key(request: &ChartHistoryRequestV2) -> String {
    let window = normalized_window_fragment(request);
    format!(
        "{}:{}:{}:{}",
        cluster_scoped_prefix("chart:v2"),
        request.token_mint,
        request.interval_ms,
        window
    )
}

pub fn reconciling_marker_key(token_mint: &str, interval_ms: i64) -> String {
    format!(
        "{}:{token_mint}:{interval_ms}",
        cluster_scoped_prefix("chart:v2:reconciling")
    )
}

pub(crate) fn interval_label_from_ms(interval_ms: i64) -> &'static str {
    match interval_ms {
        1_000 => "1s",
        60_000 => "1m",
        300_000 => "5m",
        900_000 => "15m",
        3_600_000 => "1h",
        14_400_000 => "4h",
        86_400_000 => "1d",
        604_800_000 => "7d",
        _ => "1m",
    }
}

fn filter_and_limit_chart_candles(
    mut candles: Vec<ChartCandleV2>,
    request: &ChartHistoryRequestV2,
) -> Vec<ChartCandleV2> {
    candles.retain(|candle| request.from.map(|from| candle.time >= from).unwrap_or(true));
    candles.retain(|candle| request.to.map(|to| candle.time <= to).unwrap_or(true));
    candles.sort_by_key(|candle| candle.time);
    if candles.len() > request.limit as usize {
        candles = candles.split_off(candles.len() - request.limit as usize);
    }
    candles
}

fn sum_chart_candle_volumes(candles: &[ChartCandleV2]) -> String {
    let total = candles.iter().fold(Decimal::ZERO, |acc, candle| {
        acc + parse_decimal(&candle.volume).unwrap_or(Decimal::ZERO)
    });

    format_decimal(total)
}

fn aggregate_chart_candles_by_interval(
    candles: &[ChartCandleV2],
    interval_ms: i64,
) -> Result<Vec<ChartCandleV2>, AppError> {
    if candles.is_empty() {
        return Ok(Vec::new());
    }

    let mut sorted = candles.to_vec();
    sorted.sort_by_key(|candle| candle.time);

    let mut aggregated = Vec::new();
    let mut current_bucket_ts: Option<i64> = None;
    let mut open = Decimal::ZERO;
    let mut high = Decimal::ZERO;
    let mut low = Decimal::ZERO;
    let mut close = Decimal::ZERO;
    let mut volume = Decimal::ZERO;

    for candle in sorted {
        let bucket_ts = (candle.time / interval_ms) * interval_ms;
        let candle_open = parse_decimal(&candle.open).ok_or_else(|| {
            AppError::Internal(format!(
                "Invalid candle open during aggregation: {}",
                candle.open
            ))
        })?;
        let candle_high = parse_decimal(&candle.high).ok_or_else(|| {
            AppError::Internal(format!(
                "Invalid candle high during aggregation: {}",
                candle.high
            ))
        })?;
        let candle_low = parse_decimal(&candle.low).ok_or_else(|| {
            AppError::Internal(format!(
                "Invalid candle low during aggregation: {}",
                candle.low
            ))
        })?;
        let candle_close = parse_decimal(&candle.close).ok_or_else(|| {
            AppError::Internal(format!(
                "Invalid candle close during aggregation: {}",
                candle.close
            ))
        })?;
        let candle_volume = parse_decimal(&candle.volume).unwrap_or(Decimal::ZERO);

        match current_bucket_ts {
            Some(current_bucket) if current_bucket == bucket_ts => {
                high = high.max(candle_high);
                low = low.min(candle_low);
                close = candle_close;
                volume += candle_volume;
            }
            Some(current_bucket) => {
                aggregated.push(ChartCandleV2 {
                    time: current_bucket,
                    open: format_decimal(open),
                    high: format_decimal(high),
                    low: format_decimal(low),
                    close: format_decimal(close),
                    volume: format_decimal(volume),
                });
                current_bucket_ts = Some(bucket_ts);
                open = candle_open;
                high = candle_high;
                low = candle_low;
                close = candle_close;
                volume = candle_volume;
            }
            None => {
                current_bucket_ts = Some(bucket_ts);
                open = candle_open;
                high = candle_high;
                low = candle_low;
                close = candle_close;
                volume = candle_volume;
            }
        }
    }

    if let Some(current_bucket) = current_bucket_ts {
        aggregated.push(ChartCandleV2 {
            time: current_bucket,
            open: format_decimal(open),
            high: format_decimal(high),
            low: format_decimal(low),
            close: format_decimal(close),
            volume: format_decimal(volume),
        });
    }

    Ok(aggregated)
}

fn parse_decimal(value: &str) -> Option<Decimal> {
    Decimal::from_str(value).ok()
}

fn format_decimal(value: Decimal) -> String {
    value.normalize().to_string()
}

fn percent_change(current: Decimal, reference: Decimal) -> Decimal {
    if reference.is_zero() {
        Decimal::ZERO
    } else {
        ((current - reference) / reference) * Decimal::from(100)
    }
}

fn compute_rolling_change<T, FTime, FOpen, FClose>(
    candles: &[T],
    basis: &str,
    time: FTime,
    open: FOpen,
    close: FClose,
) -> Option<RollingChangeData>
where
    FTime: Fn(&T) -> i64,
    FOpen: Fn(&T) -> &str,
    FClose: Fn(&T) -> &str,
{
    let first = candles.iter().min_by_key(|c| time(c))?;
    let last = candles.iter().max_by_key(|c| time(c))?;

    let reference_price = parse_decimal(open(first))?;
    let current_price = parse_decimal(close(last))?;
    let absolute_change = current_price - reference_price;

    Some(RollingChangeData {
        basis: basis.to_string(),
        start_bucket_ts: time(first),
        end_bucket_ts: time(last),
        reference_price: format_decimal(reference_price),
        current_price: format_decimal(current_price),
        absolute_change: format_decimal(absolute_change),
        percent_change: format_decimal(percent_change(current_price, reference_price)),
    })
}

pub(crate) fn compute_rolling_change_from_chart_candles(
    candles: &[ChartCandleV2],
    basis: &str,
) -> Option<RollingChangeData> {
    compute_rolling_change(candles, basis, |c| c.time, |c| &c.open, |c| &c.close)
}

pub(crate) fn compute_rolling_change_from_ohlc_candles(
    candles: &[OhlcCandleData],
    basis: &str,
) -> Option<RollingChangeData> {
    compute_rolling_change(
        candles,
        basis,
        |c| c.bucket_ts,
        |c| &c.open,
        |c| {
            c.optimistic
                .as_ref()
                .map(|optimistic| optimistic.display_close.as_str())
                .unwrap_or(c.close.as_str())
        },
    )
}

fn derive_freshness_ms(candles: &[ChartCandleV2], as_of_ts: i64) -> i64 {
    let Some(latest_ts) = candles.iter().map(|c| c.time).max() else {
        return i64::MAX;
    };

    as_of_ts.saturating_sub(latest_ts).max(0)
}

pub(crate) fn parse_solana_tracker_candles(
    payload: &Value,
) -> Result<Vec<ChartCandleV2>, AppError> {
    let raw_candles = if let Some(array) = payload.as_array() {
        array.to_vec()
    } else if let Some(array) = payload.get("oclhv").and_then(Value::as_array) {
        array.to_vec()
    } else if let Some(array) = payload.get("data").and_then(Value::as_array) {
        array.to_vec()
    } else if let Some(array) = payload.get("candles").and_then(Value::as_array) {
        array.to_vec()
    } else {
        return Err(AppError::Internal(
            "Solana Tracker payload missing candle array".to_string(),
        ));
    };

    let mut candles = Vec::with_capacity(raw_candles.len());
    for candle in raw_candles {
        let time = read_i64_field(&candle, &["time", "t", "bucket_ts", "timestamp"])
            .ok_or_else(|| AppError::Internal("Solana Tracker candle missing time".to_string()))?;
        let time = normalize_tracker_timestamp_ms(time);

        let open = read_num_str_field(&candle, &["open", "o"])
            .ok_or_else(|| AppError::Internal("Solana Tracker candle missing open".to_string()))?;
        let high = read_num_str_field(&candle, &["high", "h"])
            .ok_or_else(|| AppError::Internal("Solana Tracker candle missing high".to_string()))?;
        let low = read_num_str_field(&candle, &["low", "l"])
            .ok_or_else(|| AppError::Internal("Solana Tracker candle missing low".to_string()))?;
        let close = read_num_str_field(&candle, &["close", "c"])
            .ok_or_else(|| AppError::Internal("Solana Tracker candle missing close".to_string()))?;
        let volume =
            read_num_str_field(&candle, &["volume", "v"]).unwrap_or_else(|| "0".to_string());

        candles.push(ChartCandleV2 {
            time,
            open,
            high,
            low,
            close,
            volume,
        });
    }

    candles.sort_by_key(|c| c.time);
    Ok(candles)
}

fn normalize_tracker_timestamp_ms(timestamp: i64) -> i64 {
    if timestamp > 0 && timestamp < 1_000_000_000_000 {
        timestamp.saturating_mul(1000)
    } else {
        timestamp
    }
}

fn read_i64_field(value: &Value, keys: &[&str]) -> Option<i64> {
    for key in keys {
        let candidate = value.get(*key)?;
        if let Some(v) = candidate.as_i64() {
            return Some(v);
        }
        if let Some(v) = candidate.as_u64() {
            return i64::try_from(v).ok();
        }
        if let Some(v) = candidate.as_str().and_then(|raw| raw.parse::<i64>().ok()) {
            return Some(v);
        }
    }
    None
}

fn read_num_str_field(value: &Value, keys: &[&str]) -> Option<String> {
    for key in keys {
        let Some(candidate) = value.get(*key) else {
            continue;
        };

        if let Some(raw) = candidate.as_str() {
            return Some(raw.to_string());
        }
        if let Some(raw) = candidate.as_i64() {
            return Some(raw.to_string());
        }
        if let Some(raw) = candidate.as_u64() {
            return Some(raw.to_string());
        }
        if let Some(raw) = candidate.as_f64() {
            return Some(raw.to_string());
        }
    }
    None
}

pub async fn run_chart_drift_reconciliation_loop(context: ChartReadContext) {
    let enabled = std::env::var("CHART_V2_DRIFT_RECONCILIATION_ENABLED")
        .map(|raw| {
            matches!(
                raw.to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(true);
    if !enabled {
        tracing::info!("Chart v2 drift reconciliation loop disabled");
        return;
    }

    let interval_secs = std::env::var("CHART_V2_DRIFT_INTERVAL_SECS")
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .unwrap_or(300)
        .max(30);
    let token_limit = std::env::var("CHART_V2_DRIFT_TOKEN_LIMIT")
        .ok()
        .and_then(|raw| raw.parse::<i64>().ok())
        .unwrap_or(200)
        .clamp(1, 2000);

    let router = context.router;

    tracing::info!(
        interval_secs,
        token_limit,
        "Chart v2 drift reconciliation loop started"
    );

    let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs));
    loop {
        ticker.tick().await;

        let Some(trade_v2_queries) = router.trade_v2_queries.as_ref() else {
            tracing::warn!("Trade v2 queries unavailable for drift reconciliation loop");
            continue;
        };

        let cold_tokens = match trade_v2_queries.list_cold_active_tokens(token_limit).await {
            Ok(tokens) => tokens,
            Err(e) => {
                tracing::warn!(error = %e, "Failed to load cold token list for drift reconciliation");
                continue;
            }
        };

        if cold_tokens.is_empty() {
            continue;
        }

        let now_ms = Utc::now().timestamp_millis();
        let window_from = now_ms.saturating_sub(60 * 60 * 1000);

        for token_mint in cold_tokens {
            let request = ChartHistoryRequestV2 {
                token_mint: token_mint.clone(),
                interval_label: "1m".to_string(),
                interval_ms: 60_000,
                from: Some(window_from),
                to: Some(now_ms),
                limit: 200,
            };

            let internal = router.internal_source.fetch(&request).await;
            let tracker = router.tracker_http_source.fetch(&request).await;
            let (Ok(internal_candles), Ok(tracker_candles)) = (internal, tracker) else {
                continue;
            };

            if has_drift(&internal_candles, &tracker_candles) {
                router.chart_metrics.record_v2_drift_detection();
                router
                    .mark_reconciling_window(&token_mint, request.interval_ms, interval_secs * 3)
                    .await;

                let result = ChartHistoryResultV2 {
                    token_mint: token_mint.clone(),
                    interval_label: request.interval_label.clone(),
                    interval_ms: request.interval_ms,
                    market_cap_usd: None,
                    volume: sum_chart_candle_volumes(&tracker_candles),
                    volume_24h: None,
                    ath_usd: None,
                    rolling_change: compute_rolling_change_from_chart_candles(
                        &tracker_candles,
                        ROLLING_CHANGE_BASIS_REQUESTED_RANGE,
                    ),
                    candles: tracker_candles,
                    source: ChartSource::SolanaTrackerHttp,
                    as_of_ts: now_ms,
                    freshness_ms: 0,
                    stale: false,
                    quality: ChartQuality::Reconciling,
                };
                router.cache_result(&request, false, &result).await;

                tracing::info!(
                    token_mint = %token_mint,
                    interval_ms = request.interval_ms,
                    "Detected chart source drift; marked reconciling and refreshed cold cache"
                );
            } else {
                router
                    .clear_reconciling_window(&token_mint, request.interval_ms)
                    .await;
            }
        }
    }
}

fn has_drift(internal: &[ChartCandleV2], tracker: &[ChartCandleV2]) -> bool {
    if internal.is_empty() || tracker.is_empty() {
        return false;
    }

    let mut internal_by_ts = HashMap::new();
    for candle in internal {
        internal_by_ts.insert(candle.time, candle);
    }

    for external in tracker {
        let Some(base) = internal_by_ts.get(&external.time) else {
            continue;
        };

        let close_internal = base.close.parse::<f64>().unwrap_or(0.0).abs();
        let close_external = external.close.parse::<f64>().unwrap_or(0.0).abs();
        if close_internal > 0.0 {
            let close_delta = ((close_internal - close_external).abs()) / close_internal;
            if close_delta > DRIFT_CLOSE_THRESHOLD {
                return true;
            }
        }

        let vol_internal = base.volume.parse::<f64>().unwrap_or(0.0).abs();
        let vol_external = external.volume.parse::<f64>().unwrap_or(0.0).abs();
        if vol_internal > 0.0 {
            let volume_delta = ((vol_internal - vol_external).abs()) / vol_internal;
            if volume_delta > DRIFT_VOLUME_THRESHOLD {
                return true;
            }
        }
    }

    false
}

#[cfg(test)]
pub fn policy_is_hot(policy: Option<&TokenPolicy>) -> bool {
    policy.map(|p| p.is_hot).unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    struct MockSource {
        source: ChartSource,
        response: MockResponse,
    }

    enum MockResponse {
        Ok(Vec<ChartCandleV2>),
        Err(String),
    }

    #[async_trait]
    impl ChartDataSource for MockSource {
        fn source(&self) -> ChartSource {
            self.source
        }

        async fn fetch(
            &self,
            _request: &ChartHistoryRequestV2,
        ) -> Result<Vec<ChartCandleV2>, AppError> {
            match &self.response {
                MockResponse::Ok(candles) => Ok(candles.clone()),
                MockResponse::Err(message) => Err(AppError::ServiceUnavailable(message.clone())),
            }
        }
    }

    fn sample_request() -> ChartHistoryRequestV2 {
        ChartHistoryRequestV2 {
            token_mint: "11111111111111111111111111111111".to_string(),
            interval_label: "1m".to_string(),
            interval_ms: 60_000,
            from: None,
            to: None,
            limit: 50,
        }
    }

    fn sample_candle(ts: i64) -> ChartCandleV2 {
        ChartCandleV2 {
            time: ts,
            open: "1".to_string(),
            high: "2".to_string(),
            low: "1".to_string(),
            close: "2".to_string(),
            volume: "10".to_string(),
        }
    }

    fn chart_candle(ts: i64, open: &str, close: &str) -> ChartCandleV2 {
        ChartCandleV2 {
            time: ts,
            open: open.to_string(),
            high: close.to_string(),
            low: open.to_string(),
            close: close.to_string(),
            volume: "10".to_string(),
        }
    }

    fn test_external_live_hub() -> Arc<ExternalLiveHub> {
        Arc::new(ExternalLiveHub::new())
    }

    #[test]
    fn normalized_cache_key_uses_token_interval_and_window() {
        let req = ChartHistoryRequestV2 {
            token_mint: "mint".to_string(),
            interval_label: "1m".to_string(),
            interval_ms: 60_000,
            from: Some(1000),
            to: Some(2000),
            limit: 300,
        };
        let key = normalized_chart_cache_key(&req);
        assert!(key.contains("mint"));
        assert!(key.contains("60000"));
        assert!(key.contains("range:1000:2000"));
    }

    #[test]
    fn validate_chart_request_accepts_180_day_window() {
        let request = ChartHistoryRequestV2 {
            token_mint: "11111111111111111111111111111111".to_string(),
            interval_label: "7d".to_string(),
            interval_ms: INTERVAL_7D_MS,
            from: Some(0),
            to: Some(MAX_TIME_WINDOW_MS),
            limit: 26,
        };

        validate_chart_request(&request).expect("180 day window should be valid");
    }

    #[test]
    fn validate_chart_request_rejects_windows_over_180_days() {
        let request = ChartHistoryRequestV2 {
            token_mint: "11111111111111111111111111111111".to_string(),
            interval_label: "7d".to_string(),
            interval_ms: INTERVAL_7D_MS,
            from: Some(0),
            to: Some(MAX_TIME_WINDOW_MS + 1),
            limit: 27,
        };

        let error = validate_chart_request(&request).expect_err("window should be rejected");
        match error {
            AppError::BadRequest(message) => {
                assert!(message.contains("180 days"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn metadata_freshness_is_derived_from_latest_candle() {
        let candles = vec![
            ChartCandleV2 {
                time: 1_000,
                open: "1".to_string(),
                high: "1".to_string(),
                low: "1".to_string(),
                close: "1".to_string(),
                volume: "1".to_string(),
            },
            ChartCandleV2 {
                time: 2_000,
                open: "1".to_string(),
                high: "1".to_string(),
                low: "1".to_string(),
                close: "1".to_string(),
                volume: "1".to_string(),
            },
        ];

        assert_eq!(derive_freshness_ms(&candles, 5_000), 3_000);
    }

    #[test]
    fn rolling_change_returns_none_for_empty_chart_candles() {
        assert!(compute_rolling_change_from_chart_candles(
            &[],
            ROLLING_CHANGE_BASIS_REQUESTED_RANGE,
        )
        .is_none());
    }

    #[test]
    fn rolling_change_uses_single_candle_open_and_close() {
        let rolling_change = compute_rolling_change_from_chart_candles(
            &[chart_candle(1_000, "10", "12")],
            ROLLING_CHANGE_BASIS_REQUESTED_RANGE,
        )
        .expect("single candle should yield rolling change");

        assert_eq!(rolling_change.start_bucket_ts, 1_000);
        assert_eq!(rolling_change.end_bucket_ts, 1_000);
        assert_eq!(rolling_change.reference_price, "10");
        assert_eq!(rolling_change.current_price, "12");
        assert_eq!(rolling_change.absolute_change, "2");
        assert_eq!(rolling_change.percent_change, "20");
    }

    #[test]
    fn rolling_change_uses_oldest_open_and_latest_close() {
        let rolling_change = compute_rolling_change_from_chart_candles(
            &[
                chart_candle(2_000, "11", "14"),
                chart_candle(1_000, "10", "13"),
                chart_candle(3_000, "14", "15"),
            ],
            ROLLING_CHANGE_BASIS_REQUESTED_RANGE,
        )
        .expect("multiple candles should yield rolling change");

        assert_eq!(rolling_change.start_bucket_ts, 1_000);
        assert_eq!(rolling_change.end_bucket_ts, 3_000);
        assert_eq!(rolling_change.reference_price, "10");
        assert_eq!(rolling_change.current_price, "15");
        assert_eq!(rolling_change.absolute_change, "5");
        assert_eq!(rolling_change.percent_change, "50");
    }

    #[test]
    fn rolling_change_uses_zero_percent_when_reference_price_is_zero() {
        let rolling_change = compute_rolling_change_from_chart_candles(
            &[
                chart_candle(1_000, "0", "12"),
                chart_candle(2_000, "12", "15"),
            ],
            ROLLING_CHANGE_BASIS_REQUESTED_RANGE,
        )
        .expect("zero reference should still yield rolling change");

        assert_eq!(rolling_change.reference_price, "0");
        assert_eq!(rolling_change.current_price, "15");
        assert_eq!(rolling_change.absolute_change, "15");
        assert_eq!(rolling_change.percent_change, "0");
    }

    #[test]
    fn policy_hot_selection_uses_token_policy_is_hot() {
        let policy = TokenPolicy {
            mint: "mint".to_string(),
            symbol: None,
            name: None,
            decimals: None,
            image_url: None,
            tradability_status: "active".to_string(),
            unsupported_reason: None,
            risk_flags: Value::Array(vec![]),
            provider_flags: Value::Object(serde_json::Map::new()),
            is_hot: true,
            market_mode: "external_spl".to_string(),
            launchpad_source: None,
            execution_provider: "jupiter".to_string(),
            data_provider: "tracker_stream".to_string(),
            execution_tier: "hot".to_string(),
            data_tier: "hot".to_string(),
            read_provider: "fallback".to_string(),
            read_tier: "cold".to_string(),
            primary_pair_id: Some("mint".to_string()),
            home_feed_hot: false,
            manual_hot_override: None,
            manual_override_updated_at: None,
            source: "manual".to_string(),
            created_at: Utc::now(),
            updated_at: Utc::now(),
        };

        assert!(policy_is_hot(Some(&policy)));
        assert!(!policy_is_hot(None));
    }

    #[test]
    fn drift_detection_flags_close_and_volume_breaches() {
        let baseline = vec![ChartCandleV2 {
            time: 1,
            open: "100".to_string(),
            high: "100".to_string(),
            low: "100".to_string(),
            close: "100".to_string(),
            volume: "100".to_string(),
        }];

        let close_drift = vec![ChartCandleV2 {
            time: 1,
            open: "100".to_string(),
            high: "100".to_string(),
            low: "100".to_string(),
            close: "120".to_string(),
            volume: "100".to_string(),
        }];
        assert!(has_drift(&baseline, &close_drift));

        let volume_drift = vec![ChartCandleV2 {
            time: 1,
            open: "100".to_string(),
            high: "100".to_string(),
            low: "100".to_string(),
            close: "100".to_string(),
            volume: "200".to_string(),
        }];
        assert!(has_drift(&baseline, &volume_drift));
    }

    #[test]
    fn drift_detection_respects_threshold_boundaries() {
        let baseline = vec![ChartCandleV2 {
            time: 1,
            open: "100".to_string(),
            high: "100".to_string(),
            low: "100".to_string(),
            close: "100".to_string(),
            volume: "100".to_string(),
        }];

        let close_exact_boundary = vec![ChartCandleV2 {
            time: 1,
            open: "100".to_string(),
            high: "100".to_string(),
            low: "100".to_string(),
            close: "101.5".to_string(),
            volume: "100".to_string(),
        }];
        assert!(!has_drift(&baseline, &close_exact_boundary));

        let close_above_boundary = vec![ChartCandleV2 {
            time: 1,
            open: "100".to_string(),
            high: "100".to_string(),
            low: "100".to_string(),
            close: "101.6".to_string(),
            volume: "100".to_string(),
        }];
        assert!(has_drift(&baseline, &close_above_boundary));

        let volume_exact_boundary = vec![ChartCandleV2 {
            time: 1,
            open: "100".to_string(),
            high: "100".to_string(),
            low: "100".to_string(),
            close: "100".to_string(),
            volume: "105".to_string(),
        }];
        assert!(!has_drift(&baseline, &volume_exact_boundary));

        let volume_above_boundary = vec![ChartCandleV2 {
            time: 1,
            open: "100".to_string(),
            high: "100".to_string(),
            low: "100".to_string(),
            close: "100".to_string(),
            volume: "106".to_string(),
        }];
        assert!(has_drift(&baseline, &volume_above_boundary));
    }

    #[test]
    fn tracker_failure_class_parsing_works() {
        let err = build_tracker_error(SolanaTrackerFailureClass::Timeout, "request timed out");
        assert_eq!(
            parse_tracker_failure_class(&err).as_deref(),
            Some("timeout")
        );

        let malformed = AppError::ServiceUnavailable("other error".to_string());
        assert!(parse_tracker_failure_class(&malformed).is_none());
    }

    #[test]
    fn internal_merge_prefers_recent_redis_history_and_current_candle() {
        let request = ChartHistoryRequestV2 {
            token_mint: "mint".to_string(),
            interval_label: "1m".to_string(),
            interval_ms: 60_000,
            from: None,
            to: None,
            limit: 10,
        };

        let merged = merge_recent_redis_candles(
            &request,
            vec![
                chart_candle(60_000, "1", "2"),
                chart_candle(120_000, "2", "3"),
                chart_candle(180_000, "3", "4"),
            ],
            vec![
                chart_candle(120_000, "2", "9"),
                chart_candle(180_000, "9", "10"),
            ],
            Some(chart_candle(240_000, "10", "11")),
        );

        assert_eq!(
            merged.iter().map(|candle| candle.time).collect::<Vec<_>>(),
            vec![60_000, 120_000, 180_000, 240_000]
        );
        assert_eq!(merged[1].close, "9");
        assert_eq!(merged[2].close, "10");
        assert_eq!(merged[3].close, "11");
    }

    #[test]
    fn internal_merge_applies_window_and_limit_after_overlaying_redis() {
        let request = ChartHistoryRequestV2 {
            token_mint: "mint".to_string(),
            interval_label: "1m".to_string(),
            interval_ms: 60_000,
            from: Some(120_000),
            to: Some(300_000),
            limit: 3,
        };

        let merged = merge_recent_redis_candles(
            &request,
            vec![
                chart_candle(60_000, "1", "2"),
                chart_candle(120_000, "2", "3"),
                chart_candle(180_000, "3", "4"),
                chart_candle(240_000, "4", "5"),
            ],
            vec![
                chart_candle(180_000, "3", "8"),
                chart_candle(240_000, "8", "9"),
            ],
            Some(chart_candle(300_000, "9", "10")),
        );

        assert_eq!(
            merged.iter().map(|candle| candle.time).collect::<Vec<_>>(),
            vec![180_000, 240_000, 300_000]
        );
        assert_eq!(merged[0].close, "8");
        assert_eq!(merged[1].close, "9");
        assert_eq!(merged[2].close, "10");
    }

    #[test]
    fn external_tracker_history_merges_internal_fast_path_overlay() {
        let request = ChartHistoryRequestV2 {
            token_mint: "mint".to_string(),
            interval_label: "1m".to_string(),
            interval_ms: 60_000,
            from: None,
            to: None,
            limit: 10,
        };
        let profile = TokenMarketProfile::external_spl(
            "tracker_stream",
            "cold",
            "cold",
            "fallback",
            "cold",
            None,
        );

        let merged = merge_external_primary_with_internal_fast_path(
            &profile,
            ChartSource::SolanaTrackerStream,
            &request,
            vec![
                chart_candle(60_000, "1", "2"),
                chart_candle(120_000, "2", "3"),
            ],
            vec![chart_candle(120_000, "2", "9")],
            Some(chart_candle(180_000, "9", "10")),
        );

        assert_eq!(
            merged.iter().map(|candle| candle.time).collect::<Vec<_>>(),
            vec![60_000, 120_000, 180_000]
        );
        assert_eq!(merged[1].close, "9");
        assert_eq!(merged[2].close, "10");
    }

    #[test]
    fn overlay_external_live_chart_candle_keeps_only_latest_open_bucket() {
        let request = ChartHistoryRequestV2 {
            token_mint: "mint".to_string(),
            interval_label: "1m".to_string(),
            interval_ms: 60_000,
            from: None,
            to: None,
            limit: 2,
        };

        let overlaid = overlay_external_live_chart_candle(
            &request,
            vec![
                chart_candle(60_000, "1", "2"),
                chart_candle(120_000, "2", "3"),
            ],
            chart_candle(180_000, "3", "4"),
            180_000,
        );

        assert_eq!(
            overlaid
                .iter()
                .map(|candle| candle.time)
                .collect::<Vec<_>>(),
            vec![120_000, 180_000]
        );
        assert_eq!(overlaid[1].close, "4");
    }

    #[test]
    fn overlay_external_live_chart_candle_ignores_stale_bucket() {
        let request = ChartHistoryRequestV2 {
            token_mint: "mint".to_string(),
            interval_label: "1m".to_string(),
            interval_ms: 60_000,
            from: None,
            to: None,
            limit: 3,
        };

        let original = vec![
            chart_candle(60_000, "1", "2"),
            chart_candle(120_000, "2", "3"),
        ];
        let overlaid = overlay_external_live_chart_candle(
            &request,
            original.clone(),
            chart_candle(120_000, "9", "10"),
            180_000,
        );

        assert_eq!(overlaid, original);
    }

    #[test]
    fn tracker_history_query_requests_usd_currency() {
        let query = build_tracker_history_query(&ChartHistoryRequestV2 {
            token_mint: "mint".to_string(),
            interval_label: "1m".to_string(),
            interval_ms: 60_000,
            from: Some(120_000),
            to: Some(180_000),
            limit: 10,
        });

        assert!(query.contains(&("currency".to_string(), "usd".to_string())));
        assert!(query.contains(&("time_from".to_string(), "120".to_string())));
        assert!(query.contains(&("time_to".to_string(), "180".to_string())));
    }

    fn external_price_references(price_sol: &str, price_usd: &str) -> ExternalPriceReferences {
        ExternalPriceReferences {
            price_sol: Decimal::from_str(price_sol).expect("valid SOL ref"),
            price_usd: Decimal::from_str(price_usd).expect("valid USD ref"),
        }
    }

    #[test]
    fn external_cache_assessment_detects_mixed_units() {
        let references = external_price_references("850", "75000");
        let assessment = assess_external_cache_units(
            &[
                chart_candle(1_000, "840", "860"),
                chart_candle(2_000, "74900", "75100"),
            ],
            &references,
        );

        assert_eq!(assessment.kind, ExternalCacheUnitAssessmentKind::Mixed);
        assert_eq!(assessment.sol_count, 1);
        assert_eq!(assessment.usd_count, 1);
        assert_eq!(assessment.unknown_count, 0);
    }

    #[test]
    fn external_cache_assessment_detects_legacy_sol_series() {
        let references = external_price_references("850", "75000");
        let assessment = assess_external_cache_units(
            &[
                chart_candle(1_000, "840", "860"),
                chart_candle(2_000, "855", "865"),
            ],
            &references,
        );

        assert_eq!(assessment.kind, ExternalCacheUnitAssessmentKind::LegacySol);
        assert_eq!(assessment.sol_count, 2);
        assert_eq!(assessment.usd_count, 0);
    }

    #[test]
    fn external_cache_assessment_leaves_clean_usd_series_unchanged() {
        let references = external_price_references("850", "75000");
        let assessment = assess_external_cache_units(
            &[
                chart_candle(1_000, "74900", "75000"),
                chart_candle(2_000, "75100", "75200"),
            ],
            &references,
        );

        assert_eq!(assessment.kind, ExternalCacheUnitAssessmentKind::Clean);
        assert_eq!(assessment.usd_count, 2);
        assert_eq!(assessment.sol_count, 0);
    }

    #[test]
    fn external_price_unit_classification_marks_invalid_values_unknown() {
        let references = external_price_references("850", "75000");
        assert_eq!(
            classify_external_price_unit("not-a-number", &references),
            ExternalPriceUnit::Unknown
        );
    }

    #[test]
    fn convert_chart_candles_from_sol_to_usd_converts_all_price_fields() {
        let converted = convert_chart_candles_from_sol_to_usd(
            vec![ChartCandleV2 {
                time: 1_000,
                open: "1".to_string(),
                high: "2".to_string(),
                low: "0.5".to_string(),
                close: "1.5".to_string(),
                volume: "10".to_string(),
            }],
            150.0,
        )
        .expect("conversion should succeed");

        assert_eq!(converted[0].open, "150");
        assert_eq!(converted[0].high, "300");
        assert_eq!(converted[0].low, "75");
        assert_eq!(converted[0].close, "225");
        assert_eq!(converted[0].volume, "10");
    }

    #[test]
    fn convert_chart_candles_from_sol_to_usd_rejects_invalid_sol_price() {
        assert!(convert_chart_candles_from_sol_to_usd(vec![sample_candle(1_000)], 0.0).is_none());
    }

    #[test]
    fn solana_tracker_parser_accepts_data_array_shape() {
        let payload = serde_json::json!({
            "data": [
                {
                    "time": 1_700_000_000_000i64,
                    "open": "1",
                    "high": "2",
                    "low": "1",
                    "close": "2",
                    "volume": "10"
                }
            ]
        });

        let parsed = parse_solana_tracker_candles(&payload).expect("parser should accept data[]");
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].time, 1_700_000_000_000i64);
        assert_eq!(parsed[0].close, "2");
    }

    #[test]
    fn solana_tracker_parser_normalizes_second_timestamps_to_ms() {
        let payload = serde_json::json!({
            "data": [
                {
                    "time": 1_700_000_000i64,
                    "open": "1",
                    "high": "2",
                    "low": "1",
                    "close": "2",
                    "volume": "10"
                }
            ]
        });

        let parsed =
            parse_solana_tracker_candles(&payload).expect("parser should normalize seconds");
        assert_eq!(parsed[0].time, 1_700_000_000_000i64);
    }

    #[test]
    fn interval_label_from_ms_supports_7d() {
        assert_eq!(interval_label_from_ms(INTERVAL_7D_MS), "7d");
    }

    #[test]
    fn tracker_interval_label_maps_public_7d_to_upstream_1w() {
        assert_eq!(tracker_interval_label("7d"), "1w");
        assert_eq!(tracker_interval_label("1d"), "1d");
    }

    #[test]
    fn aggregate_chart_candles_by_interval_builds_weekly_candles() {
        let candles = vec![
            chart_candle(0, "10", "11"),
            chart_candle(INTERVAL_1D_MS, "11", "14"),
            chart_candle(2 * INTERVAL_1D_MS, "14", "13"),
            chart_candle(6 * INTERVAL_1D_MS, "13", "15"),
            chart_candle(INTERVAL_7D_MS, "20", "19"),
            chart_candle(INTERVAL_7D_MS + INTERVAL_1D_MS, "19", "21"),
        ];

        let aggregated =
            aggregate_chart_candles_by_interval(&candles, INTERVAL_7D_MS).expect("aggregate");

        assert_eq!(aggregated.len(), 2);
        assert_eq!(aggregated[0].time, 0);
        assert_eq!(aggregated[0].open, "10");
        assert_eq!(aggregated[0].high, "15");
        assert_eq!(aggregated[0].low, "10");
        assert_eq!(aggregated[0].close, "15");
        assert_eq!(aggregated[0].volume, "40");
        assert_eq!(aggregated[1].time, INTERVAL_7D_MS);
        assert_eq!(aggregated[1].open, "20");
        assert_eq!(aggregated[1].high, "21");
        assert_eq!(aggregated[1].low, "19");
        assert_eq!(aggregated[1].close, "21");
        assert_eq!(aggregated[1].volume, "20");
    }

    #[test]
    fn sum_chart_candle_volumes_returns_zero_for_empty() {
        assert_eq!(sum_chart_candle_volumes(&[]), "0");
    }

    #[test]
    fn sum_chart_candle_volumes_uses_only_returned_candles() {
        let request = ChartHistoryRequestV2 {
            token_mint: "mint".to_string(),
            interval_label: "1m".to_string(),
            interval_ms: 60_000,
            from: None,
            to: None,
            limit: 2,
        };
        let filtered = filter_and_limit_chart_candles(
            vec![
                ChartCandleV2 {
                    time: 1_000,
                    open: "1".to_string(),
                    high: "1".to_string(),
                    low: "1".to_string(),
                    close: "1".to_string(),
                    volume: "1".to_string(),
                },
                ChartCandleV2 {
                    time: 2_000,
                    open: "2".to_string(),
                    high: "2".to_string(),
                    low: "2".to_string(),
                    close: "2".to_string(),
                    volume: "2".to_string(),
                },
                ChartCandleV2 {
                    time: 3_000,
                    open: "3".to_string(),
                    high: "3".to_string(),
                    low: "3".to_string(),
                    close: "3".to_string(),
                    volume: "3".to_string(),
                },
            ],
            &request,
        );

        assert_eq!(filtered.len(), 2);
        assert_eq!(sum_chart_candle_volumes(&filtered), "5");
    }

    #[test]
    fn cached_chart_history_round_trips_snapshot_fields() {
        let cached = CachedChartHistoryV2 {
            token_mint: "mint".to_string(),
            interval_label: "1m".to_string(),
            interval_ms: 60_000,
            candles: vec![ChartCandleV2 {
                time: 1_000,
                open: "1".to_string(),
                high: "2".to_string(),
                low: "1".to_string(),
                close: "2".to_string(),
                volume: "10".to_string(),
            }],
            market_cap_usd: Some("123.45".to_string()),
            volume: "10".to_string(),
            volume_24h: Some("42".to_string()),
            ath_usd: Some("200".to_string()),
            rolling_change: None,
            source: ChartSource::Internal,
            as_of_ts: 2_000,
            freshness_ms: 500,
            stale: false,
            quality: ChartQuality::Ok,
        };

        let result = cached.to_result();
        assert_eq!(result.market_cap_usd.as_deref(), Some("123.45"));
        assert_eq!(result.volume, "10");
        assert_eq!(result.volume_24h.as_deref(), Some("42"));
        assert_eq!(result.ath_usd.as_deref(), Some("200"));
    }

    #[tokio::test]
    async fn source_selection_uses_hot_flag_ordering() {
        let metrics = Arc::new(ChartMetrics::new());
        let internal = Arc::new(MockSource {
            source: ChartSource::Internal,
            response: MockResponse::Ok(vec![sample_candle(1_000)]),
        });
        let tracker = Arc::new(MockSource {
            source: ChartSource::SolanaTrackerHttp,
            response: MockResponse::Ok(vec![sample_candle(2_000)]),
        });

        let mut router = ChartRouter::with_sources(
            None,
            None,
            test_external_live_hub(),
            None,
            None,
            None,
            metrics,
            internal.clone(),
            tracker.clone(),
            tracker.clone(),
            10,
            60,
        );
        router.test_market_profile = Some(TokenMarketProfile::stream_native());

        let hot = router
            .get_history_inner(sample_request(), Some(true))
            .await
            .expect("hot route should succeed");
        assert_eq!(hot.source, ChartSource::Internal);
        assert_eq!(hot.candles[0].time, 1_000);

        let cold = router
            .get_history_inner(sample_request(), Some(false))
            .await
            .expect("cold route should succeed");
        assert_eq!(cold.source, ChartSource::SolanaTrackerHttp);
        assert_eq!(cold.candles[0].time, 2_000);
    }

    #[tokio::test]
    async fn external_allowlist_does_not_force_internal_source() {
        let metrics = Arc::new(ChartMetrics::new());
        let internal = Arc::new(MockSource {
            source: ChartSource::Internal,
            response: MockResponse::Ok(vec![sample_candle(1_000)]),
        });
        let tracker_http = Arc::new(MockSource {
            source: ChartSource::SolanaTrackerHttp,
            response: MockResponse::Ok(vec![sample_candle(2_000)]),
        });
        let tracker_stream = Arc::new(MockSource {
            source: ChartSource::SolanaTrackerStream,
            response: MockResponse::Ok(vec![sample_candle(3_000)]),
        });

        let mut router = ChartRouter::with_sources(
            None,
            None,
            test_external_live_hub(),
            None,
            None,
            None,
            metrics,
            internal,
            tracker_http,
            tracker_stream,
            10,
            60,
        );
        router
            .owned_read_allowlist
            .insert("11111111111111111111111111111111".to_string());

        let result = router
            .get_history_inner(sample_request(), None)
            .await
            .expect("external route should succeed");

        assert_eq!(result.source, ChartSource::SolanaTrackerHttp);
        assert_eq!(result.candles[0].time, 2_000);
    }

    #[tokio::test]
    async fn hot_external_major_prefers_tracker_http_without_hot_override() {
        let metrics = Arc::new(ChartMetrics::new());
        let internal = Arc::new(MockSource {
            source: ChartSource::Internal,
            response: MockResponse::Ok(vec![sample_candle(1_000)]),
        });
        let tracker_http = Arc::new(MockSource {
            source: ChartSource::SolanaTrackerHttp,
            response: MockResponse::Ok(vec![sample_candle(2_000)]),
        });
        let tracker_stream = Arc::new(MockSource {
            source: ChartSource::SolanaTrackerStream,
            response: MockResponse::Ok(vec![sample_candle(3_000)]),
        });

        let mut router = ChartRouter::with_sources(
            None,
            None,
            test_external_live_hub(),
            None,
            None,
            None,
            metrics,
            internal,
            tracker_http,
            tracker_stream,
            10,
            60,
        );
        router
            .majors_allowlist
            .insert("11111111111111111111111111111111".to_string());

        let result = router
            .get_history_inner(sample_request(), None)
            .await
            .expect("tracker-http route should succeed");

        assert_eq!(result.source, ChartSource::SolanaTrackerHttp);
        assert_eq!(result.candles[0].time, 2_000);
    }

    #[tokio::test]
    async fn cold_external_defaults_to_tracker_http_without_hot_override() {
        let metrics = Arc::new(ChartMetrics::new());
        let internal = Arc::new(MockSource {
            source: ChartSource::Internal,
            response: MockResponse::Ok(vec![sample_candle(1_000)]),
        });
        let tracker_http = Arc::new(MockSource {
            source: ChartSource::SolanaTrackerHttp,
            response: MockResponse::Ok(vec![sample_candle(2_000)]),
        });
        let tracker_stream = Arc::new(MockSource {
            source: ChartSource::SolanaTrackerStream,
            response: MockResponse::Ok(vec![sample_candle(3_000)]),
        });

        let router = ChartRouter::with_sources(
            None,
            None,
            test_external_live_hub(),
            None,
            None,
            None,
            metrics,
            internal,
            tracker_http,
            tracker_stream,
            10,
            60,
        );

        let result = router
            .get_history_inner(sample_request(), None)
            .await
            .expect("tracker-http route should succeed");

        assert_eq!(result.source, ChartSource::SolanaTrackerHttp);
        assert_eq!(result.candles[0].time, 2_000);
    }

    #[tokio::test]
    async fn cold_fallback_marks_stale_and_degraded() {
        let metrics = Arc::new(ChartMetrics::new());
        let internal = Arc::new(MockSource {
            source: ChartSource::Internal,
            response: MockResponse::Ok(vec![sample_candle(1_000)]),
        });
        let tracker = Arc::new(MockSource {
            source: ChartSource::SolanaTrackerHttp,
            response: MockResponse::Err("tracker unavailable".to_string()),
        });

        let mut router = ChartRouter::with_sources(
            None,
            None,
            test_external_live_hub(),
            None,
            None,
            None,
            metrics,
            internal,
            tracker.clone(),
            tracker,
            10,
            60,
        );
        router.test_market_profile = Some(TokenMarketProfile::stream_native());
        let result = router
            .get_history_inner(sample_request(), Some(false))
            .await
            .expect("fallback route should succeed");

        assert_eq!(result.source, ChartSource::Internal);
        assert!(result.stale);
        assert_eq!(result.quality, ChartQuality::Degraded);
    }

    #[tokio::test]
    async fn both_sources_failed_returns_typed_chart_source_error() {
        let metrics = Arc::new(ChartMetrics::new());
        let internal = Arc::new(MockSource {
            source: ChartSource::Internal,
            response: MockResponse::Err("internal unavailable".to_string()),
        });
        let tracker = Arc::new(MockSource {
            source: ChartSource::SolanaTrackerHttp,
            response: MockResponse::Err("tracker unavailable".to_string()),
        });

        let mut router = ChartRouter::with_sources(
            None,
            None,
            test_external_live_hub(),
            None,
            None,
            None,
            metrics,
            internal,
            tracker.clone(),
            tracker,
            10,
            60,
        );
        router.test_market_profile = Some(TokenMarketProfile::stream_native());
        let err = router
            .get_history_inner(sample_request(), Some(true))
            .await
            .expect_err("both sources should fail");

        match err {
            AppError::ChartSourceUnavailable { class } => {
                assert_eq!(class, "internal_source_unavailable")
            }
            other => panic!("unexpected error variant: {other:?}"),
        }
    }

    #[tokio::test]
    async fn one_second_history_does_not_synthesize_candles_when_source_is_empty() {
        let metrics = Arc::new(ChartMetrics::new());
        let internal = Arc::new(MockSource {
            source: ChartSource::Internal,
            response: MockResponse::Ok(Vec::new()),
        });
        let tracker = Arc::new(MockSource {
            source: ChartSource::SolanaTrackerHttp,
            response: MockResponse::Err("tracker unavailable".to_string()),
        });

        let mut router = ChartRouter::with_sources(
            None,
            None,
            test_external_live_hub(),
            None,
            None,
            None,
            metrics,
            internal,
            tracker.clone(),
            tracker,
            10,
            60,
        );
        router.test_market_profile = Some(TokenMarketProfile::stream_native());
        let mut request = sample_request();
        request.interval_label = "1s".to_string();
        request.interval_ms = 1_000;

        let result = router
            .get_history_inner(request, Some(true))
            .await
            .expect("empty internal history should still succeed");

        assert_eq!(result.source, ChartSource::Internal);
        assert!(result.candles.is_empty());
        assert!(result.rolling_change.is_none());
        assert!(result.stale);
        assert_eq!(result.quality, ChartQuality::Degraded);
    }

    #[tokio::test]
    async fn one_second_history_returns_retained_stale_candles_without_new_trade() {
        let metrics = Arc::new(ChartMetrics::new());
        let internal = Arc::new(MockSource {
            source: ChartSource::Internal,
            response: MockResponse::Ok(vec![sample_candle(1_000)]),
        });
        let tracker = Arc::new(MockSource {
            source: ChartSource::SolanaTrackerHttp,
            response: MockResponse::Err("tracker unavailable".to_string()),
        });

        let mut router = ChartRouter::with_sources(
            None,
            None,
            test_external_live_hub(),
            None,
            None,
            None,
            metrics,
            internal,
            tracker.clone(),
            tracker,
            10,
            60,
        );
        router.test_market_profile = Some(TokenMarketProfile::stream_native());
        let mut request = sample_request();
        request.interval_label = "1s".to_string();
        request.interval_ms = 1_000;

        let result = router
            .get_history_inner(request, Some(true))
            .await
            .expect("retained history should be returned");

        assert_eq!(result.source, ChartSource::Internal);
        assert_eq!(result.candles.len(), 1);
        assert_eq!(result.candles[0].time, 1_000);
        assert!(!result.stale);
        assert_eq!(result.quality, ChartQuality::Ok);
    }
}
