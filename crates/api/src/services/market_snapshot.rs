use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use cache::{cluster_scoped_prefix, CacheClient};
use chrono::Utc;
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};
use trading_stream::{
    MarketSnapshotConsumer, MarketSnapshotConsumerConfig, MarketSnapshotEvent, RedpandaConfig,
};

use crate::services::sol_price::get_sol_price_usd;
use crate::services::trade_latency;
use crate::state::AppState;
use db::{TokenIndexingQueries, TradeIndexingQueries, TradeV2Queries};
use shared::AppError;

const DEFAULT_MARKET_SNAPSHOT_REFRESH_INTERVAL_SECS: u64 = 15;
const DEFAULT_MARKET_SNAPSHOT_TTL_SECS: u64 = 30;
const DEFAULT_MARKET_SNAPSHOT_HOT_LIMIT: i64 = 250;
const DEFAULT_MARKET_SNAPSHOT_TRENDING_LIMIT: i64 = 100;
const DEFAULT_MARKET_SNAPSHOT_STREAM_FLUSH_MS: u64 = 500;
const DEFAULT_MARKET_SNAPSHOT_STREAM_BATCH_SIZE: usize = 256;
const DEFAULT_MARKET_SNAPSHOT_STREAM_TIMEOUT_MS: u64 = 250;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MarketSnapshotPoint {
    pub timestamp: i64,
    pub value: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MarketSnapshot {
    pub token_mint: String,
    pub name: String,
    pub symbol: String,
    pub image_url: String,
    pub market_cap_usd: f64,
    pub price_change_pct_24h: f64,
    pub is_positive: bool,
    pub decimals: u8,
    pub chart_data: Vec<MarketSnapshotPoint>,
    pub current_price_sol: Option<f64>,
    pub current_price_usd: Option<f64>,
    pub total_holders: i64,
    pub source: String,
    pub updated_at_ms: i64,
    #[serde(default)]
    pub freshness_ms: i64,
    #[serde(default)]
    pub stale: bool,
}

#[derive(Clone)]
pub struct MarketSnapshotContext {
    cache_client: Option<Arc<CacheClient>>,
    trading_cache: Option<Arc<cache::TradingCache>>,
    trade_v2_queries: TradeV2Queries,
    token_indexing_queries: TokenIndexingQueries,
    trade_indexing_queries: TradeIndexingQueries,
    refresh_interval: Duration,
    snapshot_ttl: Duration,
    hot_limit: i64,
    trending_limit: i64,
}

impl MarketSnapshotContext {
    pub fn from_state(state: &AppState) -> Self {
        let refresh_interval_secs = std::env::var("MARKET_SNAPSHOT_REFRESH_INTERVAL_SECS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(DEFAULT_MARKET_SNAPSHOT_REFRESH_INTERVAL_SECS)
            .max(1);
        let snapshot_ttl_secs = std::env::var("MARKET_SNAPSHOT_TTL_SECS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(DEFAULT_MARKET_SNAPSHOT_TTL_SECS)
            .max(1);
        let hot_limit = std::env::var("MARKET_SNAPSHOT_HOT_LIMIT")
            .ok()
            .and_then(|raw| raw.parse::<i64>().ok())
            .unwrap_or(DEFAULT_MARKET_SNAPSHOT_HOT_LIMIT)
            .max(1);
        let trending_limit = std::env::var("MARKET_SNAPSHOT_TRENDING_LIMIT")
            .ok()
            .and_then(|raw| raw.parse::<i64>().ok())
            .unwrap_or(DEFAULT_MARKET_SNAPSHOT_TRENDING_LIMIT)
            .max(1);

        Self {
            cache_client: state.cache_client.clone(),
            trading_cache: state.trading_cache.clone(),
            trade_v2_queries: TradeV2Queries::new(state.db_manager.read_pool().clone()),
            token_indexing_queries: state.token_indexing_queries.clone(),
            trade_indexing_queries: state.trade_indexing_queries.clone(),
            refresh_interval: Duration::from_secs(refresh_interval_secs),
            snapshot_ttl: Duration::from_secs(snapshot_ttl_secs),
            hot_limit,
            trending_limit,
        }
    }
}

fn snapshot_key(token_mint: &str) -> String {
    format!("{}:{token_mint}", cluster_scoped_prefix("market_snapshot"))
}

fn is_redis_maxmemory_oom(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        let message = cause.to_string().to_ascii_lowercase();
        message.contains("oom") && message.contains("maxmemory")
    })
}

fn apply_freshness(snapshot: &mut MarketSnapshot, ttl: Duration) {
    let now_ms = Utc::now().timestamp_millis();
    let freshness_ms = now_ms.saturating_sub(snapshot.updated_at_ms).max(0);
    snapshot.freshness_ms = freshness_ms;
    snapshot.stale = freshness_ms > ttl.as_millis() as i64;
}

fn dedupe_token_mints(token_mints: &[String]) -> Vec<String> {
    let mut seen = HashSet::new();
    token_mints
        .iter()
        .filter(|mint| seen.insert((*mint).clone()))
        .cloned()
        .collect()
}

fn redpanda_read_plane_enabled() -> bool {
    std::env::var("TRADING_REDPANDA_ENABLED")
        .map(|value| value.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

fn postgres_backfill_enabled() -> bool {
    std::env::var("READ_MODEL_POSTGRES_BACKFILL_ENABLED")
        .map(|value| value.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

fn snapshot_from_event(event: &MarketSnapshotEvent) -> MarketSnapshot {
    MarketSnapshot {
        token_mint: event.token_mint.clone(),
        name: event.name.clone(),
        symbol: event.symbol.clone(),
        image_url: event.image_url.clone(),
        market_cap_usd: event.market_cap_usd,
        price_change_pct_24h: event.price_change_pct_24h,
        is_positive: event.is_positive,
        decimals: event.decimals,
        chart_data: event
            .chart_data
            .iter()
            .map(|point| MarketSnapshotPoint {
                timestamp: point.timestamp,
                value: point.value,
            })
            .collect(),
        current_price_sol: event.current_price_sol,
        current_price_usd: event.current_price_usd,
        total_holders: event.total_holders,
        source: event.source.clone(),
        updated_at_ms: event.updated_at_ms,
        freshness_ms: 0,
        stale: false,
    }
}

pub async fn get_cached_snapshots(
    cache_client: Option<&CacheClient>,
    token_mints: &[String],
) -> HashMap<String, MarketSnapshot> {
    let Some(cache_client) = cache_client else {
        return HashMap::new();
    };

    let mut snapshots = HashMap::new();
    for mint in token_mints {
        let key = snapshot_key(mint);
        if let Ok(Some(snapshot)) = cache_client.get::<MarketSnapshot>(&key).await {
            snapshots.insert(mint.clone(), snapshot);
        }
    }

    snapshots
}

async fn cache_snapshot(
    cache_client: Option<&CacheClient>,
    snapshot: &MarketSnapshot,
    ttl: Duration,
) {
    let Some(cache_client) = cache_client else {
        return;
    };

    let key = snapshot_key(&snapshot.token_mint);
    if let Err(error) = cache_client.set(&key, snapshot, ttl).await {
        if is_redis_maxmemory_oom(&error) {
            crate::metrics::trading_protection_metrics().increment_cache_write_oom();
            tracing::warn!(
                error = %error,
                token_mint = %snapshot.token_mint,
                "Skipping market snapshot cache write due to Redis maxmemory/OOM"
            );
        } else {
            tracing::debug!(
                error = %error,
                token_mint = %snapshot.token_mint,
                "Failed to cache market snapshot"
            );
        }
    }
}

pub async fn build_snapshots_for_tokens(
    context: &MarketSnapshotContext,
    token_mints: &[String],
) -> Result<HashMap<String, MarketSnapshot>, AppError> {
    let token_mints = dedupe_token_mints(token_mints);
    if token_mints.is_empty() {
        return Ok(HashMap::new());
    }

    let sol_usd_price =
        get_sol_price_usd(context.cache_client.as_deref(), "market_snapshot_build").await;
    let updated_at_ms = Utc::now().timestamp_millis();

    let (metadata, headline, batch_metrics, batch_ohlc) = tokio::join!(
        context
            .token_indexing_queries
            .get_tokens_by_mints(&token_mints),
        context
            .trade_indexing_queries
            .get_token_headline_metrics(&token_mints),
        context
            .trade_indexing_queries
            .get_batch_token_metrics(&token_mints, sol_usd_price),
        context
            .trade_indexing_queries
            .get_batch_ohlc_candles(&token_mints, 60_000, Some(20))
    );

    let metadata = metadata.map_err(|e| {
        AppError::Internal(format!("Failed to build market snapshots metadata: {e}"))
    })?;
    let headline = headline.map_err(|e| {
        AppError::Internal(format!("Failed to build market snapshots headline: {e}"))
    })?;
    let batch_metrics = batch_metrics.map_err(|e| {
        AppError::Internal(format!("Failed to build market snapshots metrics: {e}"))
    })?;
    let batch_ohlc = batch_ohlc.map_err(|e| {
        AppError::Internal(format!("Failed to build market snapshots candles: {e}"))
    })?;

    let metadata_map: HashMap<String, _> = metadata
        .into_iter()
        .map(|token| (token.token_mint.clone(), token))
        .collect();
    let headline_map: HashMap<String, _> = headline
        .into_iter()
        .map(|metrics| (metrics.token_mint.clone(), metrics))
        .collect();

    let mut snapshots = HashMap::new();
    for mint in token_mints {
        let meta = metadata_map.get(&mint);
        let headline = headline_map.get(&mint);
        let metrics = batch_metrics.get(&mint);

        let mut chart_data: Vec<MarketSnapshotPoint> = batch_ohlc
            .get(&mint)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .map(|candle| MarketSnapshotPoint {
                timestamp: candle.bucket_ts,
                value: candle.close.to_f64().unwrap_or(0.0),
            })
            .collect();
        chart_data.sort_by_key(|point| point.timestamp);

        let market_cap_sol = headline
            .and_then(|value| value.market_cap.as_ref())
            .and_then(|value| value.to_f64())
            .unwrap_or(0.0);
        let market_cap_usd = market_cap_sol * sol_usd_price;
        let price_change_pct_24h = metrics
            .and_then(|value| value.pnl_24h.to_f64())
            .unwrap_or(0.0);
        let current_price_sol = headline
            .and_then(|value| value.current_price_in_sol.as_ref())
            .and_then(|value| value.to_f64());
        let current_price_usd = current_price_sol.map(|value| value * sol_usd_price);

        snapshots.insert(
            mint.clone(),
            MarketSnapshot {
                token_mint: mint.clone(),
                name: meta
                    .map(|value| value.token_name.clone())
                    .unwrap_or_else(|| mint.chars().take(6).collect()),
                symbol: meta
                    .map(|value| value.token_symbol.clone())
                    .unwrap_or_else(|| "TOKEN".to_string()),
                image_url: meta
                    .map(|value| value.token_uri.clone())
                    .unwrap_or_default(),
                market_cap_usd,
                price_change_pct_24h,
                is_positive: price_change_pct_24h >= 0.0,
                decimals: context
                    .trade_v2_queries
                    .get_token_policy(&mint)
                    .await
                    .ok()
                    .flatten()
                    .and_then(|policy| policy.decimals)
                    .and_then(|value| u8::try_from(value).ok())
                    .unwrap_or(6),
                chart_data,
                current_price_sol,
                current_price_usd,
                total_holders: headline
                    .map(|value| value.total_holders)
                    .unwrap_or_default(),
                source: "materialized".to_string(),
                updated_at_ms,
                freshness_ms: 0,
                stale: false,
            },
        );
    }

    Ok(snapshots)
}

pub async fn load_snapshots_for_tokens(
    context: &MarketSnapshotContext,
    token_mints: &[String],
) -> Result<HashMap<String, MarketSnapshot>, AppError> {
    let token_mints = dedupe_token_mints(token_mints);
    if token_mints.is_empty() {
        return Ok(HashMap::new());
    }

    let mut snapshots = get_cached_snapshots(context.cache_client.as_deref(), &token_mints).await;
    for snapshot in snapshots.values_mut() {
        apply_freshness(snapshot, context.snapshot_ttl);
    }
    let missing: Vec<String> = token_mints
        .iter()
        .filter(|mint| !snapshots.contains_key(*mint))
        .cloned()
        .collect();

    if missing.is_empty() {
        return Ok(snapshots);
    }

    if redpanda_read_plane_enabled() && !postgres_backfill_enabled() {
        return Ok(snapshots);
    }

    let mut built = build_snapshots_for_tokens(context, &missing).await?;
    for snapshot in built.values_mut() {
        apply_freshness(snapshot, context.snapshot_ttl);
        cache_snapshot(
            context.cache_client.as_deref(),
            snapshot,
            context.snapshot_ttl,
        )
        .await;
    }
    snapshots.extend(built);

    Ok(snapshots)
}

pub async fn refresh_hot_market_snapshots(
    context: &MarketSnapshotContext,
) -> Result<usize, AppError> {
    let mut hot_tokens = context
        .trade_v2_queries
        .list_hot_active_tokens(context.hot_limit)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to list hot token policies: {e}")))?;

    let sol_usd_price =
        get_sol_price_usd(context.cache_client.as_deref(), "market_snapshot_refresh").await;
    let trending_tokens = context
        .trade_indexing_queries
        .get_trending_tokens_by_volume(24, context.trending_limit, sol_usd_price)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to list trending snapshot tokens: {e}")))?;

    for (mint, _) in trending_tokens {
        hot_tokens.push(mint);
    }

    let mut built = build_snapshots_for_tokens(context, &hot_tokens).await?;
    for snapshot in built.values_mut() {
        apply_freshness(snapshot, context.snapshot_ttl);
        cache_snapshot(
            context.cache_client.as_deref(),
            snapshot,
            context.snapshot_ttl,
        )
        .await;
    }

    Ok(built.len())
}

pub async fn refresh_snapshots_for_tokens(
    context: &MarketSnapshotContext,
    token_mints: &[String],
) -> Result<usize, AppError> {
    let mut built = build_snapshots_for_tokens(context, token_mints).await?;
    for snapshot in built.values_mut() {
        apply_freshness(snapshot, context.snapshot_ttl);
        cache_snapshot(
            context.cache_client.as_deref(),
            snapshot,
            context.snapshot_ttl,
        )
        .await;
    }

    Ok(built.len())
}

pub async fn run_market_snapshot_aggregation_loop(context: MarketSnapshotContext) {
    let consumer = match MarketSnapshotConsumer::new(
        &RedpandaConfig::from_env(),
        &MarketSnapshotConsumerConfig {
            group_id: std::env::var("MARKET_SNAPSHOT_CONSUMER_GROUP_ID")
                .unwrap_or_else(|_| "streamfun-market-snapshots".to_string()),
            ..MarketSnapshotConsumerConfig::default()
        },
    ) {
        Ok(consumer) => consumer,
        Err(error) => {
            tracing::warn!(
                error = %error,
                "Failed to initialize market snapshot consumer"
            );
            return;
        }
    };

    let flush_interval_ms = std::env::var("MARKET_SNAPSHOT_STREAM_FLUSH_MS")
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .unwrap_or(DEFAULT_MARKET_SNAPSHOT_STREAM_FLUSH_MS)
        .max(100);
    let batch_size = std::env::var("MARKET_SNAPSHOT_STREAM_BATCH_SIZE")
        .ok()
        .and_then(|raw| raw.parse::<usize>().ok())
        .unwrap_or(DEFAULT_MARKET_SNAPSHOT_STREAM_BATCH_SIZE)
        .max(1);
    let poll_timeout_ms = std::env::var("MARKET_SNAPSHOT_STREAM_POLL_TIMEOUT_MS")
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .unwrap_or(DEFAULT_MARKET_SNAPSHOT_STREAM_TIMEOUT_MS)
        .max(25);

    tracing::info!(
        flush_interval_ms,
        batch_size,
        poll_timeout_ms,
        "Market snapshot event loop started"
    );

    loop {
        let events = consumer
            .consume_batch(batch_size, Duration::from_millis(poll_timeout_ms))
            .await;

        if events.is_empty() {
            tokio::time::sleep(Duration::from_millis(flush_interval_ms)).await;
            continue;
        }

        let mut wrote_any = false;
        for event in events {
            let mut snapshot = snapshot_from_event(&event);
            apply_freshness(&mut snapshot, context.snapshot_ttl);
            cache_snapshot(
                context.cache_client.as_deref(),
                &snapshot,
                context.snapshot_ttl,
            )
            .await;
            let snapshot_cached_at_ms = Utc::now().timestamp_millis();
            let propagation_ms = snapshot_cached_at_ms
                .saturating_sub(event.updated_at_ms)
                .max(0) as u64;
            crate::metrics::trading_lifecycle_metrics()
                .record_confirmed_trade_to_snapshot_ms(propagation_ms);
            crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
                "v2",
                "raw_trade_emitted_to_snapshot_cached",
                propagation_ms,
            );
            if let Some(order_id) = event.order_id.as_deref() {
                trade_latency::update_v2_order_trace(
                    context.trading_cache.as_deref(),
                    order_id,
                    |trace| {
                        trace.snapshot_cached_at_ms = Some(snapshot_cached_at_ms);
                    },
                )
                .await;
                if let Some(signature) = event.transaction_hash.as_deref() {
                    trade_latency::mirror_v2_order_trace_to_signature(
                        context.trading_cache.as_deref(),
                        order_id,
                        signature,
                    )
                    .await;
                }
            }
            wrote_any = true;
        }

        if wrote_any {
            if let Err(error) = consumer.commit().await {
                tracing::warn!(
                    error = %error,
                    "Failed to commit market snapshot offsets"
                );
            }
        }
    }
}

pub async fn run_market_snapshot_loop(context: MarketSnapshotContext) {
    tracing::info!(
        refresh_interval_secs = context.refresh_interval.as_secs(),
        hot_limit = context.hot_limit,
        trending_limit = context.trending_limit,
        snapshot_ttl_secs = context.snapshot_ttl.as_secs(),
        "Market snapshot refresh loop started"
    );

    let mut ticker = tokio::time::interval(context.refresh_interval);
    loop {
        ticker.tick().await;
        match refresh_hot_market_snapshots(&context).await {
            Ok(count) => {
                if count > 0 {
                    tracing::debug!(count, "Market snapshot refresh completed");
                }
            }
            Err(error) => {
                tracing::warn!(error = %error, "Market snapshot refresh failed");
            }
        }
    }
}
