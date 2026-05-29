use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use cache::modules::ohlc_cache::CachedOhlcCandle;
use cache::TradingCache;
use db::TradeV2Queries;
use reqwest::Client;
use serde_json::Value;

use crate::services::chart_v2::{
    interval_label_from_ms, parse_solana_tracker_candles, tracker_interval_label,
    ChartHistoryRequestV2,
};
use crate::services::market_snapshot::MarketSnapshot;
use crate::services::market_state_service::MarketStateService;
use crate::services::token_market::owned_read_majors_allowlist_from_env;
use crate::state::AppState;

const DEFAULT_REFRESH_SECS: u64 = 5;
const DEFAULT_HISTORY_LIMIT: i64 = 240;
const OWNED_INTERVALS_MS: [i64; 7] = [
    60_000,
    300_000,
    900_000,
    3_600_000,
    14_400_000,
    86_400_000,
    604_800_000,
];

#[derive(Clone)]
pub struct MarketReadIndexerContext {
    trading_cache: Arc<TradingCache>,
    market_state_service: MarketStateService,
    trade_v2_queries: TradeV2Queries,
    owned_read_allowlist: HashSet<String>,
    client: Client,
    base_url: String,
    api_key: Option<String>,
    refresh_interval: Duration,
    history_limit: i64,
    enabled: bool,
}

impl MarketReadIndexerContext {
    pub fn from_state(state: &AppState) -> Option<Self> {
        let trading_cache = state.trading_cache.clone()?;
        let base_url = std::env::var("SOLANA_TRACKER_BASE_URL")
            .unwrap_or_else(|_| "https://data.solanatracker.io".to_string());
        let api_key = std::env::var("SOLANA_TRACKER_API_KEY").ok();
        let timeout_secs = std::env::var("SOLANA_TRACKER_TIMEOUT_SECS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(4)
            .max(1);

        Some(Self {
            trading_cache: trading_cache.clone(),
            market_state_service: MarketStateService::from_state(state)?,
            trade_v2_queries: TradeV2Queries::new(state.db_manager.read_pool().clone()),
            owned_read_allowlist: owned_read_majors_allowlist_from_env(),
            client: Client::builder()
                .timeout(Duration::from_secs(timeout_secs))
                .build()
                .unwrap_or_else(|_| Client::new()),
            base_url,
            api_key,
            refresh_interval: Duration::from_secs(
                std::env::var("MARKET_READ_INDEXER_REFRESH_SECS")
                    .ok()
                    .and_then(|raw| raw.parse::<u64>().ok())
                    .unwrap_or(DEFAULT_REFRESH_SECS)
                    .max(1),
            ),
            history_limit: std::env::var("MARKET_READ_INDEXER_HISTORY_LIMIT")
                .ok()
                .and_then(|raw| raw.parse::<i64>().ok())
                .unwrap_or(DEFAULT_HISTORY_LIMIT)
                .max(10),
            enabled: std::env::var("MARKET_READ_INDEXER_ENABLED")
                .map(|value| value.eq_ignore_ascii_case("true"))
                .unwrap_or(true),
        })
    }
}

pub async fn run_market_read_indexer_loop(context: MarketReadIndexerContext) {
    if !context.enabled {
        tracing::info!("Market read indexer disabled via MARKET_READ_INDEXER_ENABLED=false");
        return;
    }

    if context.owned_read_allowlist.is_empty() {
        tracing::info!("Market read indexer has no owned-read majors configured");
        return;
    }

    tracing::info!(
        token_count = context.owned_read_allowlist.len(),
        refresh_secs = context.refresh_interval.as_secs(),
        history_limit = context.history_limit,
        "Market read indexer loop started"
    );

    if let Some(clickhouse) = crate::services::clickhouse::ClickHouseClient::from_env() {
        if let Err(error) = clickhouse.ensure_schema().await {
            tracing::warn!(error = %error, "Market read indexer ClickHouse schema init failed; continuing with Redis-only owned reads");
        }
    }

    let mut interval = tokio::time::interval(context.refresh_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        interval.tick().await;

        let tokens = match owned_tokens(&context).await {
            Ok(tokens) => tokens,
            Err(error) => {
                tracing::warn!(error = %error, "Failed to resolve owned-read tokens");
                continue;
            }
        };

        for token_mint in tokens {
            for interval_ms in OWNED_INTERVALS_MS {
                if let Err(error) = refresh_owned_token_interval(
                    &context,
                    &token_mint,
                    interval_ms,
                    context.history_limit,
                )
                .await
                {
                    tracing::warn!(
                        error = %error,
                        token_mint = %token_mint,
                        interval_ms,
                        "Owned market read refresh failed"
                    );
                }
            }
        }
    }
}

async fn owned_tokens(context: &MarketReadIndexerContext) -> anyhow::Result<Vec<String>> {
    let mut tokens: Vec<String> = context.owned_read_allowlist.iter().cloned().collect();
    let db_tokens = context
        .trade_v2_queries
        .list_owned_read_hot_tokens((context.owned_read_allowlist.len().max(1) * 8) as i64)
        .await?;

    for token in db_tokens {
        if !tokens.iter().any(|existing| existing == &token) {
            tokens.push(token);
        }
    }

    tokens.sort();
    Ok(tokens)
}

async fn refresh_owned_token_interval(
    context: &MarketReadIndexerContext,
    token_mint: &str,
    interval_ms: i64,
    limit: i64,
) -> anyhow::Result<()> {
    let candles = fetch_tracker_history(context, token_mint, interval_ms, limit).await?;
    if candles.is_empty() {
        return Ok(());
    }

    let cached: Vec<CachedOhlcCandle> = candles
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
        .collect();

    context
        .market_state_service
        .store_owned_read_interval_history(token_mint, interval_ms, &cached, "owned_read")
        .await?;

    refresh_owned_snapshot(context, token_mint).await?;

    Ok(())
}

async fn fetch_tracker_history(
    context: &MarketReadIndexerContext,
    token_mint: &str,
    interval_ms: i64,
    limit: i64,
) -> anyhow::Result<Vec<crate::services::chart_v2::ChartCandleV2>> {
    let request = ChartHistoryRequestV2 {
        token_mint: token_mint.to_string(),
        interval_label: interval_label_from_ms(interval_ms).to_string(),
        interval_ms,
        from: None,
        to: None,
        limit,
    };

    let mut query: Vec<(String, String)> = vec![
        (
            "type".to_string(),
            tracker_interval_label(&request.interval_label).to_string(),
        ),
        ("currency".to_string(), "sol".to_string()),
        ("removeOutliers".to_string(), "true".to_string()),
        ("dynamicPools".to_string(), "true".to_string()),
    ];
    if let Some(from) = request.from {
        query.push(("time_from".to_string(), (from / 1000).to_string()));
    }
    if let Some(to) = request.to {
        query.push(("time_to".to_string(), (to / 1000).to_string()));
    }

    let url = format!(
        "{}/chart/{}",
        context.base_url.trim_end_matches('/'),
        request.token_mint
    );
    let mut builder = context.client.get(url).query(&query);
    if let Some(api_key) = context.api_key.as_ref() {
        builder = builder.header("x-api-key", api_key);
    }

    let payload = builder
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    let mut candles = parse_solana_tracker_candles(&payload)?;
    candles.sort_by_key(|c| c.time);
    if candles.len() > limit as usize {
        candles = candles.split_off(candles.len() - limit as usize);
    }
    Ok(candles)
}

async fn refresh_owned_snapshot(
    context: &MarketReadIndexerContext,
    token_mint: &str,
) -> anyhow::Result<()> {
    let Some(policy) = context
        .trade_v2_queries
        .get_token_policy(token_mint)
        .await?
    else {
        return Ok(());
    };
    let Some(details) = context.trading_cache.get_token_details(token_mint).await? else {
        return Ok(());
    };

    let chart_data = context
        .market_state_service
        .snapshot_chart_data(token_mint)
        .await?;
    let price_change_pct_24h = details
        .price_change_pct_24h
        .parse::<f64>()
        .unwrap_or_default();
    let snapshot = MarketSnapshot {
        token_mint: token_mint.to_string(),
        name: policy.name.unwrap_or_else(|| token_mint.to_string()),
        symbol: policy.symbol.unwrap_or_else(|| token_mint.to_string()),
        image_url: policy.image_url.unwrap_or_default(),
        market_cap_usd: details.market_cap_usd.parse::<f64>().unwrap_or_default(),
        price_change_pct_24h,
        is_positive: price_change_pct_24h >= 0.0,
        decimals: policy.decimals.unwrap_or(6).max(0) as u8,
        chart_data,
        current_price_sol: parse_opt_f64(&details.price_sol),
        current_price_usd: parse_opt_f64(&details.price_usd),
        total_holders: 0,
        source: "owned_read".to_string(),
        updated_at_ms: details.updated_at,
        freshness_ms: 0,
        stale: false,
    };

    context
        .market_state_service
        .refresh_market_snapshot(token_mint, &snapshot, Duration::from_secs(30))
        .await?;
    Ok(())
}

fn parse_opt_f64(value: &str) -> Option<f64> {
    value.parse::<f64>().ok()
}
