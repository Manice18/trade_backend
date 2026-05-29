//! Browse page API handlers

use axum::{
    extract::{Query, State},
    response::Json,
};
use base64::{engine::general_purpose, Engine as _};
use cache::CacheClient;
use chrono::{DateTime, Utc};
use db::{
    ExternalTokenSearchResult, IndexedToken, IndexedTokenSearchResult, TokenPolicy, TradeV2Queries,
    UpsertTokenPolicyParams,
};
use reqwest::Client;
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use solana_sdk::pubkey::Pubkey;
use sqlx::Row;
use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};
use utoipa::{IntoParams, ToSchema};
use uuid::Uuid;

use crate::middleware::OptionalAuthenticatedUser;
use crate::services::{
    chart_v2::{compute_rolling_change_from_chart_candles, ChartCandleV2},
    clickhouse::ClickHouseClient,
    market_snapshot::{load_snapshots_for_tokens, MarketSnapshot, MarketSnapshotContext},
    sol_price::get_sol_price_usd,
    token_market::{majors_allowlist_from_env, tracker_backed_external_profile},
    token_policy_bootstrap::probe_jupiter_route_available,
};
use crate::state::AppState;
use shared::{AppError, CorrelationId, Result};

const BROWSE_TRENDING_WINDOW_HOURS: i64 = 24;
const HOUR_MS: i64 = 60 * 60 * 1000;
const MINUTE_MS: i64 = 60 * 1000;
const BROWSE_TOKEN_IMAGE_CACHE_TTL_SECS: u64 = 60 * 60 * 6;
const BROWSE_GAINERS_CACHE_TTL_SECS: u64 = 60;
const BROWSE_TRACKER_TOKEN_CACHE_TTL_SECS: u64 = 60;
const TOKEN_SEARCH_BUFFER: usize = 64;
const TOKEN_SEARCH_PROBE_CACHE_TTL_SECS: u64 = 60;
const TOKEN_SEARCH_TRACKER_CACHE_TTL_SECS: u64 = 30;

static TOKEN_SEARCH_PROBE_GUARD: OnceLock<Mutex<HashMap<String, (bool, Instant)>>> =
    OnceLock::new();

/// StreamFun mints end with `STM`; do not call Solana Tracker for them (local/indexed data only).
#[inline]
fn is_stm_platform_token_mint(mint: &str) -> bool {
    mint.ends_with("STM")
}

#[derive(Debug, Deserialize, IntoParams, ToSchema)]
pub struct BrowseTokensQuery {
    /// Category key.
    /// Allowed values: `most_held`, `streamfun`, `gainers`, `graduated`, `trending`, `home`, `watchlist`.
    /// `watchlist` requires authentication (Bearer token).
    pub category: String,
    /// Optional search query (name, symbol, or mint).
    /// Supported for `streamfun`, `gainers`, and `home`.
    #[serde(default)]
    pub q: Option<String>,
    /// Timeframe selector.
    /// - `most_held`: `24h`, `7d` (default `24h`)
    /// - `gainers`: `5m`, `30m`, `1h`, `6h`, `12h`, `24h` (default `24h`)
    /// - `graduated`: `5m`, `30m`, `1h`, `6h`, `12h`, `24h` (default `24h`)
    /// - `trending`: `5m`, `30m`, `1h`, `6h`, `12h`, `24h` (default `24h`)
    /// - `streamfun`: ignored
    /// - `home`: ignored
    #[serde(default)]
    pub timeframe: Option<String>,
    /// Sort field.
    /// Allowed values: `volume_24h_usd`, `market_cap_usd`, `change_24h_pct`, `profit_usd`.
    /// Default: `profit_usd` for `gainers`; `volume_24h_usd` otherwise.
    /// Note: `profit_usd` is meaningful for `gainers`.
    /// Ignored for `home`.
    #[serde(default)]
    pub sort_by: Option<String>,
    /// Sort order.
    /// Allowed values: `asc`, `desc` (default `desc`).
    /// Ignored for `home`.
    #[serde(default)]
    pub sort_order: Option<String>,
    /// Page size (default: 20, min: 1, max: 100).
    #[serde(default)]
    pub limit: Option<usize>,
    /// Pagination cursor (offset-based, opaque base64 token).
    pub cursor: Option<String>,
}

#[derive(Debug, Serialize, Clone, ToSchema)]
pub struct BrowseTokenEntry {
    pub token_mint: String,
    pub name: String,
    pub symbol: String,
    pub image_url: String,
    pub price_usd: f64,
    pub market_cap_usd: f64,
    pub change_24h_pct: f64,
    pub volume_24h_usd: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profit_usd: Option<f64>,
    pub holder_count: u64,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct BrowseTokensResponse {
    pub tokens: Vec<BrowseTokenEntry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    pub has_more: bool,
}

/// Query parameters for recommended creators endpoint
#[derive(Debug, Deserialize, IntoParams, ToSchema)]
pub struct RecommendedCreatorsQuery {
    /// Page size, default: 10
    #[serde(default)]
    pub limit: Option<usize>,
    /// Pagination cursor
    pub cursor: Option<String>,
}

/// Recommended creator response
#[derive(Debug, Serialize, ToSchema)]
pub struct RecommendedCreator {
    pub id: String,
    pub username: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_url: Option<String>,
    pub views: i64,
}

/// Response for recommended creators endpoint
#[derive(Debug, Serialize, ToSchema)]
pub struct RecommendedCreatorsResponse {
    pub creators: Vec<RecommendedCreator>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    pub has_more: bool,
}

/// Single entry in the hot-hands leaderboard (precomputed hourly).
#[derive(Debug, Serialize, ToSchema)]
pub struct HotHandsUserEntry {
    pub avatar_url: String,
    pub user_id: String,
    pub username: String,
    /// Unrealized PnL in USD for the qualifying `token_mint` position.
    pub unrealised_pnl: String,
    pub token_mint: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct HotHandsResponse {
    pub users: Vec<HotHandsUserEntry>,
    pub total: usize,
}

/// Query parameters for trending tokens endpoint
#[derive(Debug, Deserialize, IntoParams, ToSchema)]
pub struct TrendingTokensQuery {
    /// Page size, default: 10
    #[serde(default)]
    pub limit: Option<usize>,
    /// Pagination cursor (offset-based)
    pub cursor: Option<String>,
}

/// Chart data point for token price
#[derive(Debug, Serialize, ToSchema)]
pub struct ChartDataPoint {
    pub timestamp: i64,
    pub value: f64,
}

/// Trending token item for browse page
#[derive(Debug, Serialize, ToSchema)]
pub struct TrendingToken {
    pub id: String,
    pub token_mint: String,
    pub name: String,
    pub symbol: String,
    pub image_url: String,
    pub price_usd: Option<f64>,
    pub change_24h_pct: Option<f64>,
    pub market_cap: String,
    pub price_change: String,
    pub is_positive: bool,
    pub decimals: u8,
    pub chart_data: Vec<ChartDataPoint>,
}

/// Response for trending tokens endpoint
#[derive(Debug, Serialize, ToSchema)]
pub struct TrendingTokensResponse {
    pub tokens: Vec<TrendingToken>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    pub has_more: bool,
}

/// Query parameters for browse search endpoint
#[derive(Debug, Deserialize, IntoParams, ToSchema)]
pub struct BrowseSearchQuery {
    /// Search keyword. Token search matches local STM and Jupiter-backed tokens by name, symbol, and mint.
    /// If the query is an exact valid Solana mint and local token search misses, the API may probe Jupiter
    /// and return a provisional token result immediately.
    pub q: String,
    /// Filter type: all, tokens, or creators (default: all)
    #[serde(rename = "type")]
    #[serde(default)]
    pub search_type: Option<String>,
    /// Page size, default: 20
    #[serde(default)]
    pub limit: Option<usize>,
    /// Pagination cursor (offset-based)
    pub cursor: Option<String>,
}

/// Browse search response
#[derive(Debug, Serialize, ToSchema)]
pub struct BrowseSearchResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tokens: Option<Vec<TrendingToken>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub creators: Option<Vec<RecommendedCreator>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    pub has_more: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum TokenSearchSource {
    StreamNative,
    ExternalJupiter,
    ExternalTracker,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TokenSearchCandidate {
    token_mint: String,
    name: Option<String>,
    symbol: Option<String>,
    image_url: Option<String>,
    decimals: Option<u8>,
    price_usd: Option<f64>,
    change_24h_pct: Option<f64>,
    market_cap_usd: Option<f64>,
    volume_24h_usd: Option<f64>,
    updated_at: DateTime<Utc>,
    source: TokenSearchSource,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct TrackerTokenSearchResponse {
    candidates: Vec<TokenSearchCandidate>,
    has_more: bool,
}

/// Parse cursor from base64 encoded string
/// Cursor format: base64 encoded JSON array [total_views, user_id_string]
fn parse_cursor(cursor: Option<String>) -> Option<(i64, Uuid)> {
    cursor.and_then(|c| {
        general_purpose::STANDARD
            .decode(c.as_bytes())
            .ok()
            .and_then(|bytes| {
                serde_json::from_slice::<Vec<serde_json::Value>>(&bytes)
                    .ok()
                    .and_then(|arr| {
                        if arr.len() == 2 {
                            let views = arr[0].as_i64()?;
                            let user_id_str = arr[1].as_str()?;
                            Uuid::parse_str(user_id_str).ok().map(|id| (views, id))
                        } else {
                            None
                        }
                    })
            })
    })
}

/// Create cursor from (total_views, user_id)
fn create_cursor(total_views: i64, user_id: Uuid) -> String {
    let data = json!([total_views, user_id.to_string()]);
    general_purpose::STANDARD.encode(serde_json::to_vec(&data).unwrap_or_default())
}

/// Parse trending tokens cursor (offset-based)
fn parse_trending_cursor(cursor: Option<String>) -> Option<usize> {
    cursor.and_then(|c| {
        general_purpose::STANDARD
            .decode(c.as_bytes())
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .and_then(|v| v.as_u64().map(|n| n as usize))
    })
}

/// Create trending tokens cursor (offset-based)
fn create_trending_cursor(offset: usize) -> String {
    let data = json!(offset as u64);
    general_purpose::STANDARD.encode(serde_json::to_vec(&data).unwrap_or_default())
}

/// Format market cap like "$14.6k"
fn format_market_cap(market_cap: f64) -> String {
    if market_cap >= 1_000_000.0 {
        let val = market_cap / 1_000_000.0;
        let rounded = (val * 10.0).round() / 10.0;
        if rounded.fract().abs() < f64::EPSILON {
            format!("${rounded:.0}m")
        } else {
            format!("${rounded:.1}m")
        }
    } else if market_cap >= 1_000.0 {
        let val = market_cap / 1_000.0;
        let rounded = (val * 10.0).round() / 10.0;
        if rounded.fract().abs() < f64::EPSILON {
            format!("${rounded:.0}k")
        } else {
            format!("${rounded:.1}k")
        }
    } else {
        format!("${market_cap:.0}")
    }
}

/// Format price change like "733.7%" and positivity flag
fn format_price_change(pct: f64) -> (String, bool) {
    let is_positive = pct >= 0.0;
    let sign = if pct > 0.0 { "+" } else { "" };
    let s = format!("{sign}{pct:.1}%");
    (s, is_positive)
}

fn trending_token_from_snapshot(snapshot: &MarketSnapshot) -> TrendingToken {
    let (price_change, is_positive) = format_price_change(snapshot.price_change_pct_24h);

    TrendingToken {
        id: snapshot.token_mint.clone(),
        token_mint: snapshot.token_mint.clone(),
        name: snapshot.name.clone(),
        symbol: snapshot.symbol.clone(),
        image_url: snapshot.image_url.clone(),
        price_usd: snapshot.current_price_usd,
        change_24h_pct: Some(snapshot.price_change_pct_24h),
        market_cap: format_market_cap(snapshot.market_cap_usd),
        price_change,
        is_positive,
        decimals: snapshot.decimals,
        chart_data: snapshot
            .chart_data
            .iter()
            .map(|point| ChartDataPoint {
                timestamp: point.timestamp,
                value: point.value,
            })
            .collect(),
    }
}

fn trending_token_from_search_candidate(candidate: &TokenSearchCandidate) -> TrendingToken {
    let change_24h_pct = candidate.change_24h_pct;
    let (price_change, is_positive) = change_24h_pct
        .map(format_price_change)
        .unwrap_or_else(|| ("0.0%".to_string(), true));

    TrendingToken {
        id: candidate.token_mint.clone(),
        token_mint: candidate.token_mint.clone(),
        name: candidate
            .name
            .clone()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| candidate.token_mint.chars().take(6).collect()),
        symbol: candidate
            .symbol
            .clone()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| "TOKEN".to_string()),
        image_url: candidate.image_url.clone().unwrap_or_default(),
        price_usd: candidate.price_usd,
        change_24h_pct,
        market_cap: format_market_cap(candidate.market_cap_usd.unwrap_or(0.0)),
        price_change,
        is_positive,
        decimals: candidate.decimals.unwrap_or(6),
        chart_data: Vec::new(),
    }
}

fn normalize_search_value(value: &str) -> String {
    value.trim().to_ascii_lowercase()
}

fn token_search_match_rank(query: &str, candidate: &TokenSearchCandidate) -> u8 {
    let mint = normalize_search_value(&candidate.token_mint);
    let symbol = candidate
        .symbol
        .as_deref()
        .map(normalize_search_value)
        .unwrap_or_default();
    let name = candidate
        .name
        .as_deref()
        .map(normalize_search_value)
        .unwrap_or_default();

    if mint == query {
        0
    } else if !symbol.is_empty() && symbol == query {
        1
    } else if mint.starts_with(query)
        || (!symbol.is_empty() && symbol.starts_with(query))
        || (!name.is_empty() && name.starts_with(query))
    {
        2
    } else {
        3
    }
}

fn token_search_source_priority(source: TokenSearchSource) -> u8 {
    match source {
        TokenSearchSource::ExternalTracker => 0,
        TokenSearchSource::ExternalJupiter => 1,
        TokenSearchSource::StreamNative => 2,
    }
}

fn should_replace_search_field(
    existing_source: TokenSearchSource,
    existing_value: Option<&str>,
    incoming_source: TokenSearchSource,
    incoming_value: Option<&str>,
) -> bool {
    let incoming_value = incoming_value.unwrap_or_default().trim();
    if incoming_value.is_empty() {
        return false;
    }

    let existing_value = existing_value.unwrap_or_default().trim();
    existing_value.is_empty()
        || token_search_source_priority(incoming_source)
            > token_search_source_priority(existing_source)
}

fn candidate_has_numeric_market_data(candidate: &TokenSearchCandidate) -> bool {
    candidate.price_usd.is_some()
        || candidate.change_24h_pct.is_some()
        || candidate.market_cap_usd.is_some()
        || candidate.volume_24h_usd.is_some()
}

fn candidate_has_image(candidate: &TokenSearchCandidate) -> bool {
    candidate
        .image_url
        .as_deref()
        .map(|value| !value.trim().is_empty())
        .unwrap_or(false)
}

fn should_fetch_tracker_search(local_candidate_count: usize, token_candidate_limit: usize) -> bool {
    local_candidate_count < token_candidate_limit
}

fn sort_token_search_candidates(candidates: &mut [TokenSearchCandidate], normalized_query: &str) {
    candidates.sort_by(|left, right| {
        token_search_match_rank(normalized_query, left)
            .cmp(&token_search_match_rank(normalized_query, right))
            .then_with(|| {
                candidate_has_numeric_market_data(right)
                    .cmp(&candidate_has_numeric_market_data(left))
            })
            .then_with(|| candidate_has_image(right).cmp(&candidate_has_image(left)))
            .then_with(|| {
                right
                    .volume_24h_usd
                    .unwrap_or(0.0)
                    .total_cmp(&left.volume_24h_usd.unwrap_or(0.0))
            })
            .then_with(|| {
                right
                    .market_cap_usd
                    .unwrap_or(0.0)
                    .total_cmp(&left.market_cap_usd.unwrap_or(0.0))
            })
            .then_with(|| right.updated_at.cmp(&left.updated_at))
            .then_with(|| left.token_mint.cmp(&right.token_mint))
    });
}

fn build_search_result_token(
    candidate: &TokenSearchCandidate,
    snapshot: Option<&MarketSnapshot>,
) -> TrendingToken {
    snapshot
        .map(trending_token_from_snapshot)
        .unwrap_or_else(|| trending_token_from_search_candidate(candidate))
}

fn merge_token_search_candidate(
    candidates_by_mint: &mut HashMap<String, TokenSearchCandidate>,
    incoming: TokenSearchCandidate,
) {
    match candidates_by_mint.get_mut(&incoming.token_mint) {
        Some(existing) => {
            if should_replace_search_field(
                existing.source,
                existing.name.as_deref(),
                incoming.source,
                incoming.name.as_deref(),
            ) {
                existing.name = incoming.name.clone();
            }
            if should_replace_search_field(
                existing.source,
                existing.symbol.as_deref(),
                incoming.source,
                incoming.symbol.as_deref(),
            ) {
                existing.symbol = incoming.symbol.clone();
            }
            if should_replace_search_field(
                existing.source,
                existing.image_url.as_deref(),
                incoming.source,
                incoming.image_url.as_deref(),
            ) {
                existing.image_url = incoming.image_url.clone();
            }
            if incoming.decimals.is_some()
                && (existing.decimals.is_none()
                    || token_search_source_priority(incoming.source)
                        > token_search_source_priority(existing.source))
            {
                existing.decimals = incoming.decimals;
            }
            if existing.price_usd.is_none() {
                existing.price_usd = incoming.price_usd;
            }
            if existing.change_24h_pct.is_none() {
                existing.change_24h_pct = incoming.change_24h_pct;
            }
            if existing.market_cap_usd.is_none() {
                existing.market_cap_usd = incoming.market_cap_usd;
            }
            if existing.volume_24h_usd.is_none() {
                existing.volume_24h_usd = incoming.volume_24h_usd;
            }
            if incoming.updated_at > existing.updated_at {
                existing.updated_at = incoming.updated_at;
            }
            if token_search_source_priority(incoming.source)
                > token_search_source_priority(existing.source)
            {
                existing.source = incoming.source;
            }
        }
        None => {
            candidates_by_mint.insert(incoming.token_mint.clone(), incoming);
        }
    }
}

fn stream_native_candidate_from_row(row: IndexedTokenSearchResult) -> TokenSearchCandidate {
    TokenSearchCandidate {
        token_mint: row.token_mint,
        name: Some(row.token_name),
        symbol: Some(row.token_symbol),
        image_url: Some(row.token_uri),
        decimals: None,
        price_usd: None,
        change_24h_pct: None,
        market_cap_usd: None,
        volume_24h_usd: None,
        updated_at: row.sort_timestamp,
        source: TokenSearchSource::StreamNative,
    }
}

fn external_candidate_from_row(row: ExternalTokenSearchResult) -> TokenSearchCandidate {
    TokenSearchCandidate {
        token_mint: row.mint,
        name: row.name,
        symbol: row.symbol,
        image_url: row.image_url,
        decimals: row.decimals.and_then(|value| u8::try_from(value).ok()),
        price_usd: None,
        change_24h_pct: None,
        market_cap_usd: None,
        volume_24h_usd: None,
        updated_at: row.updated_at,
        source: TokenSearchSource::ExternalJupiter,
    }
}

fn parse_exact_token_search_mint(query: &str) -> Option<String> {
    Pubkey::from_str(query.trim())
        .ok()
        .map(|pubkey| pubkey.to_string())
}

fn token_search_probe_cache_key(token_mint: &str) -> String {
    format!("browse:token-search:probe:{token_mint}")
}

fn token_search_probe_guard() -> &'static Mutex<HashMap<String, (bool, Instant)>> {
    TOKEN_SEARCH_PROBE_GUARD.get_or_init(|| Mutex::new(HashMap::new()))
}

async fn get_cached_token_search_probe_result(
    cache_client: Option<&CacheClient>,
    token_mint: &str,
) -> Option<bool> {
    let cache_key = token_search_probe_cache_key(token_mint);

    if let Some(cache_client) = cache_client {
        match cache_client.get::<bool>(&cache_key).await {
            Ok(Some(value)) => return Some(value),
            Ok(None) | Err(_) => {}
        }
    }

    let now = Instant::now();
    let mut guard = token_search_probe_guard()
        .lock()
        .expect("token search probe guard mutex poisoned");
    guard.retain(|_, (_, expiry)| *expiry > now);
    guard
        .get(token_mint)
        .and_then(|(value, expiry)| (*expiry > now).then_some(*value))
}

async fn set_cached_token_search_probe_result(
    cache_client: Option<&CacheClient>,
    token_mint: &str,
    value: bool,
) {
    let cache_key = token_search_probe_cache_key(token_mint);
    let ttl = Duration::from_secs(TOKEN_SEARCH_PROBE_CACHE_TTL_SECS);

    if let Some(cache_client) = cache_client {
        let _ = cache_client.set(&cache_key, &value, ttl).await;
    }

    let mut guard = token_search_probe_guard()
        .lock()
        .expect("token search probe guard mutex poisoned");
    guard.insert(token_mint.to_string(), (value, Instant::now() + ttl));
}

fn search_discovery_risk_flags(metadata: Option<&IndexedToken>) -> Value {
    let mut flags = vec!["search_discovery"];
    if metadata.is_none() {
        flags.push("unverified_metadata");
    }
    json!(flags)
}

fn token_search_candidate_from_metadata(
    token_mint: &str,
    policy: Option<&TokenPolicy>,
    metadata: Option<&IndexedToken>,
    source: TokenSearchSource,
) -> TokenSearchCandidate {
    TokenSearchCandidate {
        token_mint: token_mint.to_string(),
        name: policy
            .and_then(|value| value.name.clone())
            .or_else(|| metadata.map(|value| value.token_name.clone())),
        symbol: policy
            .and_then(|value| value.symbol.clone())
            .or_else(|| metadata.map(|value| value.token_symbol.clone())),
        image_url: policy
            .and_then(|value| value.image_url.clone())
            .or_else(|| metadata.map(|value| value.token_uri.clone())),
        decimals: policy
            .and_then(|value| value.decimals)
            .and_then(|value| u8::try_from(value).ok()),
        price_usd: None,
        change_24h_pct: None,
        market_cap_usd: None,
        volume_24h_usd: None,
        updated_at: policy
            .map(|value| value.updated_at)
            .or_else(|| metadata.map(|value| value.created_at))
            .unwrap_or_else(Utc::now),
        source,
    }
}

fn build_search_discovery_policy_params(
    token_mint: &str,
    majors_allowlist: &HashSet<String>,
    metadata: Option<&IndexedToken>,
) -> UpsertTokenPolicyParams {
    let profile = tracker_backed_external_profile(token_mint, majors_allowlist);

    UpsertTokenPolicyParams {
        mint: token_mint.to_string(),
        symbol: metadata.map(|value| value.token_symbol.clone()),
        name: metadata.map(|value| value.token_name.clone()),
        decimals: None,
        image_url: metadata.map(|value| value.token_uri.clone()),
        tradability_status: "active".to_string(),
        unsupported_reason: None,
        risk_flags: search_discovery_risk_flags(metadata),
        provider_flags: json!({
            "pump_stm": false,
            "jupiter": true,
        }),
        market_mode: profile.market_mode,
        launchpad_source: profile.launchpad_source,
        execution_provider: profile.execution_provider,
        data_provider: profile.data_provider,
        execution_tier: profile.execution_tier,
        data_tier: profile.data_tier,
        read_provider: profile.read_provider,
        read_tier: profile.read_tier,
        primary_pair_id: Some(token_mint.to_string()),
        home_feed_hot: false,
        manual_hot_override: None,
        manual_override_updated_at: None,
        is_hot: profile.is_hot_compat,
        source: "search_discovery".to_string(),
    }
}

async fn discover_external_token_candidate_from_exact_mint(
    state: &AppState,
    token_mint: &str,
    correlation_id: Uuid,
) -> Option<TokenSearchCandidate> {
    let cache_client = state.cache_client.as_deref();
    let write_trade_v2_queries = TradeV2Queries::new(state.db_manager.write_pool().clone());
    let existing_policy = match write_trade_v2_queries.get_token_policy(token_mint).await {
        Ok(policy) => policy,
        Err(error) => {
            tracing::warn!(
                correlation_id = %correlation_id,
                token_mint = %token_mint,
                error = %error,
                "Failed to load token policy for exact-mint browse search fallback"
            );
            None
        }
    };
    let metadata = match state
        .token_indexing_queries
        .get_token_by_mint(token_mint)
        .await
    {
        Ok(metadata) => metadata,
        Err(error) => {
            tracing::warn!(
                correlation_id = %correlation_id,
                token_mint = %token_mint,
                error = %error,
                "Failed to load token metadata for exact-mint browse search fallback"
            );
            None
        }
    };

    match get_cached_token_search_probe_result(cache_client, token_mint).await {
        Some(true) => {
            return Some(token_search_candidate_from_metadata(
                token_mint,
                existing_policy.as_ref(),
                metadata.as_ref(),
                TokenSearchSource::ExternalJupiter,
            ));
        }
        Some(false) => return None,
        None => {}
    }

    if !probe_jupiter_route_available(token_mint).await {
        set_cached_token_search_probe_result(cache_client, token_mint, false).await;
        return None;
    }

    let majors_allowlist = majors_allowlist_from_env();
    let params =
        build_search_discovery_policy_params(token_mint, &majors_allowlist, metadata.as_ref());
    let discovered_policy = match write_trade_v2_queries.upsert_token_policy(params).await {
        Ok(policy) => policy,
        Err(error) => {
            tracing::error!(
                correlation_id = %correlation_id,
                token_mint = %token_mint,
                error = %error,
                "Failed to upsert search-discovered external token policy"
            );
            return None;
        }
    };

    if let Err(error) = write_trade_v2_queries
        .enqueue_token_policy_bootstrap_request(token_mint)
        .await
    {
        tracing::warn!(
            correlation_id = %correlation_id,
            token_mint = %token_mint,
            error = %error,
            "Failed to enqueue token bootstrap for search-discovered token"
        );
    }

    set_cached_token_search_probe_result(cache_client, token_mint, true).await;

    Some(token_search_candidate_from_metadata(
        token_mint,
        Some(&discovered_policy),
        metadata.as_ref(),
        TokenSearchSource::ExternalJupiter,
    ))
}

fn token_search_tracker_cache_key(query: &str, limit: usize) -> String {
    format!(
        "browse:token-search:tracker:{}:{limit}",
        normalize_search_value(query)
    )
}

fn token_search_tracker_base_url() -> String {
    std::env::var("SOLANA_TRACKER_BASE_URL")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| {
            std::env::var("SOLANA_TRACKER_DATA_BASE_URL")
                .ok()
                .filter(|value| !value.trim().is_empty())
        })
        .unwrap_or_else(|| "https://data.solanatracker.io".to_string())
}

fn json_value_to_f64(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_i64().map(|value| value as f64))
        .or_else(|| value.as_u64().map(|value| value as f64))
        .or_else(|| value.as_str().and_then(|value| value.parse::<f64>().ok()))
}

fn json_value_to_non_empty_string(value: &Value) -> Option<String> {
    value
        .as_str()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn json_value_at_path<'a>(value: &'a Value, path: &[&str]) -> Option<&'a Value> {
    let mut current = value;
    for part in path {
        current = current.get(*part)?;
    }
    Some(current)
}

fn tracker_search_change_24h(value: &Value) -> Option<f64> {
    json_value_at_path(value, &["events", "24h", "priceChangePercentage"])
        .and_then(json_value_to_f64)
        .or_else(|| {
            json_value_at_path(value, &["events", "24h", "price_change_percentage"])
                .and_then(json_value_to_f64)
        })
        .or_else(|| value.get("priceChange24h").and_then(json_value_to_f64))
        .or_else(|| value.get("price_change_24h").and_then(json_value_to_f64))
        .or_else(|| json_value_at_path(value, &["priceChanges", "24h"]).and_then(json_value_to_f64))
        .or_else(|| json_value_at_path(value, &["priceChange", "24h"]).and_then(json_value_to_f64))
}

fn tracker_search_updated_at(value: &Value) -> Option<DateTime<Utc>> {
    value
        .get("lastUpdated")
        .or_else(|| value.get("createdAt"))
        .and_then(|value| {
            value
                .as_i64()
                .and_then(DateTime::<Utc>::from_timestamp_millis)
                .or_else(|| {
                    value.as_str().and_then(|value| {
                        DateTime::parse_from_rfc3339(value)
                            .ok()
                            .map(|value| value.with_timezone(&Utc))
                    })
                })
        })
}

fn tracker_search_candidate_from_value(value: &Value) -> Option<TokenSearchCandidate> {
    let token_mint = value
        .get("mint")
        .and_then(json_value_to_non_empty_string)
        .or_else(|| value.get("id").and_then(json_value_to_non_empty_string))?;

    let decimals = value
        .get("decimals")
        .and_then(Value::as_u64)
        .and_then(|value| u8::try_from(value).ok());

    Some(TokenSearchCandidate {
        token_mint,
        name: value.get("name").and_then(json_value_to_non_empty_string),
        symbol: value.get("symbol").and_then(json_value_to_non_empty_string),
        image_url: value.get("image").and_then(json_value_to_non_empty_string),
        decimals,
        price_usd: value.get("priceUsd").and_then(json_value_to_f64),
        change_24h_pct: tracker_search_change_24h(value),
        market_cap_usd: value.get("marketCapUsd").and_then(json_value_to_f64),
        volume_24h_usd: value
            .get("volume_24h")
            .and_then(json_value_to_f64)
            .or_else(|| value.get("volume24h").and_then(json_value_to_f64))
            .or_else(|| value.get("volume").and_then(json_value_to_f64)),
        updated_at: tracker_search_updated_at(value).unwrap_or_else(Utc::now),
        source: TokenSearchSource::ExternalTracker,
    })
}

fn parse_tracker_token_search_response(value: Value) -> TrackerTokenSearchResponse {
    let has_more = value
        .get("hasMore")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let candidates = value
        .get("data")
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter_map(tracker_search_candidate_from_value)
                .collect()
        })
        .unwrap_or_default();

    TrackerTokenSearchResponse {
        candidates,
        has_more,
    }
}

async fn fetch_tracker_search_candidates(
    cache_client: Option<&CacheClient>,
    query: &str,
    requested_limit: usize,
) -> TrackerTokenSearchResponse {
    let limit = requested_limit.clamp(1, 100);
    let cache_key = token_search_tracker_cache_key(query, limit);

    if let Some(cache_client) = cache_client {
        if let Ok(Some(cached)) = cache_client
            .get::<TrackerTokenSearchResponse>(&cache_key)
            .await
        {
            return cached;
        }
    }

    let client = match Client::builder().timeout(Duration::from_secs(6)).build() {
        Ok(client) => client,
        Err(_) => return TrackerTokenSearchResponse::default(),
    };

    let url = format!(
        "{}/search",
        token_search_tracker_base_url().trim_end_matches('/')
    );
    let mut request = client.get(url).query(&[
        ("query", query.to_string()),
        ("limit", limit.to_string()),
        ("hasImage", "true".to_string()),
        ("showPriceChanges", "true".to_string()),
    ]);

    if let Ok(api_key) = std::env::var("SOLANA_TRACKER_API_KEY") {
        if !api_key.trim().is_empty() {
            request = request.header("x-api-key", api_key.trim());
        }
    }

    let response = match request.send().await {
        Ok(response) => response,
        Err(_) => return TrackerTokenSearchResponse::default(),
    };
    let payload = match response.json::<Value>().await {
        Ok(payload) => payload,
        Err(_) => return TrackerTokenSearchResponse::default(),
    };

    let parsed = parse_tracker_token_search_response(payload);

    if let Some(cache_client) = cache_client {
        let _ = cache_client
            .set(
                &cache_key,
                &parsed,
                Duration::from_secs(TOKEN_SEARCH_TRACKER_CACHE_TTL_SECS),
            )
            .await;
    }

    parsed
}

fn parse_browse_tokens_timeframe_hours(raw: Option<&str>) -> Result<i64> {
    match raw.unwrap_or("24h").to_ascii_lowercase().as_str() {
        "24h" => Ok(24),
        "7d" => Ok(24 * 7),
        other => Err(AppError::BadRequest(format!(
            "Unsupported timeframe '{other}'. Allowed values: 24h, 7d"
        ))),
    }
}

fn parse_browse_tokens_sort_by(raw: &str) -> Result<&'static str> {
    match raw.to_ascii_lowercase().as_str() {
        "volume" | "volume_24h_usd" => Ok("volume"),
        "marketcap" | "market_cap_usd" => Ok("marketcap"),
        "change" | "change_24h_pct" => Ok("change"),
        "profit" | "profit_usd" => Ok("profit"),
        other => Err(AppError::BadRequest(format!(
            "Unsupported sort_by '{other}'. Allowed values: volume_24h_usd, market_cap_usd, change_24h_pct, profit_usd"
        ))),
    }
}

fn parse_browse_tokens_sort_order(raw: Option<&str>) -> Result<bool> {
    match raw.unwrap_or("desc").to_ascii_lowercase().as_str() {
        "asc" => Ok(true),
        "desc" => Ok(false),
        other => Err(AppError::BadRequest(format!(
            "Unsupported sort_order '{other}'. Allowed values: asc, desc"
        ))),
    }
}

async fn fetch_image_from_token_uri(http_client: &Client, token_uri: &str) -> Option<String> {
    let response = http_client.get(token_uri).send().await.ok()?;
    let body = response.text().await.ok()?;
    let json = serde_json::from_str::<Value>(&body).ok()?;
    json.get("image")
        .and_then(|value| value.as_str())
        .map(str::to_string)
}

pub(crate) async fn resolve_token_images_with_cache(
    cache_client: Option<&CacheClient>,
    token_uri_by_mint: &HashMap<String, String>,
) -> HashMap<String, String> {
    if token_uri_by_mint.is_empty() {
        return HashMap::new();
    }

    let http_client = match Client::builder().timeout(Duration::from_secs(5)).build() {
        Ok(client) => client,
        Err(_) => return HashMap::new(),
    };

    let mut image_by_mint = HashMap::new();
    for (token_mint, token_uri) in token_uri_by_mint {
        if token_uri.is_empty() {
            continue;
        }

        let cache_key = format!(
            "browse:token_image:v1:{}",
            general_purpose::URL_SAFE_NO_PAD.encode(token_uri)
        );

        if let Some(cache_client) = cache_client {
            if let Ok(Some(cached_image_url)) = cache_client.get::<String>(&cache_key).await {
                if !cached_image_url.is_empty() {
                    image_by_mint.insert(token_mint.clone(), cached_image_url);
                    continue;
                }
            }
        }

        let resolved = fetch_image_from_token_uri(&http_client, token_uri)
            .await
            .unwrap_or_else(|| token_uri.clone());
        image_by_mint.insert(token_mint.clone(), resolved.clone());

        if let Some(cache_client) = cache_client {
            let _ = cache_client
                .set(
                    &cache_key,
                    &resolved,
                    Duration::from_secs(BROWSE_TOKEN_IMAGE_CACHE_TTL_SECS),
                )
                .await;
        }
    }

    image_by_mint
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SolanaTrackerTopPerformer {
    token: SolanaTrackerTokenData,
    /// Pool list from which we derive price/mcap/volume.
    #[serde(default)]
    pools: Vec<SolanaTrackerPool>,
    /// Top-level 24h volume in USD (fallback only).
    #[serde(default)]
    volume24h: Option<f64>,
    /// Holder count (top-level `holders`).
    #[serde(default)]
    holders: Option<u64>,
    events: Option<HashMap<String, SolanaTrackerPriceEvent>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SolanaTrackerTokenData {
    mint: String,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
    #[serde(default)]
    image: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SolanaTrackerPriceEvent {
    price_change_percentage: Option<f64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SolanaTrackerPool {
    #[serde(default)]
    price: Option<SolanaTrackerPoolPrice>,
    #[serde(default)]
    market_cap: Option<SolanaTrackerPoolMarketCap>,
    #[serde(default)]
    txns: Option<SolanaTrackerPoolTxns>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SolanaTrackerPoolPrice {
    #[serde(default)]
    usd: Option<f64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SolanaTrackerPoolMarketCap {
    #[serde(default)]
    usd: Option<f64>,
}

/// Pool `txns` object: do not use `rename_all = "camelCase"` here — it would map `volume_24h`
/// to `volume24H`, while Solana Tracker sends `volume24h`.
#[derive(Debug, Clone, Deserialize)]
struct SolanaTrackerPoolTxns {
    #[serde(default, rename = "volume24h")]
    volume_24h: Option<f64>,
}

#[derive(Debug, Clone, Copy)]
struct TrackerPoolMetrics {
    price_usd: Option<f64>,
    market_cap_usd: Option<f64>,
    volume_24h_usd: Option<f64>,
}

fn best_tracker_pool_metrics(performer: &SolanaTrackerTopPerformer) -> TrackerPoolMetrics {
    let best_pool = performer
        .pools
        .iter()
        .filter_map(|pool| {
            let mcap = pool
                .market_cap
                .as_ref()
                .and_then(|mc| mc.usd)
                .unwrap_or(0.0);
            if mcap > 0.0 {
                Some((pool, mcap))
            } else {
                None
            }
        })
        .max_by(|a, b| a.1.total_cmp(&b.1))
        .map(|(pool, _)| pool);

    if let Some(pool) = best_pool {
        TrackerPoolMetrics {
            price_usd: pool.price.as_ref().and_then(|price| price.usd),
            market_cap_usd: pool.market_cap.as_ref().and_then(|mc| mc.usd),
            volume_24h_usd: pool
                .txns
                .as_ref()
                .and_then(|txns| txns.volume_24h)
                .or(performer.volume24h),
        }
    } else {
        TrackerPoolMetrics {
            price_usd: None,
            market_cap_usd: None,
            volume_24h_usd: performer.volume24h,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TrackerGainerSnapshot {
    token_mint: String,
    change_pct: f64,
    price_usd: Option<f64>,
    market_cap_usd: Option<f64>,
    volume_24h_usd: Option<f64>,
    holders: Option<u64>,
    name: Option<String>,
    symbol: Option<String>,
    image_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TrackerTokenMetadataSnapshot {
    name: Option<String>,
    symbol: Option<String>,
    image_url: Option<String>,
    price_usd: Option<f64>,
    market_cap_usd: Option<f64>,
    volume_24h_usd: Option<f64>,
    holder_count: Option<u64>,
    change_24h_pct: Option<f64>,
}

fn tracker_value_at_path<'a>(value: &'a Value, path: &[&str]) -> Option<&'a Value> {
    let mut cursor = value;
    for key in path {
        cursor = cursor.get(*key)?;
    }
    Some(cursor)
}

fn tracker_string_by_paths(value: &Value, paths: &[&[&str]]) -> Option<String> {
    paths.iter().find_map(|path| {
        tracker_value_at_path(value, path)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|raw| !raw.is_empty())
            .map(str::to_string)
    })
}

fn tracker_f64_by_paths(value: &Value, paths: &[&[&str]]) -> Option<f64> {
    paths.iter().find_map(|path| {
        tracker_value_at_path(value, path).and_then(|v| match v {
            Value::Number(n) => n.as_f64(),
            Value::String(s) => s.trim().parse::<f64>().ok(),
            _ => None,
        })
    })
}

fn tracker_u64_by_paths(value: &Value, paths: &[&[&str]]) -> Option<u64> {
    paths.iter().find_map(|path| {
        tracker_value_at_path(value, path).and_then(|v| match v {
            Value::Number(n) => n.as_u64(),
            Value::String(s) => s.trim().parse::<u64>().ok(),
            _ => None,
        })
    })
}

fn tracker_json_number_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}

/// Read 24h volume from the highest-`marketCap.usd` pool that has a positive `txns.volume24h`.
/// Some pools (e.g. Meteora DLMM) omit the `txns` object entirely, so using the single
/// highest-mcap pool would return `None` whenever that pool lacks txns data. Instead we scan
/// all pools and pick the one with the highest market cap *among those that report volume*.
fn tracker_volume_24h_from_pools_value(pools: &Value, token_mint: &str) -> Option<f64> {
    let rows = pools.as_array()?;
    // Track best (mcap, volume) where volume is present and positive.
    let mut best_mcap_with_vol: f64 = 0.0;
    let mut best_vol: Option<f64> = None;
    for pool in rows {
        let mcap = pool
            .get("marketCap")
            .and_then(|m| m.get("usd"))
            .and_then(tracker_json_number_f64)
            .or_else(|| {
                pool.get("market_cap")
                    .and_then(|m| m.get("usd"))
                    .and_then(tracker_json_number_f64)
            })
            .unwrap_or(0.0);
        if mcap <= 0.0 {
            continue;
        }
        let vol = pool
            .get("txns")
            .and_then(|t| t.get("volume24h"))
            .and_then(tracker_json_number_f64)
            .filter(|v| v.is_finite() && *v > 0.0);
        if let Some(v) = vol {
            if mcap > best_mcap_with_vol {
                best_mcap_with_vol = mcap;
                best_vol = Some(v);
            }
        }
    }
    best_vol
}

fn parse_tracker_pool_metrics(payload: &Value, token_mint: &str) -> TrackerPoolMetrics {
    let pools_value = tracker_value_at_path(payload, &["pools"])
        .or_else(|| tracker_value_at_path(payload, &["token", "pools"]))
        .or_else(|| tracker_value_at_path(payload, &["data", "pools"]))
        .or_else(|| tracker_value_at_path(payload, &["data", "token", "pools"]));
    let volume24h = tracker_f64_by_paths(
        payload,
        &[
            &["volume24h"],
            &["token", "volume24h"],
            &["data", "volume24h"],
            &["data", "token", "volume24h"],
        ],
    );

    if let Some(pools_value) = pools_value {
        match serde_json::from_value::<Vec<SolanaTrackerPool>>(pools_value.clone()) {
            Ok(pools) => {
                let best = pools
                    .iter()
                    .enumerate()
                    .filter_map(|(idx, pool)| {
                        let mcap = pool
                            .market_cap
                            .as_ref()
                            .and_then(|mc| mc.usd)
                            .unwrap_or(0.0);
                        if mcap > 0.0 {
                            Some((idx, pool, mcap))
                        } else {
                            None
                        }
                    })
                    .max_by(|a, b| a.2.total_cmp(&b.2));

                if let Some((idx, pool, best_mcap)) = best {
                    // Price and market cap come from the single highest-mcap pool.
                    let price = pool.price.as_ref().and_then(|price| price.usd);
                    let market_cap_usd = pool.market_cap.as_ref().and_then(|mc| mc.usd);

                    // Volume: use the highest-mcap pool that actually reports txns.volume_24h.
                    // The overall best pool may lack a `txns` object (some DEX pool types omit it),
                    // so we scan all pools and pick the one with the highest market cap that has
                    // positive volume data. This is consistent with the "best pool" approach while
                    // gracefully handling pools without transaction data.
                    let vol_from_best = pool
                        .txns
                        .as_ref()
                        .and_then(|txns| txns.volume_24h)
                        .filter(|v| v.is_finite() && *v > 0.0)
                        // serde missed txns.volume_24h — check raw JSON for same pool index
                        .or_else(|| {
                            pools_value
                                .as_array()
                                .and_then(|rows| rows.get(idx))
                                .and_then(|p| p.get("txns"))
                                .and_then(|t| t.get("volume24h"))
                                .and_then(tracker_json_number_f64)
                                .filter(|v| v.is_finite() && *v > 0.0)
                        });
                    let vol = vol_from_best
                        .or_else(|| {
                            // Best pool has no txns — find volume from highest-mcap pool that does.
                            let mut best_vol_mcap: f64 = 0.0;
                            let mut best_vol: Option<f64> = None;
                            for (i, p) in pools.iter().enumerate() {
                                if i == idx {
                                    continue; // already checked above
                                }
                                let pmcap =
                                    p.market_cap.as_ref().and_then(|mc| mc.usd).unwrap_or(0.0);
                                if pmcap <= 0.0 {
                                    continue;
                                }
                                let pv = p
                                    .txns
                                    .as_ref()
                                    .and_then(|t| t.volume_24h)
                                    .filter(|v| v.is_finite() && *v > 0.0)
                                    .or_else(|| {
                                        pools_value
                                            .as_array()
                                            .and_then(|rows| rows.get(i))
                                            .and_then(|raw| raw.get("txns"))
                                            .and_then(|t| t.get("volume24h"))
                                            .and_then(tracker_json_number_f64)
                                            .filter(|v| v.is_finite() && *v > 0.0)
                                    });
                                if let Some(v) = pv {
                                    if pmcap > best_vol_mcap {
                                        best_vol_mcap = pmcap;
                                        best_vol = Some(v);
                                    }
                                }
                            }
                            best_vol
                        })
                        .or(volume24h);

                    let volume_parse_path = if vol_from_best.is_some() {
                        "serde.pools[best_mcap_idx].txns.volume_24h (or raw_json fallback)"
                    } else if vol.is_some() && volume24h.is_none() {
                        "serde.pools[next_best_mcap_with_txns].txns.volume_24h"
                    } else if volume24h.is_some() {
                        "top-level volume24h path"
                    } else {
                        "no volume found in any pool or top-level path"
                    };
                    return TrackerPoolMetrics {
                        price_usd: price,
                        market_cap_usd,
                        volume_24h_usd: vol,
                    };
                }
            }
            Err(err) => {
                tracing::warn!(
                    target: "browse_watchlist_tracker",
                    token_mint = %token_mint,
                    error = %err,
                    pools_array_len = ?pools_value.as_array().map(|rows| rows.len()),
                    "Solana Tracker pools failed to deserialize; check SolanaTrackerPool field names vs API"
                );
            }
        }
    } else {
        tracing::debug!(
            target: "browse_watchlist_tracker",
            token_mint = %token_mint,
            "Solana Tracker payload has no pools array at expected paths"
        );
    }

    let fallback = TrackerPoolMetrics {
        price_usd: None,
        market_cap_usd: None,
        volume_24h_usd: volume24h,
    };
    fallback
}

fn parse_tracker_token_metadata(payload: &Value, token_mint: &str) -> TrackerTokenMetadataSnapshot {
    let pool_metrics = parse_tracker_pool_metrics(payload, token_mint);
    let volume_24h_usd = pool_metrics
        .volume_24h_usd
        .filter(|v| v.is_finite() && *v > 0.0)
        .or_else(|| {
            tracker_value_at_path(payload, &["pools"])
                .or_else(|| tracker_value_at_path(payload, &["token", "pools"]))
                .or_else(|| tracker_value_at_path(payload, &["data", "pools"]))
                .or_else(|| tracker_value_at_path(payload, &["data", "token", "pools"]))
                .and_then(|pools| tracker_volume_24h_from_pools_value(pools, token_mint))
        });
    if let Some(v) = volume_24h_usd {
        let used_raw_fallback = pool_metrics
            .volume_24h_usd
            .filter(|x| x.is_finite() && *x > 0.0)
            .is_none();
        tracing::info!(
            target: "browse_watchlist_tracker",
            token_mint = %token_mint,
            volume_24h_usd = v,
            final_volume_source = if used_raw_fallback {
                "raw_json_pools_after_serde_empty_or_zero"
            } else {
                "serde_pool_metrics (see prior pool metrics log)"
            },
            "Solana Tracker: final volume_24h_usd for token metadata"
        );
    } else {
        tracing::info!(
            target: "browse_watchlist_tracker",
            token_mint = %token_mint,
            final_volume_source = "none",
            "Solana Tracker: final volume_24h_usd is absent"
        );
    }
    TrackerTokenMetadataSnapshot {
        name: tracker_string_by_paths(
            payload,
            &[
                &["token", "name"],
                &["data", "token", "name"],
                &["data", "name"],
                &["name"],
            ],
        ),
        symbol: tracker_string_by_paths(
            payload,
            &[
                &["token", "symbol"],
                &["data", "token", "symbol"],
                &["data", "symbol"],
                &["symbol"],
            ],
        ),
        image_url: tracker_string_by_paths(
            payload,
            &[
                &["token", "image"],
                &["token", "imageUrl"],
                &["data", "token", "image"],
                &["data", "token", "imageUrl"],
                &["data", "image"],
                &["data", "imageUrl"],
                &["image"],
                &["imageUrl"],
            ],
        ),
        price_usd: pool_metrics.price_usd.or_else(|| {
            tracker_f64_by_paths(
                payload,
                &[
                    &["price", "usd"],
                    &["token", "price", "usd"],
                    &["data", "price", "usd"],
                    &["data", "token", "price", "usd"],
                ],
            )
        }),
        market_cap_usd: pool_metrics.market_cap_usd.or_else(|| {
            tracker_f64_by_paths(
                payload,
                &[
                    &["marketCap", "usd"],
                    &["market_cap", "usd"],
                    &["token", "marketCap", "usd"],
                    &["token", "market_cap", "usd"],
                    &["data", "marketCap", "usd"],
                    &["data", "market_cap", "usd"],
                ],
            )
        }),
        volume_24h_usd,
        holder_count: tracker_u64_by_paths(
            payload,
            &[
                &["holders"],
                &["token", "holders"],
                &["data", "holders"],
                &["data", "token", "holders"],
            ],
        ),
        change_24h_pct: tracker_f64_by_paths(
            payload,
            &[
                &["events", "24h", "priceChangePercentage"],
                &["token", "events", "24h", "priceChangePercentage"],
                &["data", "events", "24h", "priceChangePercentage"],
                &["data", "token", "events", "24h", "priceChangePercentage"],
            ],
        ),
    }
}

async fn fetch_solana_tracker_token_metadata(
    cache_client: Option<&CacheClient>,
    token_mint: &str,
    correlation_id: Uuid,
) -> Option<TrackerTokenMetadataSnapshot> {
    if is_stm_platform_token_mint(token_mint) {
        tracing::debug!(
            target: "browse_watchlist_tracker",
            correlation_id = %correlation_id,
            token_mint = %token_mint,
            "Solana Tracker skipped: STM platform mint suffix"
        );
        return None;
    }

    let cache_key = format!("browse:tracker:token_meta:v5:{token_mint}");
    if let Some(cache_client) = cache_client {
        if let Ok(Some(cached)) = cache_client
            .get::<TrackerTokenMetadataSnapshot>(&cache_key)
            .await
        {
            return Some(cached);
        }
    }

    let base_url = std::env::var("SOLANA_TRACKER_DATA_BASE_URL")
        .unwrap_or_else(|_| "https://data.solanatracker.io".to_string());
    let url = format!("{}/tokens/{token_mint}", base_url.trim_end_matches('/'));
    let has_api_key = std::env::var("SOLANA_TRACKER_API_KEY")
        .ok()
        .filter(|k| !k.trim().is_empty())
        .is_some();
    let client = Client::builder()
        .timeout(Duration::from_secs(6))
        .build()
        .ok()?;
    let mut request = client.get(url.clone());
    if let Ok(api_key) = std::env::var("SOLANA_TRACKER_API_KEY") {
        if !api_key.trim().is_empty() {
            request = request.header("x-api-key", api_key.trim());
        }
    }
    let response = match request.send().await {
        Ok(r) => r,
        Err(err) => {
            tracing::warn!(
                target: "browse_watchlist_tracker",
                correlation_id = %correlation_id,
                token_mint = %token_mint,
                url = %url,
                error = %err,
                "Solana Tracker token HTTP request failed"
            );
            return None;
        }
    };
    let status = response.status();
    if !status.is_success() {
        tracing::warn!(
            target: "browse_watchlist_tracker",
            correlation_id = %correlation_id,
            token_mint = %token_mint,
            url = %url,
            status = %status,
            "Solana Tracker token returned non-success status"
        );
        return None;
    }
    let payload = match response.json::<Value>().await {
        Ok(p) => p,
        Err(err) => {
            tracing::warn!(
                target: "browse_watchlist_tracker",
                correlation_id = %correlation_id,
                token_mint = %token_mint,
                error = %err,
                "Solana Tracker token response JSON parse failed"
            );
            return None;
        }
    };
    let metadata = parse_tracker_token_metadata(&payload, token_mint);
    if metadata.name.is_none()
        && metadata.symbol.is_none()
        && metadata.image_url.is_none()
        && metadata.price_usd.is_none()
        && metadata.market_cap_usd.is_none()
        && metadata.volume_24h_usd.is_none()
        && metadata.holder_count.is_none()
        && metadata.change_24h_pct.is_none()
    {
        return None;
    }

    if let Some(cache_client) = cache_client {
        let _ = cache_client
            .set(
                &cache_key,
                &metadata,
                Duration::from_secs(BROWSE_TRACKER_TOKEN_CACHE_TTL_SECS),
            )
            .await;
    }

    Some(metadata)
}

async fn fetch_solana_tracker_positive_changes(
    cache_client: Option<&CacheClient>,
    timeframe: &str,
) -> HashMap<String, TrackerGainerSnapshot> {
    let cache_key = format!("browse:gainers:tracker:v1:{timeframe}");
    if let Some(cache_client) = cache_client {
        if let Ok(Some(cached)) = cache_client
            .get::<HashMap<String, TrackerGainerSnapshot>>(&cache_key)
            .await
        {
            return cached;
        }
    }

    let base_url = std::env::var("SOLANA_TRACKER_DATA_BASE_URL")
        .unwrap_or_else(|_| "https://data.solanatracker.io".to_string());
    let url = format!(
        "{}/top-performers/{}",
        base_url.trim_end_matches('/'),
        timeframe
    );
    let client = match Client::builder().timeout(Duration::from_secs(6)).build() {
        Ok(client) => client,
        Err(_) => return HashMap::new(),
    };
    let mut request = client.get(url);
    if let Ok(api_key) = std::env::var("SOLANA_TRACKER_API_KEY") {
        if !api_key.trim().is_empty() {
            request = request.header("x-api-key", api_key.trim());
        }
    }

    let response = match request.send().await {
        Ok(response) => response,
        Err(_) => return HashMap::new(),
    };
    let performers = match response.json::<Vec<SolanaTrackerTopPerformer>>().await {
        Ok(payload) => payload,
        Err(_) => return HashMap::new(),
    };

    let mut out: HashMap<String, TrackerGainerSnapshot> = HashMap::new();
    for performer in performers {
        let maybe_change = performer
            .events
            .as_ref()
            .and_then(|events| events.get(timeframe))
            .and_then(|event| event.price_change_percentage);
        if let Some(change_pct) = maybe_change {
            if change_pct > 0.0 {
                let mint = performer.token.mint.clone();
                let name = performer.token.name.clone();
                let symbol = performer.token.symbol.clone();
                let image_url = performer.token.image.clone();
                let pool_metrics = best_tracker_pool_metrics(&performer);
                let snapshot = TrackerGainerSnapshot {
                    token_mint: mint.clone(),
                    change_pct,
                    price_usd: pool_metrics.price_usd,
                    market_cap_usd: pool_metrics.market_cap_usd,
                    volume_24h_usd: pool_metrics.volume_24h_usd,
                    holders: performer.holders.map(|h| h as u64),
                    name,
                    symbol,
                    image_url,
                };
                out.insert(mint, snapshot);
            }
        }
    }

    if let Some(cache_client) = cache_client {
        let _ = cache_client
            .set(
                &cache_key,
                &out,
                Duration::from_secs(BROWSE_GAINERS_CACHE_TTL_SECS),
            )
            .await;
    }

    out
}

async fn fetch_solana_tracker_trending(
    cache_client: Option<&CacheClient>,
    timeframe: &str,
) -> HashMap<String, TrackerGainerSnapshot> {
    let cache_key = format!("browse:trending:tracker:v1:{timeframe}");
    if let Some(cache_client) = cache_client {
        if let Ok(Some(cached)) = cache_client
            .get::<HashMap<String, TrackerGainerSnapshot>>(&cache_key)
            .await
        {
            return cached;
        }
    }

    let base_url = std::env::var("SOLANA_TRACKER_DATA_BASE_URL")
        .unwrap_or_else(|_| "https://data.solanatracker.io".to_string());
    let url = format!(
        "{}/tokens/trending/{}",
        base_url.trim_end_matches('/'),
        timeframe
    );
    let client = match Client::builder().timeout(Duration::from_secs(6)).build() {
        Ok(client) => client,
        Err(_) => return HashMap::new(),
    };
    let mut request = client.get(url);
    if let Ok(api_key) = std::env::var("SOLANA_TRACKER_API_KEY") {
        if !api_key.trim().is_empty() {
            request = request.header("x-api-key", api_key.trim());
        }
    }

    let response = match request.send().await {
        Ok(response) => response,
        Err(_) => return HashMap::new(),
    };
    let performers = match response.json::<Vec<SolanaTrackerTopPerformer>>().await {
        Ok(payload) => payload,
        Err(_) => return HashMap::new(),
    };

    let mut out: HashMap<String, TrackerGainerSnapshot> = HashMap::new();
    for performer in performers {
        let mint = performer.token.mint.clone();
        let pool_metrics = best_tracker_pool_metrics(&performer);
        let change_pct = performer
            .events
            .as_ref()
            .and_then(|events| events.get(timeframe))
            .and_then(|event| event.price_change_percentage)
            .or_else(|| {
                performer
                    .events
                    .as_ref()
                    .and_then(|events| events.get("24h"))
                    .and_then(|event| event.price_change_percentage)
            })
            .unwrap_or(0.0);

        out.insert(
            mint.clone(),
            TrackerGainerSnapshot {
                token_mint: mint,
                change_pct,
                price_usd: pool_metrics.price_usd,
                market_cap_usd: pool_metrics.market_cap_usd,
                volume_24h_usd: pool_metrics.volume_24h_usd,
                holders: performer.holders,
                name: performer.token.name.clone(),
                symbol: performer.token.symbol.clone(),
                image_url: performer.token.image.clone(),
            },
        );
    }

    if let Some(cache_client) = cache_client {
        let _ = cache_client
            .set(
                &cache_key,
                &out,
                Duration::from_secs(BROWSE_GAINERS_CACHE_TTL_SECS),
            )
            .await;
    }

    out
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TrackerGraduatedSnapshot {
    token_mint: String,
    name: Option<String>,
    symbol: Option<String>,
    image_url: Option<String>,
    price_usd: Option<f64>,
    market_cap_usd: Option<f64>,
    volume_24h_usd: Option<f64>,
    holders: Option<u64>,
    change_pct_by_timeframe: HashMap<String, f64>,
}

async fn fetch_solana_tracker_graduated(
    cache_client: Option<&CacheClient>,
) -> Vec<TrackerGraduatedSnapshot> {
    let cache_key = "browse:graduated:tracker:v1";
    if let Some(cache_client) = cache_client {
        if let Ok(Some(cached)) = cache_client
            .get::<Vec<TrackerGraduatedSnapshot>>(cache_key)
            .await
        {
            return cached;
        }
    }

    let base_url = std::env::var("SOLANA_TRACKER_DATA_BASE_URL")
        .unwrap_or_else(|_| "https://data.solanatracker.io".to_string());
    let url = format!(
        "{}/tokens/multi/graduated?limit=100&page=1",
        base_url.trim_end_matches('/')
    );
    let client = match Client::builder().timeout(Duration::from_secs(6)).build() {
        Ok(client) => client,
        Err(_) => return Vec::new(),
    };
    let mut request = client.get(url);
    if let Ok(api_key) = std::env::var("SOLANA_TRACKER_API_KEY") {
        if !api_key.trim().is_empty() {
            request = request.header("x-api-key", api_key.trim());
        }
    }

    let response = match request.send().await {
        Ok(response) => response,
        Err(_) => return Vec::new(),
    };
    let performers = match response.json::<Vec<SolanaTrackerTopPerformer>>().await {
        Ok(payload) => payload,
        Err(_) => return Vec::new(),
    };

    let mut result = Vec::with_capacity(performers.len());
    for performer in performers {
        let mint = performer.token.mint.clone();
        let pool_metrics = best_tracker_pool_metrics(&performer);
        let mut change_pct_by_timeframe = HashMap::new();
        if let Some(events) = performer.events.as_ref() {
            for (tf, ev) in events {
                if let Some(pct) = ev.price_change_percentage {
                    change_pct_by_timeframe.insert(tf.clone(), pct);
                }
            }
        }
        result.push(TrackerGraduatedSnapshot {
            token_mint: mint,
            name: performer.token.name.clone(),
            symbol: performer.token.symbol.clone(),
            image_url: performer.token.image.clone(),
            price_usd: pool_metrics.price_usd,
            market_cap_usd: pool_metrics.market_cap_usd,
            volume_24h_usd: pool_metrics.volume_24h_usd,
            holders: performer.holders.map(|h| h as u64),
            change_pct_by_timeframe,
        });
    }

    if let Some(cache_client) = cache_client {
        let _ = cache_client
            .set(
                cache_key,
                &result,
                Duration::from_secs(BROWSE_GAINERS_CACHE_TTL_SECS),
            )
            .await;
    }

    result
}

#[utoipa::path(
    get,
    path = "/api/v1/browse/tokens",
    params(BrowseTokensQuery),
    responses(
        (status = 200, description = "Browse tokens list by category", body = BrowseTokensResponse),
        (status = 400, description = "Invalid query parameters"),
        (status = 401, description = "Unauthorized — authentication required for category=watchlist"),
        (status = 503, description = "ClickHouse unavailable"),
        (status = 500, description = "Internal server error")
    ),
    security(
        (),
        ("bearer_auth" = [])
    ),
    tag = "Browse"
)]
pub async fn get_browse_tokens(
    OptionalAuthenticatedUser(user): OptionalAuthenticatedUser,
    State(state): State<AppState>,
    Query(query): Query<BrowseTokensQuery>,
    correlation_id: Option<axum::Extension<CorrelationId>>,
) -> Result<Json<BrowseTokensResponse>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(uuid::Uuid::new_v4);

    let category = query.category.trim().to_ascii_lowercase();
    if category != "most_held"
        && category != "streamfun"
        && category != "gainers"
        && category != "graduated"
        && category != "trending"
        && category != "home"
        && category != "watchlist"
    {
        return Err(AppError::BadRequest(format!(
            "Unsupported category '{}'. Allowed values: most_held, streamfun, gainers, graduated, trending, home, watchlist",
            query.category
        )));
    }

    let limit = query.limit.unwrap_or(20).clamp(1, 100);
    let offset = parse_trending_cursor(query.cursor).unwrap_or(0);

    let q = query
        .q
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    if let Some(search_query) = q {
        if search_query.len() > MAX_SEARCH_QUERY_LENGTH {
            return Err(AppError::BadRequest(format!(
                "Search query exceeds maximum length of {MAX_SEARCH_QUERY_LENGTH} characters",
            )));
        }
    }

    if category == "home" {
        let home_tokens = state
            .browse_home_token_queries
            .list_active(q, (limit + 1) as i64, offset as i64)
            .await
            .map_err(|e| {
                AppError::Internal(format!("Failed to fetch home token candidates: {e}"))
            })?;

        let has_more = home_tokens.len() > limit;
        let next_cursor = if has_more {
            Some(create_trending_cursor(offset + limit))
        } else {
            None
        };
        let home_tokens = if has_more {
            home_tokens.into_iter().take(limit).collect::<Vec<_>>()
        } else {
            home_tokens
        };

        tracing::info!(
            correlation_id = %correlation_id,
            category = %category,
            limit,
            offset,
            has_query = q.is_some(),
            token_count = home_tokens.len(),
            "Fetching curated home browse tokens"
        );

        if home_tokens.is_empty() {
            return Ok(Json(BrowseTokensResponse {
                tokens: Vec::new(),
                next_cursor: None,
                has_more: false,
            }));
        }

        let token_mints: Vec<String> = home_tokens
            .iter()
            .map(|token| token.token_mint.clone())
            .collect();
        let snapshot_context = MarketSnapshotContext::from_state(&state);
        let sol_usd_price =
            get_sol_price_usd(state.cache_client.as_deref(), "browse_home_tokens").await;
        let (snapshots_result, metrics_result, metadata_result, headline_result, ohlc_result) = tokio::join!(
            load_snapshots_for_tokens(&snapshot_context, &token_mints),
            state
                .trade_indexing_queries
                .get_batch_token_metrics(&token_mints, sol_usd_price),
            state
                .token_indexing_queries
                .get_tokens_by_mints(&token_mints),
            state
                .trade_indexing_queries
                .get_token_headline_metrics(&token_mints),
            state
                .trade_indexing_queries
                .get_batch_ohlc_candles(&token_mints, HOUR_MS, Some(26))
        );

        let snapshots = snapshots_result.unwrap_or_default();
        let batch_metrics = metrics_result
            .map_err(|e| AppError::Internal(format!("Failed to fetch batch token metrics: {e}")))?;
        let metadata = metadata_result.map_err(|e| {
            AppError::Internal(format!(
                "Failed to fetch token metadata for home browse tokens: {e}"
            ))
        })?;
        let headline_metrics = headline_result.map_err(|e| {
            AppError::Internal(format!(
                "Failed to fetch headline token metrics for home browse tokens: {e}"
            ))
        })?;
        let ohlc_map = ohlc_result.map_err(|e| {
            AppError::Internal(format!(
                "Failed to fetch OHLC candles for home browse tokens: {e}"
            ))
        })?;

        let metadata_by_mint: HashMap<String, _> = metadata
            .into_iter()
            .map(|token| (token.token_mint.clone(), token))
            .collect();
        let headline_by_mint: HashMap<String, _> = headline_metrics
            .into_iter()
            .map(|metrics| (metrics.token_mint.clone(), metrics))
            .collect();
        let token_uri_by_mint: HashMap<String, String> = metadata_by_mint
            .iter()
            .map(|(mint, token)| (mint.clone(), token.token_uri.clone()))
            .collect();
        let resolved_image_by_mint =
            resolve_token_images_with_cache(state.cache_client.as_deref(), &token_uri_by_mint)
                .await;

        let tokens = home_tokens
            .into_iter()
            .map(|home_token| {
                let token_mint = home_token.token_mint.clone();
                let snapshot = snapshots.get(&token_mint);
                let metadata = metadata_by_mint.get(&token_mint);
                let headline = headline_by_mint.get(&token_mint);
                let volume_24h_usd = batch_metrics
                    .get(&token_mint)
                    .and_then(|m| m.volume_24h.to_f64())
                    .unwrap_or(0.0);
                let price_usd = batch_metrics
                    .get(&token_mint)
                    .and_then(|m| m.current_price_in_usd.to_f64())
                    .or_else(|| snapshot.and_then(|value| value.current_price_usd))
                    .unwrap_or(0.0);
                let market_cap_usd = headline
                    .and_then(|h| h.market_cap.and_then(|m| m.to_f64()))
                    .map(|market_cap_sol| market_cap_sol * sol_usd_price)
                    .or_else(|| snapshot.map(|value| value.market_cap_usd))
                    .unwrap_or(0.0);
                let change_24h_pct = ohlc_map
                    .get(&token_mint)
                    .and_then(|candles| {
                        let chart_candles: Vec<ChartCandleV2> = candles
                            .iter()
                            .map(|c| ChartCandleV2 {
                                time: c.bucket_ts,
                                open: c.open.normalize().to_string(),
                                high: c.high.normalize().to_string(),
                                low: c.low.normalize().to_string(),
                                close: c.close.normalize().to_string(),
                                volume: c.volume.normalize().to_string(),
                            })
                            .collect();

                        compute_rolling_change_from_chart_candles(
                            &chart_candles,
                            "browse_home_tokens",
                        )
                    })
                    .and_then(|rolling| rolling.percent_change.parse::<f64>().ok())
                    .or_else(|| snapshot.map(|value| value.price_change_pct_24h))
                    .unwrap_or(0.0);

                BrowseTokenEntry {
                    token_mint: token_mint.clone(),
                    name: home_token.display_name.clone(),
                    symbol: home_token.display_name,
                    image_url: resolved_image_by_mint
                        .get(&token_mint)
                        .cloned()
                        .or_else(|| snapshot.map(|value| value.image_url.clone()))
                        .or_else(|| metadata.map(|value| value.token_uri.clone()))
                        .unwrap_or_default(),
                    price_usd,
                    market_cap_usd,
                    change_24h_pct,
                    volume_24h_usd,
                    profit_usd: None,
                    holder_count: headline
                        .map(|value| value.total_holders.max(0) as u64)
                        .unwrap_or(0),
                }
            })
            .collect();

        return Ok(Json(BrowseTokensResponse {
            tokens,
            next_cursor,
            has_more,
        }));
    }

    if category == "watchlist" {
        let user = user.as_ref().ok_or_else(|| {
            AppError::Unauthorized("Authentication required to access watchlist".to_string())
        })?;

        let token_mints = state
            .watchlist_queries
            .get_watchlist_mints(user.user_id)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to fetch watchlist: {e}")))?;

        tracing::info!(
            correlation_id = %correlation_id,
            user_id = %user.user_id,
            token_count = token_mints.len(),
            limit,
            offset,
            "Fetching watchlist browse tokens"
        );

        if token_mints.is_empty() {
            return Ok(Json(BrowseTokensResponse {
                tokens: Vec::new(),
                next_cursor: None,
                has_more: false,
            }));
        }

        let sort_by =
            parse_browse_tokens_sort_by(query.sort_by.as_deref().unwrap_or("volume_24h_usd"))?;
        let sort_asc = parse_browse_tokens_sort_order(query.sort_order.as_deref())?;

        let snapshot_context = MarketSnapshotContext::from_state(&state);
        let sol_usd_price =
            get_sol_price_usd(state.cache_client.as_deref(), "browse_watchlist").await;
        let (snapshots_result, metrics_result, metadata_result, headline_result, ohlc_result) = tokio::join!(
            load_snapshots_for_tokens(&snapshot_context, &token_mints),
            state
                .trade_indexing_queries
                .get_batch_token_metrics(&token_mints, sol_usd_price),
            state
                .token_indexing_queries
                .get_tokens_by_mints(&token_mints),
            state
                .trade_indexing_queries
                .get_token_headline_metrics(&token_mints),
            state
                .trade_indexing_queries
                .get_batch_ohlc_candles(&token_mints, HOUR_MS, Some(26))
        );

        let snapshots = snapshots_result.unwrap_or_default();
        let batch_metrics = metrics_result
            .map_err(|e| AppError::Internal(format!("Failed to fetch batch token metrics: {e}")))?;
        let metadata = metadata_result.map_err(|e| {
            AppError::Internal(format!("Failed to fetch token metadata for watchlist: {e}"))
        })?;
        let headline_metrics = headline_result.map_err(|e| {
            AppError::Internal(format!(
                "Failed to fetch headline token metrics for watchlist: {e}"
            ))
        })?;
        let ohlc_map = ohlc_result.map_err(|e| {
            AppError::Internal(format!("Failed to fetch OHLC candles for watchlist: {e}"))
        })?;

        let metadata_by_mint: HashMap<String, _> = metadata
            .into_iter()
            .map(|t| (t.token_mint.clone(), t))
            .collect();
        let headline_by_mint: HashMap<String, _> = headline_metrics
            .into_iter()
            .map(|m| (m.token_mint.clone(), m))
            .collect();
        let token_uri_by_mint: HashMap<String, String> = metadata_by_mint
            .iter()
            .map(|(mint, t)| (mint.clone(), t.token_uri.clone()))
            .collect();
        let resolved_image_by_mint =
            resolve_token_images_with_cache(state.cache_client.as_deref(), &token_uri_by_mint)
                .await;
        let tracker_fallback_mints: Vec<String> = token_mints
            .iter()
            .filter(|token_mint| {
                if is_stm_platform_token_mint(token_mint) {
                    return false;
                }
                let no_local_row = !metadata_by_mint.contains_key(*token_mint)
                    && !snapshots.contains_key(*token_mint);
                let batch_vol = batch_metrics
                    .get(*token_mint)
                    .and_then(|m| m.volume_24h.to_f64())
                    .unwrap_or(0.0);
                no_local_row || batch_vol <= 0.0
            })
            .cloned()
            .collect();
        let mut tracker_metadata_by_mint: HashMap<String, TrackerTokenMetadataSnapshot> =
            HashMap::new();
        for token_mint in tracker_fallback_mints {
            if let Some(metadata) = fetch_solana_tracker_token_metadata(
                state.cache_client.as_deref(),
                &token_mint,
                correlation_id,
            )
            .await
            {
                tracker_metadata_by_mint.insert(token_mint, metadata);
            }
        }

        let mut tokens: Vec<BrowseTokenEntry> = token_mints
            .into_iter()
            .map(|token_mint| {
                let snapshot = snapshots.get(&token_mint);
                let meta = metadata_by_mint.get(&token_mint);
                let headline = headline_by_mint.get(&token_mint);
                let tracker_meta = tracker_metadata_by_mint.get(&token_mint);
                let local_volume_24h_usd = batch_metrics
                    .get(&token_mint)
                    .and_then(|m| m.volume_24h.to_f64())
                    .unwrap_or(0.0);
                let volume_24h_usd = if local_volume_24h_usd > 0.0 {
                    local_volume_24h_usd
                } else {
                    tracker_meta.and_then(|m| m.volume_24h_usd).unwrap_or(0.0)
                };
                if local_volume_24h_usd <= 0.0 {}
                let local_price_usd = batch_metrics
                    .get(&token_mint)
                    .and_then(|m| m.current_price_in_usd.to_f64())
                    .or_else(|| snapshot.and_then(|s| s.current_price_usd))
                    .unwrap_or(0.0);
                let price_usd = if local_price_usd > 0.0 {
                    local_price_usd
                } else {
                    tracker_meta.and_then(|m| m.price_usd).unwrap_or(0.0)
                };
                let local_market_cap_usd = headline
                    .and_then(|h| h.market_cap.and_then(|m| m.to_f64()))
                    .map(|sol| sol * sol_usd_price)
                    .or_else(|| snapshot.map(|s| s.market_cap_usd))
                    .unwrap_or(0.0);
                let market_cap_usd = if local_market_cap_usd > 0.0 {
                    local_market_cap_usd
                } else {
                    tracker_meta.and_then(|m| m.market_cap_usd).unwrap_or(0.0)
                };
                let change_24h_pct = ohlc_map
                    .get(&token_mint)
                    .and_then(|candles| {
                        let chart_candles: Vec<ChartCandleV2> = candles
                            .iter()
                            .map(|c| ChartCandleV2 {
                                time: c.bucket_ts,
                                open: c.open.normalize().to_string(),
                                high: c.high.normalize().to_string(),
                                low: c.low.normalize().to_string(),
                                close: c.close.normalize().to_string(),
                                volume: c.volume.normalize().to_string(),
                            })
                            .collect();
                        compute_rolling_change_from_chart_candles(
                            &chart_candles,
                            "browse_watchlist",
                        )
                    })
                    .and_then(|rolling| rolling.percent_change.parse::<f64>().ok())
                    .or_else(|| snapshot.map(|s| s.price_change_pct_24h))
                    .or_else(|| tracker_meta.and_then(|m| m.change_24h_pct))
                    .unwrap_or(0.0);

                BrowseTokenEntry {
                    token_mint: token_mint.clone(),
                    name: meta
                        .map(|m| m.token_name.clone())
                        .or_else(|| snapshot.map(|s| s.name.clone()))
                        .or_else(|| tracker_meta.and_then(|m| m.name.clone()))
                        .unwrap_or_else(|| token_mint.clone()),
                    symbol: meta
                        .map(|m| m.token_symbol.clone())
                        .or_else(|| snapshot.map(|s| s.symbol.clone()))
                        .or_else(|| tracker_meta.and_then(|m| m.symbol.clone()))
                        .unwrap_or_else(|| token_mint.chars().take(6).collect()),
                    image_url: resolved_image_by_mint
                        .get(&token_mint)
                        .cloned()
                        .or_else(|| snapshot.map(|s| s.image_url.clone()))
                        .or_else(|| tracker_meta.and_then(|m| m.image_url.clone()))
                        .or_else(|| meta.map(|m| m.token_uri.clone()))
                        .unwrap_or_default(),
                    price_usd,
                    market_cap_usd,
                    change_24h_pct,
                    volume_24h_usd,
                    profit_usd: None,
                    holder_count: {
                        let local_holder_count =
                            headline.map(|h| h.total_holders.max(0) as u64).unwrap_or(0);
                        if local_holder_count > 0 {
                            local_holder_count
                        } else {
                            tracker_meta.and_then(|m| m.holder_count).unwrap_or(0)
                        }
                    },
                }
            })
            .collect();

        tokens.sort_by(|a, b| {
            let ord = match sort_by {
                "marketcap" => a.market_cap_usd.total_cmp(&b.market_cap_usd),
                "change" => a.change_24h_pct.total_cmp(&b.change_24h_pct),
                _ => a.volume_24h_usd.total_cmp(&b.volume_24h_usd),
            };
            let ord = if sort_asc { ord } else { ord.reverse() };
            ord.then_with(|| a.token_mint.cmp(&b.token_mint))
        });

        if offset >= tokens.len() {
            return Ok(Json(BrowseTokensResponse {
                tokens: Vec::new(),
                next_cursor: None,
                has_more: false,
            }));
        }

        let end_index = std::cmp::min(offset + limit, tokens.len());
        let has_more = end_index < tokens.len();
        let next_cursor = if has_more {
            Some(create_trending_cursor(end_index))
        } else {
            None
        };

        return Ok(Json(BrowseTokensResponse {
            tokens: tokens[offset..end_index].to_vec(),
            next_cursor,
            has_more,
        }));
    }

    let timeframe_hours = if category == "most_held" {
        parse_browse_tokens_timeframe_hours(query.timeframe.as_deref())?
    } else {
        24
    };
    let timeframe_label = query
        .timeframe
        .as_deref()
        .unwrap_or("24h")
        .trim()
        .to_ascii_lowercase();
    if (category == "gainers" || category == "graduated" || category == "trending")
        && !matches!(
            timeframe_label.as_str(),
            "5m" | "30m" | "1h" | "6h" | "12h" | "24h"
        )
    {
        return Err(AppError::BadRequest(
            "Unsupported timeframe. Allowed values: 5m, 30m, 1h, 6h, 12h, 24h".to_string(),
        ));
    }
    let default_sort_by = if category == "gainers" {
        "profit_usd"
    } else {
        "volume_24h_usd"
    };
    let sort_by = parse_browse_tokens_sort_by(query.sort_by.as_deref().unwrap_or(default_sort_by))?;
    let sort_asc = parse_browse_tokens_sort_order(query.sort_order.as_deref())?;

    let candidate_limit = ((offset + limit).saturating_mul(6)).clamp(300, 5_000);

    tracing::info!(
        correlation_id = %correlation_id,
        category = %category,
        timeframe_hours = timeframe_hours,
        sort_by = %sort_by,
        sort_asc = sort_asc,
        limit = limit,
        offset = offset,
        candidate_limit = candidate_limit,
        has_query = q.is_some(),
        "Fetching browse tokens by category"
    );

    // Dedicated path for Solana Tracker graduated tokens.
    if category == "graduated" {
        let graduated = fetch_solana_tracker_graduated(state.cache_client.as_deref()).await;
        if graduated.is_empty() {
            return Ok(Json(BrowseTokensResponse {
                tokens: Vec::new(),
                next_cursor: None,
                has_more: false,
            }));
        }

        let mut tokens: Vec<BrowseTokenEntry> = graduated
            .into_iter()
            .map(|g| {
                let change_pct = g
                    .change_pct_by_timeframe
                    .get(&timeframe_label)
                    .copied()
                    .unwrap_or_else(|| {
                        g.change_pct_by_timeframe.get("24h").copied().unwrap_or(0.0)
                    });
                BrowseTokenEntry {
                    token_mint: g.token_mint.clone(),
                    name: g.name.unwrap_or_else(|| g.token_mint.clone()),
                    symbol: g
                        .symbol
                        .unwrap_or_else(|| g.token_mint.chars().take(6).collect()),
                    image_url: g.image_url.unwrap_or_default(),
                    price_usd: g.price_usd.unwrap_or(0.0),
                    market_cap_usd: g.market_cap_usd.unwrap_or(0.0),
                    change_24h_pct: change_pct,
                    volume_24h_usd: g.volume_24h_usd.unwrap_or(0.0),
                    profit_usd: None,
                    holder_count: g.holders.unwrap_or(0),
                }
            })
            .collect();

        tokens.sort_by(|a, b| {
            let ord = match sort_by {
                "marketcap" => a.market_cap_usd.total_cmp(&b.market_cap_usd),
                "change" => a.change_24h_pct.total_cmp(&b.change_24h_pct),
                "profit" => a
                    .profit_usd
                    .unwrap_or(0.0)
                    .total_cmp(&b.profit_usd.unwrap_or(0.0)),
                _ => a.volume_24h_usd.total_cmp(&b.volume_24h_usd),
            };
            let ord = if sort_asc { ord } else { ord.reverse() };
            ord.then_with(|| a.token_mint.cmp(&b.token_mint))
        });

        if offset >= tokens.len() {
            return Ok(Json(BrowseTokensResponse {
                tokens: Vec::new(),
                next_cursor: None,
                has_more: false,
            }));
        }

        let end_index = std::cmp::min(offset + limit, tokens.len());
        let has_more = end_index < tokens.len();
        let next_cursor = if has_more {
            Some(create_trending_cursor(end_index))
        } else {
            None
        };

        return Ok(Json(BrowseTokensResponse {
            tokens: tokens[offset..end_index].to_vec(),
            next_cursor,
            has_more,
        }));
    }

    let mut prefetched_tracker_changes: HashMap<String, TrackerGainerSnapshot> = HashMap::new();
    let mut prefetched_tracker_trending: HashMap<String, TrackerGainerSnapshot> = HashMap::new();
    let (token_mints, holder_count_by_mint): (Vec<String>, HashMap<String, u64>) = if category
        == "most_held"
    {
        let clickhouse = ClickHouseClient::from_env().ok_or_else(|| {
            AppError::ServiceUnavailable("ClickHouse is not enabled for browse tokens".to_string())
        })?;

        let as_of_bucket_ts = (Utc::now().timestamp_millis() / HOUR_MS) * HOUR_MS;
        let from_bucket_ts = as_of_bucket_ts
            .saturating_sub((timeframe_hours.saturating_sub(1)).saturating_mul(HOUR_MS));

        let most_held = clickhouse
            .fetch_most_held_tokens(from_bucket_ts, as_of_bucket_ts, candidate_limit)
            .await
            .map_err(|e| {
                tracing::error!(
                    correlation_id = %correlation_id,
                    error = %e,
                    "Failed to fetch most-held token candidates"
                );
                AppError::Internal(format!("Failed to fetch most-held token candidates: {e}"))
            })?;

        let mints = most_held.iter().map(|r| r.token_mint.clone()).collect();
        let holders = most_held
            .into_iter()
            .map(|r| (r.token_mint, r.holder_count))
            .collect();
        (mints, holders)
    } else if category == "streamfun" {
        let streamfun_tokens = state
            .token_indexing_queries
            .get_streamfun_tokens(q, candidate_limit as i64)
            .await
            .map_err(|e| {
                tracing::error!(
                    correlation_id = %correlation_id,
                    error = %e,
                    "Failed to fetch streamfun token candidates"
                );
                AppError::Internal(format!("Failed to fetch streamfun token candidates: {e}"))
            })?;

        let mints = streamfun_tokens
            .into_iter()
            .map(|token| token.token_mint)
            .collect();
        (mints, HashMap::new())
    } else if category == "gainers" {
        // Gainers candidates = STM tokens (for local rolling change) + Solana Tracker
        // top performer mints (for non-STM event-based change).
        let streamfun_tokens = state
            .token_indexing_queries
            .get_streamfun_tokens(q, candidate_limit as i64)
            .await
            .map_err(|e| {
                tracing::error!(
                    correlation_id = %correlation_id,
                    error = %e,
                    "Failed to fetch gainer token candidates"
                );
                AppError::Internal(format!("Failed to fetch gainer token candidates: {e}"))
            })?;
        prefetched_tracker_changes =
            fetch_solana_tracker_positive_changes(state.cache_client.as_deref(), &timeframe_label)
                .await;
        let mut combined: Vec<String> = streamfun_tokens
            .into_iter()
            .map(|token| token.token_mint)
            .collect();
        combined.extend(prefetched_tracker_changes.keys().cloned());
        combined.sort();
        combined.dedup();
        (combined, HashMap::new())
    } else {
        // Trending candidates = STM tokens + Solana Tracker trending tokens.
        let streamfun_tokens = state
            .token_indexing_queries
            .get_streamfun_tokens(q, candidate_limit as i64)
            .await
            .map_err(|e| {
                tracing::error!(
                    correlation_id = %correlation_id,
                    error = %e,
                    "Failed to fetch trending STM token candidates"
                );
                AppError::Internal(format!(
                    "Failed to fetch trending STM token candidates: {e}"
                ))
            })?;
        prefetched_tracker_trending =
            fetch_solana_tracker_trending(state.cache_client.as_deref(), &timeframe_label).await;
        let mut combined: Vec<String> = streamfun_tokens
            .into_iter()
            .map(|token| token.token_mint)
            .collect();
        combined.extend(prefetched_tracker_trending.keys().cloned());
        combined.sort();
        combined.dedup();
        (combined, HashMap::new())
    };

    if token_mints.is_empty() {
        return Ok(Json(BrowseTokensResponse {
            tokens: Vec::new(),
            next_cursor: None,
            has_more: false,
        }));
    }

    let snapshot_context = MarketSnapshotContext::from_state(&state);
    let sol_usd_price = get_sol_price_usd(state.cache_client.as_deref(), "browse_most_held").await;

    let ohlc_interval_ms =
        if category == "gainers" && matches!(timeframe_label.as_str(), "5m" | "30m" | "1h") {
            MINUTE_MS
        } else {
            HOUR_MS
        };
    let ohlc_limit = if ohlc_interval_ms == MINUTE_MS {
        match timeframe_label.as_str() {
            "5m" => 8,
            "30m" => 40,
            "1h" => 70,
            _ => 80,
        }
    } else {
        match timeframe_label.as_str() {
            "6h" => 8,
            "12h" => 14,
            "24h" => 26,
            _ => 26,
        }
    };

    let (snapshots_result, metrics_result, metadata_result, headline_result, ohlc_result) = tokio::join!(
        load_snapshots_for_tokens(&snapshot_context, &token_mints),
        state
            .trade_indexing_queries
            .get_batch_token_metrics(&token_mints, sol_usd_price),
        state
            .token_indexing_queries
            .get_tokens_by_mints(&token_mints),
        state
            .trade_indexing_queries
            .get_token_headline_metrics(&token_mints),
        state.trade_indexing_queries.get_batch_ohlc_candles(
            &token_mints,
            ohlc_interval_ms,
            Some(ohlc_limit)
        )
    );

    let snapshots = snapshots_result.unwrap_or_default();
    let batch_metrics = metrics_result.map_err(|e| {
        tracing::error!(
            correlation_id = %correlation_id,
            error = %e,
            "Failed to fetch batch token metrics"
        );
        AppError::Internal(format!("Failed to fetch batch token metrics: {e}"))
    })?;
    let metadata = metadata_result.map_err(|e| {
        tracing::error!(
            correlation_id = %correlation_id,
            error = %e,
            "Failed to fetch token metadata for browse tokens"
        );
        AppError::Internal(format!(
            "Failed to fetch token metadata for browse tokens: {e}"
        ))
    })?;
    let headline_metrics = headline_result.map_err(|e| {
        tracing::error!(
            correlation_id = %correlation_id,
            error = %e,
            "Failed to fetch headline token metrics for browse tokens"
        );
        AppError::Internal(format!(
            "Failed to fetch headline token metrics for browse tokens: {e}"
        ))
    })?;
    let ohlc_map = ohlc_result.map_err(|e| {
        tracing::error!(
            correlation_id = %correlation_id,
            error = %e,
            "Failed to fetch OHLC candles for browse tokens"
        );
        AppError::Internal(format!(
            "Failed to fetch OHLC candles for browse tokens: {e}"
        ))
    })?;

    let tracker_positive_changes: HashMap<String, TrackerGainerSnapshot> = if category == "gainers"
    {
        prefetched_tracker_changes
    } else {
        HashMap::new()
    };
    let tracker_trending: HashMap<String, TrackerGainerSnapshot> = if category == "trending" {
        prefetched_tracker_trending
    } else {
        HashMap::new()
    };
    let tracker_trending_mints: HashSet<String> = tracker_trending.keys().cloned().collect();
    let metadata_by_mint: HashMap<String, _> = metadata
        .into_iter()
        .map(|token| (token.token_mint.clone(), token))
        .collect();
    let headline_by_mint: HashMap<String, _> = headline_metrics
        .into_iter()
        .map(|metrics| (metrics.token_mint.clone(), metrics))
        .collect();
    let token_uri_by_mint: HashMap<String, String> = metadata_by_mint
        .iter()
        .map(|(mint, token)| (mint.clone(), token.token_uri.clone()))
        .collect();
    let resolved_image_by_mint =
        resolve_token_images_with_cache(state.cache_client.as_deref(), &token_uri_by_mint).await;

    let mut tokens: Vec<BrowseTokenEntry> = token_mints
        .into_iter()
        .map(|token_mint| {
            let snapshot = snapshots.get(&token_mint);
            let metadata = metadata_by_mint.get(&token_mint);
            let headline = headline_by_mint.get(&token_mint);
            let volume_24h_usd = batch_metrics
                .get(&token_mint)
                .and_then(|m| m.volume_24h.to_f64())
                .unwrap_or(0.0);
            let price_usd = batch_metrics
                .get(&token_mint)
                .and_then(|m| m.current_price_in_usd.to_f64())
                .or_else(|| snapshot.and_then(|s| s.current_price_usd))
                .unwrap_or(0.0);
            let market_cap_usd = headline
                .and_then(|h| h.market_cap.and_then(|m| m.to_f64()))
                .map(|market_cap_sol| market_cap_sol * sol_usd_price)
                .or_else(|| snapshot.map(|s| s.market_cap_usd))
                .unwrap_or(0.0);

            // Keep 24h change semantics aligned with chart history rolling_change
            // by deriving from OHLC candles (oldest open -> latest close).
            let stm_change_pct = ohlc_map
                .get(&token_mint)
                .and_then(|candles| {
                    let chart_candles: Vec<ChartCandleV2> = candles
                        .iter()
                        .map(|c| ChartCandleV2 {
                            time: c.bucket_ts,
                            open: c.open.normalize().to_string(),
                            high: c.high.normalize().to_string(),
                            low: c.low.normalize().to_string(),
                            close: c.close.normalize().to_string(),
                            volume: c.volume.normalize().to_string(),
                        })
                        .collect();

                    compute_rolling_change_from_chart_candles(&chart_candles, "browse_tokens")
                })
                .and_then(|rolling| rolling.percent_change.parse::<f64>().ok())
                .or_else(|| snapshot.map(|s| s.price_change_pct_24h))
                .unwrap_or(0.0);
            let tracker_snapshot = if category == "gainers" {
                tracker_positive_changes.get(&token_mint)
            } else if category == "trending" {
                tracker_trending.get(&token_mint)
            } else {
                None
            };

            let change_24h_pct = if category == "gainers" {
                // STM tokens: rolling change from local OHLC. Others: Solana Tracker events.
                if token_mint.ends_with("STM") {
                    stm_change_pct
                } else {
                    tracker_snapshot
                        .and_then(|s| Some(s.change_pct))
                        .unwrap_or(0.0)
                }
            } else if category == "trending" {
                if token_mint.ends_with("STM") {
                    stm_change_pct
                } else {
                    tracker_snapshot
                        .and_then(|s| Some(s.change_pct))
                        .unwrap_or(stm_change_pct)
                }
            } else {
                stm_change_pct
            };
            let profit_usd = if change_24h_pct > 0.0 {
                Some(market_cap_usd * (change_24h_pct / 100.0))
            } else {
                Some(0.0)
            };
            let holder_count = if category == "gainers" || category == "trending" {
                if token_mint.ends_with("STM") {
                    holder_count_by_mint.get(&token_mint).copied().unwrap_or(0)
                } else {
                    tracker_snapshot.and_then(|s| s.holders).unwrap_or(0)
                }
            } else {
                holder_count_by_mint.get(&token_mint).copied().unwrap_or(0)
            };

            BrowseTokenEntry {
                token_mint: token_mint.clone(),
                name: metadata
                    .map(|m| m.token_name.clone())
                    .or_else(|| snapshot.map(|s| s.name.clone()))
                    .or_else(|| tracker_snapshot.and_then(|s| s.name.clone()))
                    .unwrap_or_else(|| token_mint.clone()),
                symbol: metadata
                    .map(|m| m.token_symbol.clone())
                    .or_else(|| snapshot.map(|s| s.symbol.clone()))
                    .or_else(|| tracker_snapshot.and_then(|s| s.symbol.clone()))
                    .unwrap_or_else(|| token_mint.chars().take(6).collect::<String>()),
                image_url: resolved_image_by_mint
                    .get(&token_mint)
                    .cloned()
                    .or_else(|| snapshot.map(|s| s.image_url.clone()))
                    .or_else(|| tracker_snapshot.and_then(|s| s.image_url.clone()))
                    .or_else(|| metadata.map(|m| m.token_uri.clone()))
                    .unwrap_or_default(),
                price_usd: if price_usd > 0.0 {
                    price_usd
                } else {
                    tracker_snapshot
                        .and_then(|s| s.price_usd)
                        .unwrap_or(price_usd)
                },
                market_cap_usd: if market_cap_usd > 0.0 {
                    market_cap_usd
                } else {
                    tracker_snapshot
                        .and_then(|s| s.market_cap_usd)
                        .unwrap_or(market_cap_usd)
                },
                change_24h_pct,
                volume_24h_usd: if volume_24h_usd > 0.0 {
                    volume_24h_usd
                } else {
                    tracker_snapshot
                        .and_then(|s| s.volume_24h_usd)
                        .unwrap_or(volume_24h_usd)
                },
                profit_usd: if category == "gainers" {
                    profit_usd
                } else {
                    None
                },
                holder_count,
            }
        })
        .collect();

    if category == "gainers" {
        tokens.retain(|token| token.change_24h_pct > 0.0);
        if let Some(search_query) = q.map(|v| v.to_ascii_lowercase()) {
            tokens.retain(|token| {
                token
                    .token_mint
                    .to_ascii_lowercase()
                    .contains(&search_query)
                    || token.name.to_ascii_lowercase().contains(&search_query)
                    || token.symbol.to_ascii_lowercase().contains(&search_query)
            });
        }
    }

    let sort_tokens = |values: &mut Vec<BrowseTokenEntry>| {
        values.sort_by(|a, b| {
            let ord = match sort_by {
                "marketcap" => a.market_cap_usd.total_cmp(&b.market_cap_usd),
                "change" => a.change_24h_pct.total_cmp(&b.change_24h_pct),
                "profit" => a
                    .profit_usd
                    .unwrap_or(0.0)
                    .total_cmp(&b.profit_usd.unwrap_or(0.0)),
                _ => a.volume_24h_usd.total_cmp(&b.volume_24h_usd),
            };
            let ord = if sort_asc { ord } else { ord.reverse() };
            ord.then_with(|| b.holder_count.cmp(&a.holder_count))
                .then_with(|| a.token_mint.cmp(&b.token_mint))
        });
    };

    if category == "trending" {
        let mut tracker_tokens = Vec::new();
        let mut stm_tokens = Vec::new();
        for token in tokens {
            if tracker_trending_mints.contains(&token.token_mint) {
                tracker_tokens.push(token);
            } else {
                stm_tokens.push(token);
            }
        }
        sort_tokens(&mut tracker_tokens);
        sort_tokens(&mut stm_tokens);

        let mut merged = Vec::with_capacity(tracker_tokens.len() + stm_tokens.len());
        let mut tracker_idx = 0usize;
        let mut stm_idx = 0usize;
        while tracker_idx < tracker_tokens.len() || stm_idx < stm_tokens.len() {
            if tracker_idx < tracker_tokens.len() {
                merged.push(tracker_tokens[tracker_idx].clone());
                tracker_idx += 1;
            }
            if stm_idx < stm_tokens.len() {
                merged.push(stm_tokens[stm_idx].clone());
                stm_idx += 1;
            }
        }
        tokens = merged;
    } else {
        sort_tokens(&mut tokens);
    }

    /*tokens.sort_by(|a, b| {
        let ord = match sort_by {
            "marketcap" => a.market_cap_usd.total_cmp(&b.market_cap_usd),
            "change" => a.change_24h_pct.total_cmp(&b.change_24h_pct),
            "profit" => a
                .profit_usd
                .unwrap_or(0.0)
                .total_cmp(&b.profit_usd.unwrap_or(0.0)),
            _ => a.volume_24h_usd.total_cmp(&b.volume_24h_usd),
        };
        let ord = if sort_asc { ord } else { ord.reverse() };
        ord.then_with(|| b.holder_count.cmp(&a.holder_count))
            .then_with(|| a.token_mint.cmp(&b.token_mint))
    });*/

    if offset >= tokens.len() {
        return Ok(Json(BrowseTokensResponse {
            tokens: Vec::new(),
            next_cursor: None,
            has_more: false,
        }));
    }

    let end_index = std::cmp::min(offset + limit, tokens.len());
    let has_more = end_index < tokens.len();
    let next_cursor = if has_more {
        Some(create_trending_cursor(end_index))
    } else {
        None
    };

    Ok(Json(BrowseTokensResponse {
        tokens: tokens[offset..end_index].to_vec(),
        next_cursor,
        has_more,
    }))
}

#[utoipa::path(
    get,
    path = "/api/v1/browse/hot-hands",
    responses(
        (status = 200, description = "Hot hands (hourly snapshot)", body = HotHandsResponse),
        (status = 503, description = "ClickHouse unavailable"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Browse"
)]
pub async fn get_hot_hands(
    State(state): State<AppState>,
    correlation_id: Option<axum::Extension<CorrelationId>>,
) -> Result<Json<HotHandsResponse>> {
    let _correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(Uuid::new_v4);

    let clickhouse = ClickHouseClient::from_env().ok_or_else(|| {
        AppError::ServiceUnavailable("ClickHouse is not enabled for hot hands".to_string())
    })?;

    let limit = std::env::var("HOT_HANDS_MAX_USERS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(20)
        .min(100);

    let rows = clickhouse
        .fetch_latest_hot_hands(limit)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to fetch hot hands: {e}")))?;

    if rows.is_empty() {
        return Ok(Json(HotHandsResponse {
            users: vec![],
            total: 0,
        }));
    }

    let user_ids: Vec<Uuid> = rows.iter().map(|r| r.user_id).collect();

    let user_profile_rows = sqlx::query(
        r#"
        SELECT
            u.id,
            u.username,
            COALESCE(up.avatar_url, '') AS avatar_url
        FROM users u
        LEFT JOIN user_profiles up ON up.user_id = u.id
        WHERE u.deleted_at IS NULL
          AND u.id = ANY($1::uuid[])
        "#,
    )
    .bind(&user_ids)
    .fetch_all(state.db_manager.read_pool())
    .await
    .map_err(|e| AppError::Internal(format!("DB error (hot hands profiles): {e}")))?;

    let mut profiles: HashMap<Uuid, (String, String)> = HashMap::new();
    for row in user_profile_rows {
        let id: Uuid = row.get("id");
        let username: String = row.get("username");
        let avatar_url: String = row.get("avatar_url");
        profiles.insert(id, (username, avatar_url));
    }

    let users: Vec<HotHandsUserEntry> = rows
        .into_iter()
        .map(|r| {
            let (username, avatar_url) = profiles
                .get(&r.user_id)
                .cloned()
                .unwrap_or_else(|| (String::new(), String::new()));
            HotHandsUserEntry {
                user_id: r.user_id.to_string(),
                username,
                avatar_url,
                unrealised_pnl: format!("{:.2}", r.unrealised_pnl_usd),
                token_mint: r.token_mint,
            }
        })
        .collect();

    let total = users.len();

    Ok(Json(HotHandsResponse { users, total }))
}

#[utoipa::path(
    get,
    path = "/api/v1/browse/recommended-creators",
    params(RecommendedCreatorsQuery),
    responses(
        (status = 200, description = "Recommended creators retrieved", body = RecommendedCreatorsResponse),
        (status = 500, description = "Internal server error")
    ),
    tag = "Browse"
)]
pub async fn get_recommended_creators(
    OptionalAuthenticatedUser(user): OptionalAuthenticatedUser,
    State(state): State<AppState>,
    Query(query): Query<RecommendedCreatorsQuery>,
    correlation_id: Option<axum::Extension<CorrelationId>>,
) -> Result<Json<RecommendedCreatorsResponse>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(uuid::Uuid::new_v4);

    // Normalize limit (default: 10, max: 100)
    let limit = query.limit.unwrap_or(10).clamp(1, 100);

    // Parse cursor
    let cursor = parse_cursor(query.cursor);

    let exclude_ids: Vec<Uuid> = if let Some(ref u) = user {
        state
            .blocked_users_queries
            .list_blocked_user_ids(u.user_id)
            .await
            .unwrap_or_default()
    } else {
        vec![]
    };

    tracing::info!(
        correlation_id = %correlation_id,
        limit = limit,
        has_cursor = cursor.is_some(),
        "Fetching recommended creators"
    );

    // Fetch creators from database
    let (creators, has_more) = state
        .browse_queries
        .get_recommended_creators(cursor, limit, &exclude_ids)
        .await
        .map_err(|e| {
            tracing::error!(
                correlation_id = %correlation_id,
                error = %e,
                "Failed to fetch recommended creators"
            );
            AppError::Internal(format!("Failed to fetch recommended creators: {e}"))
        })?;

    // Generate next cursor if there are more results
    let next_cursor = if has_more && !creators.is_empty() {
        let last = creators.last().unwrap();
        Some(create_cursor(last.total_views, last.user_id))
    } else {
        None
    };

    // Convert database creators to API response format
    let api_creators: Vec<RecommendedCreator> = creators
        .into_iter()
        .map(|c| RecommendedCreator {
            id: c.user_id.to_string(),
            username: c.username.clone(),
            name: c.name,
            image_url: c.avatar_url,
            views: c.total_views,
        })
        .collect();

    Ok(Json(RecommendedCreatorsResponse {
        creators: api_creators,
        next_cursor,
        has_more,
    }))
}

#[utoipa::path(
    get,
    path = "/api/v1/browse/trending-tokens",
    params(TrendingTokensQuery),
    responses(
        (status = 200, description = "Trending tokens for browse page", body = TrendingTokensResponse),
        (status = 500, description = "Internal server error")
    ),
    tag = "Browse"
)]
pub async fn get_trending_tokens_browse(
    State(state): State<AppState>,
    Query(query): Query<TrendingTokensQuery>,
    correlation_id: Option<axum::Extension<CorrelationId>>,
) -> Result<Json<TrendingTokensResponse>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(uuid::Uuid::new_v4);

    let limit = query.limit.unwrap_or(10).clamp(1, 50);
    let offset = parse_trending_cursor(query.cursor).unwrap_or(0);
    let fetch_limit = offset + limit + 1; // +1 to determine has_more

    // Get SOL/USD price from cache (fallback to 140)
    let sol_usd_price =
        get_sol_price_usd(state.cache_client.as_deref(), "browse_trending_tokens").await;

    tracing::info!(
        correlation_id = %correlation_id,
        limit = limit,
        offset = offset,
        "Fetching trending tokens for browse page"
    );

    // 1. Fetch trending token mints by 24h volume
    let trending = state
        .trade_indexing_queries
        .get_trending_tokens_by_volume(
            BROWSE_TRENDING_WINDOW_HOURS,
            fetch_limit as i64,
            sol_usd_price,
        )
        .await
        .map_err(|e| {
            tracing::error!(
                correlation_id = %correlation_id,
                error = %e,
                "Failed to get trending tokens by volume"
            );
            AppError::Internal(format!("Failed to get trending tokens: {e}"))
        })?;

    if trending.is_empty() || offset >= trending.len() {
        return Ok(Json(TrendingTokensResponse {
            tokens: Vec::new(),
            next_cursor: None,
            has_more: false,
        }));
    }

    let end_index = std::cmp::min(offset + limit, trending.len());
    let page_slice = &trending[offset..end_index];
    let has_more = trending.len() > end_index;
    let next_cursor = if has_more {
        Some(create_trending_cursor(end_index))
    } else {
        None
    };

    let token_mints: Vec<String> = page_slice.iter().map(|(mint, _)| mint.clone()).collect();
    let snapshot_context = MarketSnapshotContext::from_state(&state);
    let snapshots = load_snapshots_for_tokens(&snapshot_context, &token_mints)
        .await
        .unwrap_or_default();
    let tokens: Vec<TrendingToken> = page_slice
        .iter()
        .filter_map(|(mint, _)| snapshots.get(mint))
        .map(trending_token_from_snapshot)
        .collect();

    Ok(Json(TrendingTokensResponse {
        tokens,
        next_cursor,
        has_more,
    }))
}

/// Maximum allowed length for search queries to prevent abuse
const MAX_SEARCH_QUERY_LENGTH: usize = 200;

#[utoipa::path(
    get,
    path = "/api/v1/browse/search",
    params(BrowseSearchQuery),
    responses(
        (status = 200, description = "Browse search results. Token search matches STM and Jupiter-backed external tokens by name, symbol, or mint. If an exact valid mint misses locally, the API may probe Jupiter and return a provisional token result.", body = BrowseSearchResponse),
        (status = 400, description = "Invalid query parameters"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Browse"
)]
pub async fn browse_search(
    OptionalAuthenticatedUser(user): OptionalAuthenticatedUser,
    State(state): State<AppState>,
    Query(query): Query<BrowseSearchQuery>,
    correlation_id: Option<axum::Extension<CorrelationId>>,
) -> Result<Json<BrowseSearchResponse>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(uuid::Uuid::new_v4);

    let q = query.q.trim();
    if q.is_empty() {
        return Err(AppError::BadRequest(
            "Search query cannot be empty".to_string(),
        ));
    }

    if q.len() > MAX_SEARCH_QUERY_LENGTH {
        return Err(AppError::BadRequest(format!(
            "Search query exceeds maximum length of {MAX_SEARCH_QUERY_LENGTH} characters",
        )));
    }

    let limit = query.limit.unwrap_or(20).clamp(1, 50);
    let offset = parse_trending_cursor(query.cursor).unwrap_or(0);

    let search_type = query.search_type.as_deref().unwrap_or("all").to_lowercase();

    let include_tokens = search_type == "all" || search_type == "tokens";
    let include_creators = search_type == "all" || search_type == "creators";

    let exclude_ids: Vec<Uuid> = if let Some(ref u) = user {
        state
            .blocked_users_queries
            .list_blocked_user_ids(u.user_id)
            .await
            .unwrap_or_default()
    } else {
        vec![]
    };

    tracing::info!(
        correlation_id = %correlation_id,
        q = %q,
        search_type = %search_type,
        limit = limit,
        offset = offset,
        "Executing browse search"
    );

    let trade_v2_queries = TradeV2Queries::new(state.db_manager.read_pool().clone());
    let token_candidate_limit = offset + limit + TOKEN_SEARCH_BUFFER;

    let (creators_result_raw, tokens_result_raw) = tokio::join!(
        async {
            if include_creators {
                state
                    .browse_queries
                    .search_creators_by_username(q, limit, offset, &exclude_ids)
                    .await
                    .map(Some)
            } else {
                Ok(None)
            }
        },
        async {
            if include_tokens {
                let (stream_native, external) = tokio::join!(
                    state
                        .browse_queries
                        .search_stream_native_tokens(q, token_candidate_limit),
                    trade_v2_queries.search_active_external_tokens(q, token_candidate_limit)
                );

                let stream_native = stream_native?;
                let external = external.map_err(anyhow::Error::from)?;

                Ok::<_, anyhow::Error>(Some((stream_native, external)))
            } else {
                Ok(None)
            }
        }
    );

    // Process creators result
    let creators_result = match creators_result_raw {
        Ok(Some((creators_raw, has_more))) => {
            let creators: Vec<RecommendedCreator> = creators_raw
                .into_iter()
                .map(|c| RecommendedCreator {
                    id: c.user_id.to_string(),
                    username: c.username,
                    name: c.name,
                    image_url: c.avatar_url,
                    views: c.total_views,
                })
                .collect();
            Some((creators, has_more))
        }
        Ok(None) => None,
        Err(e) => {
            tracing::error!(
                correlation_id = %correlation_id,
                error = %e,
                "Failed to search creators"
            );
            return Err(AppError::Internal(format!(
                "Failed to search creators: {e}"
            )));
        }
    };

    // Process tokens result with batch enrichment to avoid N+1 queries
    let tokens_result = match tokens_result_raw {
        Ok(Some((stream_native_rows, external_rows))) => {
            let mut candidates_by_mint: HashMap<String, TokenSearchCandidate> = HashMap::new();
            let normalized_query = normalize_search_value(q);

            for row in stream_native_rows {
                merge_token_search_candidate(
                    &mut candidates_by_mint,
                    stream_native_candidate_from_row(row),
                );
            }
            for row in external_rows {
                merge_token_search_candidate(
                    &mut candidates_by_mint,
                    external_candidate_from_row(row),
                );
            }

            let local_candidate_count = candidates_by_mint.len();
            let tracker_response =
                if should_fetch_tracker_search(local_candidate_count, token_candidate_limit) {
                    fetch_tracker_search_candidates(
                        state.cache_client.as_deref(),
                        q,
                        token_candidate_limit,
                    )
                    .await
                } else {
                    TrackerTokenSearchResponse::default()
                };

            for candidate in tracker_response.candidates {
                merge_token_search_candidate(&mut candidates_by_mint, candidate);
            }

            let mut candidates: Vec<TokenSearchCandidate> =
                candidates_by_mint.into_values().collect();
            sort_token_search_candidates(&mut candidates, &normalized_query);

            let has_more_tokens = candidates.len() > offset + limit || tracker_response.has_more;
            let page_candidates: Vec<TokenSearchCandidate> =
                candidates.into_iter().skip(offset).take(limit).collect();

            if !page_candidates.is_empty() {
                let token_mints: Vec<String> = page_candidates
                    .iter()
                    .map(|candidate| candidate.token_mint.clone())
                    .collect();
                let snapshot_context = MarketSnapshotContext::from_state(&state);
                let snapshots = load_snapshots_for_tokens(&snapshot_context, &token_mints)
                    .await
                    .unwrap_or_default();
                let tokens: Vec<TrendingToken> = page_candidates
                    .iter()
                    .map(|candidate| {
                        build_search_result_token(candidate, snapshots.get(&candidate.token_mint))
                    })
                    .collect();

                Some((tokens, has_more_tokens))
            } else if offset == 0 {
                let exact_mint = parse_exact_token_search_mint(q);
                let fallback_candidate = if let Some(ref token_mint) = exact_mint {
                    discover_external_token_candidate_from_exact_mint(
                        &state,
                        token_mint,
                        correlation_id,
                    )
                    .await
                } else {
                    None
                };

                match fallback_candidate {
                    Some(candidate) => Some((
                        vec![trending_token_from_search_candidate(&candidate)],
                        false,
                    )),
                    None => Some((Vec::new(), false)),
                }
            } else {
                Some((Vec::new(), false))
            }
        }
        Ok(None) => None,
        Err(e) => {
            tracing::error!(
                correlation_id = %correlation_id,
                error = %e,
                "Failed to search tokens"
            );
            return Err(AppError::Internal(format!("Failed to search tokens: {e}")));
        }
    };

    // Calculate has_more_any from results
    let has_more_any = creators_result.as_ref().map(|(_, h)| *h).unwrap_or(false)
        || tokens_result.as_ref().map(|(_, h)| *h).unwrap_or(false);

    let next_cursor = if has_more_any {
        Some(create_trending_cursor(offset + limit))
    } else {
        None
    };

    Ok(Json(BrowseSearchResponse {
        tokens: tokens_result.map(|(t, _)| t),
        creators: creators_result.map(|(c, _)| c),
        next_cursor,
        has_more: has_more_any,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn candidate(
        mint: &str,
        name: &str,
        symbol: &str,
        updated_at: DateTime<Utc>,
        source: TokenSearchSource,
    ) -> TokenSearchCandidate {
        TokenSearchCandidate {
            token_mint: mint.to_string(),
            name: Some(name.to_string()),
            symbol: Some(symbol.to_string()),
            image_url: None,
            decimals: Some(6),
            price_usd: None,
            change_24h_pct: None,
            market_cap_usd: None,
            volume_24h_usd: None,
            updated_at,
            source,
        }
    }

    #[test]
    fn cursor_roundtrip_works_for_recommended_creators() {
        let views = 1234_i64;
        let user_id = Uuid::new_v4();

        let cursor = create_cursor(views, user_id);
        let parsed = parse_cursor(Some(cursor)).expect("cursor should parse");

        assert_eq!(parsed.0, views);
        assert_eq!(parsed.1, user_id);

        // Invalid cursor returns None
        assert!(parse_cursor(Some("not-base64".to_string())).is_none());
    }

    #[test]
    fn trending_cursor_roundtrip_and_invalid_cases() {
        let offset = 42_usize;
        let cursor = create_trending_cursor(offset);
        let parsed = parse_trending_cursor(Some(cursor)).expect("trending cursor should parse");
        assert_eq!(parsed, offset);

        // Non-numeric JSON should return None
        let bad = base64::engine::general_purpose::STANDARD
            .encode(serde_json::to_vec(&serde_json::json!({"x": 1})).unwrap());
        assert!(parse_trending_cursor(Some(bad)).is_none());
    }

    #[test]
    fn format_market_cap_formats_small_thousands_and_millions() {
        assert_eq!(format_market_cap(500.0), "$500");
        assert_eq!(format_market_cap(1_000.0), "$1k");
        assert_eq!(format_market_cap(1_500.0), "$1.5k");
        assert_eq!(format_market_cap(1_000_000.0), "$1m");
        assert_eq!(format_market_cap(1_250_000.0), "$1.3m");
    }

    #[test]
    fn format_price_change_includes_sign_and_flag() {
        let (s_pos, positive) = format_price_change(12.34);
        assert_eq!(s_pos, "+12.3%");
        assert!(positive);

        let (s_neg, positive_neg) = format_price_change(-5.67);
        assert_eq!(s_neg, "-5.7%");
        assert!(!positive_neg);

        let (s_zero, positive_zero) = format_price_change(0.0);
        assert_eq!(s_zero, "0.0%");
        assert!(positive_zero);
    }

    #[test]
    fn token_search_rank_prioritizes_exact_and_prefix_matches() {
        let now = Utc::now();
        let exact_mint = candidate(
            "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN",
            "Jupiter",
            "JUP",
            now,
            TokenSearchSource::ExternalJupiter,
        );
        let exact_symbol = candidate(
            "mint-2",
            "Jupiter",
            "JUP",
            now,
            TokenSearchSource::ExternalJupiter,
        );
        let prefix_name = candidate(
            "mint-3",
            "Jupiter Token",
            "JUPX",
            now,
            TokenSearchSource::ExternalJupiter,
        );
        let substring = candidate(
            "mint-4",
            "Super Jupiter Token",
            "SPJ",
            now,
            TokenSearchSource::ExternalJupiter,
        );

        assert_eq!(
            token_search_match_rank("jupyiwryjfskupiha7hker8vutaefosybkedznsdvcn", &exact_mint),
            0
        );
        assert_eq!(token_search_match_rank("jup", &exact_symbol), 1);
        assert_eq!(token_search_match_rank("jup", &prefix_name), 2);
        assert_eq!(token_search_match_rank("jup", &substring), 3);
    }

    #[test]
    fn merge_token_search_candidate_prefers_stream_native_and_fills_missing_fields() {
        let mut candidates = HashMap::new();
        merge_token_search_candidate(
            &mut candidates,
            TokenSearchCandidate {
                token_mint: "mint-1".to_string(),
                name: Some("Jupiter".to_string()),
                symbol: Some("JUP".to_string()),
                image_url: None,
                decimals: Some(6),
                price_usd: None,
                change_24h_pct: None,
                market_cap_usd: None,
                volume_24h_usd: None,
                updated_at: Utc::now(),
                source: TokenSearchSource::ExternalJupiter,
            },
        );
        merge_token_search_candidate(
            &mut candidates,
            TokenSearchCandidate {
                token_mint: "mint-1".to_string(),
                name: Some("Jupiter".to_string()),
                symbol: Some("JUP".to_string()),
                image_url: Some("https://image".to_string()),
                decimals: None,
                price_usd: None,
                change_24h_pct: None,
                market_cap_usd: None,
                volume_24h_usd: None,
                updated_at: Utc::now(),
                source: TokenSearchSource::StreamNative,
            },
        );

        let merged = candidates.get("mint-1").expect("candidate should exist");
        assert_eq!(merged.image_url.as_deref(), Some("https://image"));
        assert_eq!(merged.decimals, Some(6));
        assert_eq!(merged.source, TokenSearchSource::StreamNative);
    }

    #[test]
    fn fallback_trending_token_uses_candidate_metadata() {
        let token = trending_token_from_search_candidate(&TokenSearchCandidate {
            token_mint: "mint-1".to_string(),
            name: Some("Jupiter".to_string()),
            symbol: Some("JUP".to_string()),
            image_url: Some("https://image".to_string()),
            decimals: Some(6),
            price_usd: None,
            change_24h_pct: None,
            market_cap_usd: None,
            volume_24h_usd: None,
            updated_at: Utc::now(),
            source: TokenSearchSource::ExternalJupiter,
        });

        assert_eq!(token.name, "Jupiter");
        assert_eq!(token.symbol, "JUP");
        assert_eq!(token.image_url, "https://image");
        assert_eq!(token.price_usd, None);
        assert_eq!(token.change_24h_pct, None);
        assert_eq!(token.decimals, 6);
        assert!(token.chart_data.is_empty());
    }

    #[test]
    fn tracker_search_runs_only_when_local_results_are_thin() {
        assert!(should_fetch_tracker_search(1, 5));
        assert!(!should_fetch_tracker_search(5, 5));
        assert!(!should_fetch_tracker_search(6, 5));
    }

    #[test]
    fn merge_token_search_candidate_prefers_local_static_data_and_keeps_tracker_numeric_data() {
        let now = Utc::now();
        let mut candidates = HashMap::new();

        merge_token_search_candidate(
            &mut candidates,
            TokenSearchCandidate {
                token_mint: "mint-1".to_string(),
                name: Some("Tracker Jupiter".to_string()),
                symbol: Some("TJUP".to_string()),
                image_url: Some("https://tracker-image".to_string()),
                decimals: Some(6),
                price_usd: Some(1.23),
                change_24h_pct: Some(12.5),
                market_cap_usd: Some(10_000.0),
                volume_24h_usd: Some(20_000.0),
                updated_at: now,
                source: TokenSearchSource::ExternalTracker,
            },
        );
        merge_token_search_candidate(
            &mut candidates,
            TokenSearchCandidate {
                token_mint: "mint-1".to_string(),
                name: Some("Local Jupiter".to_string()),
                symbol: Some("JUP".to_string()),
                image_url: Some("https://local-image".to_string()),
                decimals: Some(6),
                price_usd: None,
                change_24h_pct: None,
                market_cap_usd: None,
                volume_24h_usd: None,
                updated_at: now,
                source: TokenSearchSource::ExternalJupiter,
            },
        );

        let merged = candidates.get("mint-1").expect("candidate should exist");
        assert_eq!(merged.name.as_deref(), Some("Local Jupiter"));
        assert_eq!(merged.symbol.as_deref(), Some("JUP"));
        assert_eq!(merged.image_url.as_deref(), Some("https://local-image"));
        assert_eq!(merged.price_usd, Some(1.23));
        assert_eq!(merged.change_24h_pct, Some(12.5));
        assert_eq!(merged.market_cap_usd, Some(10_000.0));
        assert_eq!(merged.volume_24h_usd, Some(20_000.0));
        assert_eq!(merged.source, TokenSearchSource::ExternalJupiter);
    }

    #[test]
    fn build_search_result_token_prefers_snapshot_numeric_data_over_tracker() {
        let candidate = TokenSearchCandidate {
            token_mint: "mint-1".to_string(),
            name: Some("Tracker Jupiter".to_string()),
            symbol: Some("JUP".to_string()),
            image_url: Some("https://tracker-image".to_string()),
            decimals: Some(6),
            price_usd: Some(1.23),
            change_24h_pct: Some(12.5),
            market_cap_usd: Some(10_000.0),
            volume_24h_usd: Some(20_000.0),
            updated_at: Utc::now(),
            source: TokenSearchSource::ExternalTracker,
        };
        let snapshot = MarketSnapshot {
            token_mint: "mint-1".to_string(),
            name: "Snapshot Jupiter".to_string(),
            symbol: "JUP".to_string(),
            image_url: "https://snapshot-image".to_string(),
            market_cap_usd: 55_000.0,
            price_change_pct_24h: -4.5,
            is_positive: false,
            decimals: 9,
            chart_data: vec![],
            current_price_sol: Some(0.1),
            current_price_usd: Some(2.34),
            total_holders: 42,
            source: "test".to_string(),
            updated_at_ms: 1,
            freshness_ms: 0,
            stale: false,
        };

        let token = build_search_result_token(&candidate, Some(&snapshot));
        assert_eq!(token.name, "Snapshot Jupiter");
        assert_eq!(token.image_url, "https://snapshot-image");
        assert_eq!(token.price_usd, Some(2.34));
        assert_eq!(token.change_24h_pct, Some(-4.5));
        assert_eq!(token.price_change, "-4.5%");
        assert!(!token.is_positive);
    }

    #[test]
    fn ranking_prefers_exact_match_over_high_volume_tracker_result() {
        let now = Utc::now();
        let mut candidates = vec![
            TokenSearchCandidate {
                token_mint: "mint-high-volume".to_string(),
                name: Some("Super Jupiter Token".to_string()),
                symbol: Some("SPJ".to_string()),
                image_url: Some("https://image".to_string()),
                decimals: Some(6),
                price_usd: Some(1.0),
                change_24h_pct: Some(1.0),
                market_cap_usd: Some(50_000.0),
                volume_24h_usd: Some(1_000_000.0),
                updated_at: now,
                source: TokenSearchSource::ExternalTracker,
            },
            TokenSearchCandidate {
                token_mint: "mint-exact".to_string(),
                name: Some("Jupiter".to_string()),
                symbol: Some("JUP".to_string()),
                image_url: None,
                decimals: Some(6),
                price_usd: None,
                change_24h_pct: None,
                market_cap_usd: None,
                volume_24h_usd: None,
                updated_at: now,
                source: TokenSearchSource::ExternalJupiter,
            },
        ];

        sort_token_search_candidates(&mut candidates, "jup");

        assert_eq!(candidates[0].token_mint, "mint-exact");
    }

    #[test]
    fn fallback_trending_token_includes_tracker_price_and_change() {
        let token = trending_token_from_search_candidate(&TokenSearchCandidate {
            token_mint: "mint-1".to_string(),
            name: Some("Jupiter".to_string()),
            symbol: Some("JUP".to_string()),
            image_url: Some("https://image".to_string()),
            decimals: Some(6),
            price_usd: Some(1.25),
            change_24h_pct: Some(12.34),
            market_cap_usd: Some(125_000.0),
            volume_24h_usd: Some(200_000.0),
            updated_at: Utc::now(),
            source: TokenSearchSource::ExternalTracker,
        });

        assert_eq!(token.price_usd, Some(1.25));
        assert_eq!(token.change_24h_pct, Some(12.34));
        assert_eq!(token.price_change, "+12.3%");
        assert!(token.is_positive);
    }

    #[test]
    fn tracker_search_response_mapping_parses_market_fields() {
        let payload = serde_json::json!({
            "status": "success",
            "data": [{
                "mint": "mint-1",
                "name": "Jupiter",
                "symbol": "JUP",
                "image": "https://image",
                "decimals": 6,
                "priceUsd": 1.23,
                "marketCapUsd": 12000.0,
                "volume_24h": 34000.0,
                "events": {
                    "24h": {
                        "priceChangePercentage": 8.9
                    }
                },
                "lastUpdated": 1_700_000_000_000i64
            }],
            "hasMore": true
        });

        let response = parse_tracker_token_search_response(payload);
        let candidate = response
            .candidates
            .first()
            .expect("candidate should be parsed");

        assert!(response.has_more);
        assert_eq!(candidate.token_mint, "mint-1");
        assert_eq!(candidate.name.as_deref(), Some("Jupiter"));
        assert_eq!(candidate.symbol.as_deref(), Some("JUP"));
        assert_eq!(candidate.image_url.as_deref(), Some("https://image"));
        assert_eq!(candidate.price_usd, Some(1.23));
        assert_eq!(candidate.change_24h_pct, Some(8.9));
        assert_eq!(candidate.market_cap_usd, Some(12_000.0));
        assert_eq!(candidate.volume_24h_usd, Some(34_000.0));
        assert_eq!(candidate.source, TokenSearchSource::ExternalTracker);
    }

    #[test]
    fn tracker_search_response_mapping_handles_missing_optional_fields() {
        let payload = serde_json::json!({
            "status": "success",
            "data": [{
                "mint": "mint-1",
                "name": "Jupiter",
                "symbol": "JUP"
            }]
        });

        let response = parse_tracker_token_search_response(payload);
        let candidate = response
            .candidates
            .first()
            .expect("candidate should be parsed");

        assert_eq!(candidate.image_url, None);
        assert_eq!(candidate.price_usd, None);
        assert_eq!(candidate.change_24h_pct, None);
        assert_eq!(candidate.market_cap_usd, None);
        assert_eq!(candidate.volume_24h_usd, None);
    }

    #[test]
    fn parse_exact_token_search_mint_accepts_valid_pubkey_only() {
        assert_eq!(
            parse_exact_token_search_mint("JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN").as_deref(),
            Some("JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN")
        );
        assert!(parse_exact_token_search_mint("jup").is_none());
        assert!(parse_exact_token_search_mint("invalid-not-base58!!!").is_none());
    }

    #[test]
    fn build_search_discovery_policy_params_marks_jupiter_search_source() {
        let mint = "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN";
        let allowlist = HashSet::new();

        let params = build_search_discovery_policy_params(mint, &allowlist, None);

        assert_eq!(params.mint, mint);
        assert_eq!(params.source, "search_discovery");
        assert_eq!(params.market_mode, "external_spl");
        assert_eq!(params.execution_provider, "jupiter");
        assert_eq!(params.primary_pair_id.as_deref(), Some(mint));
        assert_eq!(
            params
                .provider_flags
                .get("jupiter")
                .and_then(Value::as_bool),
            Some(true)
        );
        assert_eq!(
            params
                .provider_flags
                .get("pump_stm")
                .and_then(Value::as_bool),
            Some(false)
        );
    }
}
