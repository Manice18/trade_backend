//! Unified WebSocket handler for /ws/v1 and /ws/trader/v1 endpoints
//!
//! Provides a single WebSocket connection for multiple data subscriptions:
//! - ohlc:{token}:{interval_ms} - OHLC candle updates
//! - trades:{token} - Trade feed
//! - notifications - User notifications
//! - notifications - User notifications (requires auth)
//!
//! Follows industry patterns (Binance, Coinbase) for multi-channel subscriptions.

use axum::extract::ws::Message;
use axum::{
    extract::{ws::WebSocketUpgrade, Query, State},
    http::HeaderMap,
    response::Response,
};
use cache::modules::ohlc_cache::CachedOhlcCandle;
use cache::modules::trade_feed_cache::CachedTrade;
use cache::TradingCache;
use db::{TradeV2Queries, VirtualPoolQueries};
use futures::{SinkExt, StreamExt};
use reqwest::Client;
use serde::Deserialize;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, Mutex, Notify, Semaphore};
use uuid::Uuid;

use crate::chart_metrics::ChartMetrics;
use crate::handlers::chart_v2::{
    build_chart_history_payload, build_chart_history_request_from_parts,
};
use crate::handlers::token::build_token_channel_snapshot_from_db;
use crate::handlers::trading_v2_canonical::{
    ws_trade_quote, ws_trade_status, ws_trade_swap, TradeQuoteRequestV2, TradeQuoteResponseV2,
    TradeSwapRequestV2,
};
use crate::handlers::wallet_access::preferred_balance_wallet_address;
use crate::handlers::ws_auth;
use crate::metrics::{graph_realtime_metrics, trading_lifecycle_metrics, user_balance_ws_metrics};
use crate::middleware::rate_limiting::{RateLimitIdentifier, RateLimitResult};
use crate::middleware::{AuthenticatedUser, TradingUser};
use crate::runtime_config::runtime_config;
use crate::services::chart_v2::{
    compute_rolling_change_from_ohlc_candles, interval_label_from_ms, ChartHistoryRequestV2,
    ChartHistoryResultV2, ChartRouter, ROLLING_CHANGE_BASIS_SUBSCRIPTION_WINDOW,
};
use crate::services::clickhouse::ClickHouseClient;
use crate::services::external_market_feed::{external_live_mode, ExternalLiveMode};
#[cfg(test)]
use crate::services::optimistic_trade_overlay::normalize_ohlc_snapshot_candles;
use crate::services::optimistic_trade_overlay::unified_trade_from_cached;
use crate::services::private_optimistic_graph::{
    list_private_overlays, ohlc_event_from_overlay, trade_event_from_overlay,
};
use crate::services::token_market::{
    build_market_profile, majors_allowlist_from_env, owned_read_majors_allowlist_from_env,
    TokenMarketProfile,
};
use crate::services::trade_lifecycle;
use crate::services::trading_hot_path::{
    DelegatedTradingSession, PrepareTradeCommitRequest, PrepareTradeUpdateRequest,
    TradingHotPathService, TradingSessionCreateRequest, TradingSessionRefreshRequest,
};
use crate::services::user_balance_snapshot::{
    get_cached_or_build_user_balance_snapshot, to_ws_user_balance_data, UserBalanceResponse,
};
use crate::services::user_balance_ws::{
    build_invalidate_message, user_balance_pubsub_channel, UserBalanceWsSource,
};
use crate::services::user_transactions_cache::user_transactions_pubsub_channel;
use crate::services::wallet_portfolio_chart::{
    build_wallet_portfolio_chart_data, fetch_wallet_portfolio_snapshot_data,
};
use crate::state::AppState;
use crate::websocket::distributed::DistributedWebSocketEvent;
use cache::modules::token_details_cache::CachedTokenDetails;
use shared::config::trading_optimistic_overlay_enabled;
use shared::types::{
    ChartHistoryCandleV2, OhlcCandleData, OptimisticOverlayEventData, OptimisticOverlayEventKind,
    TokenDetailsData, TradePreparedResponseData, TradeQuoteResponseData, TradeSessionResponseData,
    TradeStatusResponseData, TradeSubmittedResponseData, UnifiedClientMessage,
    UnifiedServerMessage, UnifiedTradeData, WebSocketMessage,
};
use shared::{AppError, CorrelationId};

/// WebSocket configuration constants
const WS_PING_INTERVAL_SECS: u64 = 30;
const WS_PONG_TIMEOUT_SECS: u64 = 90;
const WS_MAX_SUBSCRIPTIONS: usize = 50;
const WS_MAX_MESSAGES_PER_SECOND: u32 = 10;
const WS_OUTBOUND_BUFFER: usize = 512;
const WS_EVENT_BUFFER: usize = 128;
const WS_DIRECT_MESSAGE_BUFFER: usize = 64;
const OHLC_SNAPSHOT_LIMIT: usize = 100;
const EXTERNAL_REST_POLL_INTERVAL_SECS: u64 = 5;
const WS_MAX_CONCURRENT_TRADE_COMMANDS: usize = 8;
const DEFAULT_WS_CHART_COMMAND_TIMEOUT_MS: u64 = 6_000;
const DEFAULT_WS_TRADE_PREPARE_TIMEOUT_MS: u64 = 9_000;
const DEFAULT_WS_TRADE_SESSION_TIMEOUT_MS: u64 = 3_000;
const EXTERNAL_FEED_LEASE_TTL_SECS: u64 = 15;
const EXTERNAL_FEED_LEASE_REFRESH_SECS: u64 = 5;
const EXTERNAL_FEED_KIND_TX: &str = "tx";
const EXTERNAL_FEED_KIND_PRIMARY: &str = "primary";

/// Query parameters for unified WebSocket connection
#[derive(Debug, Deserialize)]
pub struct UnifiedWebSocketQuery {
    /// Optional JWT token for authentication (can also be sent via auth message)
    #[serde(default)]
    pub token: Option<String>,
}

/// Connection state for a unified WebSocket client
struct ConnectionState {
    /// Authenticated user ID (set after auth)
    user_id: Option<Uuid>,
    /// Cached trading user to avoid repeated DB lookups on trade commands
    trading_user: Option<TradingUser>,
    /// Active channel subscriptions
    subscriptions: HashSet<String>,
    /// Last client activity timestamp
    last_activity: Instant,
    /// Message count for rate limiting (resets each second)
    message_count: u32,
    /// Last rate limit reset time
    rate_limit_reset: Instant,
}

impl ConnectionState {
    fn new() -> Self {
        Self {
            user_id: None,
            trading_user: None,
            subscriptions: HashSet::new(),
            last_activity: Instant::now(),
            message_count: 0,
            rate_limit_reset: Instant::now(),
        }
    }

    fn check_rate_limit(&mut self) -> bool {
        let now = Instant::now();
        if now.duration_since(self.rate_limit_reset) >= Duration::from_secs(1) {
            self.message_count = 0;
            self.rate_limit_reset = now;
        }

        self.message_count = self.message_count.saturating_add(1);
        self.message_count <= WS_MAX_MESSAGES_PER_SECOND
    }

    fn record_activity(&mut self) {
        self.last_activity = Instant::now();
    }

    fn is_timed_out(&self, timeout: Duration) -> bool {
        self.last_activity.elapsed() > timeout
    }
}

#[derive(Clone, Default)]
struct SlowConsumerSignal {
    triggered: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl SlowConsumerSignal {
    fn trigger(&self) {
        if !self.triggered.swap(true, Ordering::Relaxed) {
            self.notify.notify_waiters();
        }
    }

    fn is_triggered(&self) -> bool {
        self.triggered.load(Ordering::Relaxed)
    }
}

#[derive(Clone)]
struct BoundedQueue<T> {
    sender: mpsc::Sender<T>,
    slow_consumer: SlowConsumerSignal,
}

impl<T> BoundedQueue<T> {
    fn new(sender: mpsc::Sender<T>, slow_consumer: SlowConsumerSignal) -> Self {
        Self {
            sender,
            slow_consumer,
        }
    }

    fn send(&self, value: T) -> Result<(), ()> {
        match self.sender.try_send(value) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(()),
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.slow_consumer.trigger();
                Err(())
            }
        }
    }
}

/// Channel type parsed from channel name
#[derive(Debug, Clone)]
enum ChannelType {
    Ohlc {
        token: String,
        interval_ms: i64,
    },
    Trades {
        token: String,
    },
    Token {
        token: String,
    },
    SolUsdPrice,
    Notifications,
    /// User balance channel (user:{user_id}:balance)
    UserBalance {
        user_id: Uuid,
    },
    /// User transactions channel (user:{user_id}:transactions)
    UserTransactions {
        user_id: Uuid,
    },
    /// Wallet portfolio totals (wallet.portfolio:{user_id})
    WalletPortfolio {
        user_id: Uuid,
    },
    /// Wallet portfolio OHLC windows (wallet.ohlc:{user_id}:{window})
    WalletOhlc {
        user_id: Uuid,
        window: String,
    },
    UserOptimisticTrades {
        user_id: Uuid,
        token: String,
    },
    UserOptimisticOhlc {
        user_id: Uuid,
        token: String,
        interval_ms: i64,
    },
}

impl ChannelType {
    fn parse(channel: &str) -> Option<Self> {
        let parts: Vec<&str> = channel.split(':').collect();

        if channel == "sol.usd.price" {
            return Some(ChannelType::SolUsdPrice);
        }

        match parts.as_slice() {
            ["ohlc", token, interval] => {
                let interval_ms = interval.parse().ok()?;
                Some(ChannelType::Ohlc {
                    token: token.to_string(),
                    interval_ms,
                })
            }
            ["trades", token] => Some(ChannelType::Trades {
                token: token.to_string(),
            }),
            ["token", token] => Some(ChannelType::Token {
                token: token.to_string(),
            }),
            ["notifications"] => Some(ChannelType::Notifications),
            ["user", user_id, "balance"] => {
                let user_id = Uuid::parse_str(user_id).ok()?;
                Some(ChannelType::UserBalance { user_id })
            }
            ["user", user_id, "transactions"] => {
                let user_id = Uuid::parse_str(user_id).ok()?;
                Some(ChannelType::UserTransactions { user_id })
            }
            ["wallet.portfolio", user_id] => {
                let user_id = Uuid::parse_str(user_id).ok()?;
                Some(ChannelType::WalletPortfolio { user_id })
            }
            ["wallet.ohlc", user_id, window_raw] => {
                let user_id = Uuid::parse_str(user_id).ok()?;
                let window = match *window_raw {
                    "24h" | "24H" => "24h".to_string(),
                    "1w" | "1W" => "1W".to_string(),
                    "1m" | "1M" => "1M".to_string(),
                    "6m" | "6M" => "6M".to_string(),
                    "all" | "ALL" => "ALL".to_string(),
                    _ => return None,
                };
                Some(ChannelType::WalletOhlc { user_id, window })
            }
            ["user", user_id, "optimistic_trades", token] => {
                let user_id = Uuid::parse_str(user_id).ok()?;
                Some(ChannelType::UserOptimisticTrades {
                    user_id,
                    token: token.to_string(),
                })
            }
            ["user", user_id, "optimistic_ohlc", token, interval] => {
                let user_id = Uuid::parse_str(user_id).ok()?;
                let interval_ms = interval.parse().ok()?;
                Some(ChannelType::UserOptimisticOhlc {
                    user_id,
                    token: token.to_string(),
                    interval_ms,
                })
            }
            _ => None,
        }
    }

    fn requires_auth(&self) -> bool {
        matches!(
            self,
            ChannelType::Notifications
                | ChannelType::UserBalance { .. }
                | ChannelType::UserTransactions { .. }
                | ChannelType::WalletPortfolio { .. }
                | ChannelType::WalletOhlc { .. }
                | ChannelType::UserOptimisticTrades { .. }
                | ChannelType::UserOptimisticOhlc { .. }
        )
    }

    /// Returns the user_id that must match authenticated user for user-scoped channels
    fn required_user_id(&self) -> Option<Uuid> {
        match self {
            ChannelType::UserBalance { user_id } => Some(*user_id),
            ChannelType::UserTransactions { user_id } => Some(*user_id),
            ChannelType::WalletPortfolio { user_id } => Some(*user_id),
            ChannelType::WalletOhlc { user_id, .. } => Some(*user_id),
            ChannelType::UserOptimisticTrades { user_id, .. } => Some(*user_id),
            ChannelType::UserOptimisticOhlc { user_id, .. } => Some(*user_id),
            _ => None,
        }
    }
}

fn validate_channel_subscription_access(
    state: &ConnectionState,
    channel_type: &ChannelType,
    channel: &str,
) -> anyhow::Result<()> {
    if channel_type.requires_auth() && state.user_id.is_none() {
        return Err(anyhow::anyhow!(
            "Authentication required for channel: {channel}"
        ));
    }

    if let Some(required_user_id) = channel_type.required_user_id() {
        match state.user_id {
            Some(auth_user_id) if auth_user_id == required_user_id => {}
            _ => {
                return Err(anyhow::anyhow!(
                    "Cannot subscribe to another user's channel: {channel}"
                ));
            }
        }
    }

    Ok(())
}

fn build_user_balance_snapshot_message(
    channel: String,
    snapshot: &UserBalanceResponse,
) -> UnifiedServerMessage {
    UnifiedServerMessage::UserBalanceSnapshot {
        channel,
        data: to_ws_user_balance_data(snapshot),
    }
}

fn build_user_balance_refresh_message(
    channel: String,
    snapshot: &UserBalanceResponse,
    id: Option<i64>,
) -> UnifiedServerMessage {
    UnifiedServerMessage::BalanceRefresh {
        channel,
        data: to_ws_user_balance_data(snapshot),
        id,
    }
}

fn require_authenticated_ws_user_id(user_id: Option<Uuid>) -> Result<Uuid, AppError> {
    user_id.ok_or_else(|| AppError::Unauthorized("Authentication required".into()))
}

async fn resolve_token_market_profile(
    app_state: &AppState,
    token_mint: &str,
) -> TokenMarketProfile {
    let trade_v2_queries = TradeV2Queries::new(app_state.db_manager.read_pool().clone());
    let virtual_pool_queries = VirtualPoolQueries::new(app_state.db_manager.read_pool().clone());
    let policy = trade_v2_queries
        .get_token_policy(token_mint)
        .await
        .ok()
        .flatten();
    let pool_exists = virtual_pool_queries
        .get_pool_by_token(token_mint)
        .await
        .ok()
        .flatten()
        .is_some();
    build_market_profile(
        policy.as_ref(),
        pool_exists,
        &majors_allowlist_from_env(),
        &owned_read_majors_allowlist_from_env(),
        token_mint,
    )
}

fn token_details_data_from_cached(
    details: &CachedTokenDetails,
    ath_fallback: Option<String>,
) -> TokenDetailsData {
    TokenDetailsData {
        token_mint: details.token_mint.clone(),
        price_usd: details.price_usd.clone(),
        price_sol: Some(details.price_sol.clone()),
        market_cap_usd: details.market_cap_usd.clone(),
        ath_usd: details.ath_usd.clone().or(ath_fallback),
        price_change_pct_24h: details.price_change_pct_24h.clone(),
        ts: details.updated_at,
    }
}

#[derive(Debug, Clone, Deserialize)]
struct SolanaTrackerTradesResponse {
    #[serde(default)]
    trades: Vec<SolanaTrackerTradeRecord>,
}

#[derive(Debug, Clone, Deserialize)]
struct SolanaTrackerTradeRecord {
    tx: String,
    amount: Value,
    #[serde(rename = "priceUsd")]
    price_usd: Value,
    #[serde(rename = "volumeSol")]
    volume_sol: Option<Value>,
    #[serde(rename = "type")]
    side: String,
    wallet: String,
    time: i64,
}

fn external_rest_poll_interval() -> Duration {
    Duration::from_secs(
        std::env::var("EXTERNAL_REST_POLL_INTERVAL_SECS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(EXTERNAL_REST_POLL_INTERVAL_SECS)
            .max(1),
    )
}

fn tracker_http_base_url() -> String {
    std::env::var("SOLANA_TRACKER_BASE_URL")
        .or_else(|_| std::env::var("SOLANA_TRACKER_HTTP_BASE_URL"))
        .unwrap_or_else(|_| "https://data.solanatracker.io".to_string())
}

fn json_value_to_string(value: &Value) -> String {
    value
        .as_str()
        .map(ToOwned::to_owned)
        .or_else(|| value.as_i64().map(|v| v.to_string()))
        .or_else(|| value.as_u64().map(|v| v.to_string()))
        .or_else(|| value.as_f64().map(|v| v.to_string()))
        .unwrap_or_default()
}

fn ohlc_candle_changed(previous: &OhlcCandleData, next: &OhlcCandleData) -> bool {
    previous.bucket_ts != next.bucket_ts
        || previous.open != next.open
        || previous.high != next.high
        || previous.low != next.low
        || previous.close != next.close
        || previous.volume != next.volume
        || previous.vwap != next.vwap
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExternalLiveOhlcDecision {
    Emit,
    DropStaleBucket,
    DropUnchangedBucket,
}

fn classify_external_live_ohlc_update(
    last_emitted: Option<&OhlcCandleData>,
    next: &OhlcCandleData,
) -> ExternalLiveOhlcDecision {
    let Some(previous) = last_emitted else {
        return ExternalLiveOhlcDecision::Emit;
    };

    if next.bucket_ts < previous.bucket_ts {
        return ExternalLiveOhlcDecision::DropStaleBucket;
    }

    if next.bucket_ts == previous.bucket_ts && !ohlc_candle_changed(previous, next) {
        return ExternalLiveOhlcDecision::DropUnchangedBucket;
    }

    ExternalLiveOhlcDecision::Emit
}

fn token_details_changed(previous: &TokenDetailsData, next: &TokenDetailsData) -> bool {
    previous.price_usd != next.price_usd
        || previous.price_sol != next.price_sol
        || previous.market_cap_usd != next.market_cap_usd
        || previous.ath_usd != next.ath_usd
        || previous.price_change_pct_24h != next.price_change_pct_24h
        || previous.ts != next.ts
}

fn map_tracker_trade_to_unified(trade: SolanaTrackerTradeRecord) -> UnifiedTradeData {
    UnifiedTradeData {
        order_id: trade.tx.clone(),
        transaction_hash: trade.tx,
        side: trade.side,
        status: shared::types::TradeStatus::Confirmed,
        amount_sol: trade
            .volume_sol
            .as_ref()
            .map(json_value_to_string)
            .unwrap_or_default(),
        amount_token: json_value_to_string(&trade.amount),
        price: json_value_to_string(&trade.price_usd),
        user_address: trade.wallet,
        timestamp: trade.time,
    }
}

async fn fetch_external_trades_snapshot(
    http_client: &Client,
    token_mint: &str,
) -> anyhow::Result<Vec<UnifiedTradeData>> {
    let url = format!(
        "{}/trades/{}",
        tracker_http_base_url().trim_end_matches('/'),
        token_mint
    );
    let mut request = http_client.get(url).query(&[
        ("showMeta", "false"),
        ("parseJupiter", "true"),
        ("hideArb", "true"),
    ]);

    if let Ok(api_key) = std::env::var("SOLANA_TRACKER_API_KEY") {
        if !api_key.trim().is_empty() {
            request = request.header("x-api-key", api_key.trim());
        }
    }

    let response = request.send().await?;
    let body = response
        .error_for_status()?
        .json::<SolanaTrackerTradesResponse>()
        .await?;
    Ok(body
        .trades
        .into_iter()
        .take(50)
        .map(map_tracker_trade_to_unified)
        .collect())
}

async fn register_external_feed_lease(
    trading_cache: &TradingCache,
    feed_kind: &str,
    token_mint: &str,
    lease_id: &str,
) -> anyhow::Result<()> {
    let now_ms = chrono::Utc::now().timestamp_millis();
    let expires_at_ms = now_ms + (EXTERNAL_FEED_LEASE_TTL_SECS as i64 * 1000);
    trading_cache
        .register_external_feed_lease(
            feed_kind,
            token_mint,
            lease_id,
            expires_at_ms,
            EXTERNAL_FEED_LEASE_TTL_SECS,
        )
        .await
}

fn ws_error(message: String, id: Option<i64>) -> UnifiedServerMessage {
    UnifiedServerMessage::Error {
        message,
        code: None,
        retry_after: None,
        id,
    }
}

fn ws_error_coded(message: String, code: &'static str, id: Option<i64>) -> UnifiedServerMessage {
    UnifiedServerMessage::Error {
        message,
        code: Some(code.to_string()),
        retry_after: None,
        id,
    }
}

fn ws_error_from_app(error: AppError, id: Option<i64>) -> UnifiedServerMessage {
    UnifiedServerMessage::Error {
        message: error.public_message(),
        code: Some(error.error_code().to_string()),
        retry_after: error.retry_after_seconds(),
        id,
    }
}

fn ws_command_timeout_ms(env_key: &str, default: u64) -> u64 {
    std::env::var(env_key)
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .unwrap_or(default)
        .max(250)
}

fn ws_timeout_error(
    operation: &'static str,
    code: &'static str,
    timeout_ms: u64,
    id: Option<i64>,
) -> UnifiedServerMessage {
    UnifiedServerMessage::Error {
        message: format!("{operation} timed out after {timeout_ms}ms"),
        code: Some(code.to_string()),
        retry_after: Some(1),
        id,
    }
}

fn extract_ws_method_and_id(raw: &str) -> (Option<String>, Option<i64>) {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(raw) else {
        return (None, None);
    };

    let method = value
        .get("method")
        .and_then(serde_json::Value::as_str)
        .map(ToString::to_string);
    let id = value.get("id").and_then(serde_json::Value::as_i64);
    (method, id)
}

fn removed_ws_method_error(raw: &str) -> Option<UnifiedServerMessage> {
    let (method, id) = extract_ws_method_and_id(raw);
    if method.as_deref() != Some("trade.send") {
        return None;
    }

    Some(UnifiedServerMessage::Error {
        message:
            "`trade.send` is removed; use `trade.prepare.update`, `trade.prepare.commit`, or `trade.swap`"
                .to_string(),
        code: Some("WS_METHOD_REMOVED".to_string()),
        retry_after: None,
        id,
    })
}

fn build_chart_history_v2_ws_request(
    token_mint: String,
    interval: String,
    from: Option<i64>,
    to: Option<i64>,
    limit: Option<i64>,
) -> Result<ChartHistoryRequestV2, AppError> {
    build_chart_history_request_from_parts(token_mint, interval, from, to, limit)
}

fn build_chart_history_v2_ws_response(
    result: ChartHistoryResultV2,
    id: Option<i64>,
) -> UnifiedServerMessage {
    let payload = build_chart_history_payload(result);

    UnifiedServerMessage::ChartHistoryV2 {
        token_mint: payload.token_mint,
        interval: payload.interval,
        interval_ms: payload.interval_ms,
        candles: payload
            .candles
            .into_iter()
            .map(|c| ChartHistoryCandleV2 {
                time: c.time,
                open: c.open,
                high: c.high,
                low: c.low,
                close: c.close,
                volume: c.volume,
            })
            .collect(),
        market_cap_usd: payload.market_cap_usd,
        volume: payload.volume,
        volume_24h: payload.volume_24h,
        ath_usd: payload.ath_usd,
        rolling_change: payload.rolling_change,
        source: payload.source,
        updated_at_ms: payload.updated_at_ms,
        as_of_ts: payload.as_of_ts,
        freshness_age_ms: payload.freshness_age_ms,
        freshness_ms: payload.freshness_ms,
        stale: payload.stale,
        quality: payload.quality,
        id,
    }
}

fn chart_interval_label_for_subscription(interval_ms: i64) -> String {
    interval_label_from_ms(interval_ms).to_string()
}

fn upsert_retained_ohlc_candle(
    candles: &mut Vec<OhlcCandleData>,
    candle: OhlcCandleData,
    limit: usize,
) {
    if let Some(existing_index) = candles
        .iter()
        .position(|existing| existing.bucket_ts == candle.bucket_ts)
    {
        candles[existing_index] = candle;
    } else {
        candles.push(candle);
    }

    candles.sort_by_key(|entry| entry.bucket_ts);

    if candles.len() > limit {
        let trim = candles.len() - limit;
        candles.drain(0..trim);
    }
}

fn map_trade_quote_response(data: TradeQuoteResponseV2) -> TradeQuoteResponseData {
    TradeQuoteResponseData {
        quote_id: Some(data.quote_id),
        route_fingerprint: Some(data.route_fingerprint),
        adapter: Some(data.adapter),
        provider: Some(data.provider),
        input_mint: data.input_mint,
        output_mint: data.output_mint,
        input_decimals: data.input_decimals,
        output_decimals: data.output_decimals,
        route_type: data.route_type,
        execution_strategy: data.execution_strategy,
        legs: data.legs,
        input_amount: data.input_amount,
        output_amount: data.output_amount,
        input_amount_ui: Some(data.input_amount_ui),
        expected_output_ui: Some(data.expected_output_ui),
        minimum_output_ui: Some(data.minimum_output_ui),
        token_decimals: Some(data.token_decimals),
        quote_asset_decimals: Some(data.quote_asset_decimals),
        price: data.price,
        price_impact_bps: data.price_impact_bps as u32,
        minimum_output: data.minimum_out,
        valid_until: data.valid_until,
    }
}

fn map_trade_prepared_response(
    data: crate::services::trading_hot_path::PreparedTradeSnapshot,
) -> TradePreparedResponseData {
    TradePreparedResponseData {
        prepared_intent_id: data.prepared_intent_id,
        overlay_id: data.overlay_id,
        normalized_amount: data.normalized_amount,
        adapter: data.quote.adapter.clone(),
        provider: data.quote.provider.clone(),
        input_mint: data.quote.input_mint.clone(),
        output_mint: data.quote.output_mint.clone(),
        input_decimals: data.quote.input_decimals,
        output_decimals: data.quote.output_decimals,
        route_type: data.route_type,
        execution_strategy: data.execution_strategy,
        legs: data.legs,
        signer_mode: data.signer_mode.as_str().to_string(),
        submit_rail: match data.submit_rail {
            crate::services::trading_hot_path::SubmitRail::Rpc => "rpc",
            crate::services::trading_hot_path::SubmitRail::JitoBlockEngine => "jito_block_engine",
            crate::services::trading_hot_path::SubmitRail::JupiterManaged => "jupiter_managed",
        }
        .to_string(),
        quote_id: data.quote.quote_id.clone(),
        route_fingerprint: data.quote.route_fingerprint.clone(),
        input_amount: data.quote.input_amount.clone(),
        output_amount: data.quote.output_amount.clone(),
        minimum_output: data.quote.minimum_out.clone(),
        input_amount_ui: data.quote.input_amount_ui.clone(),
        expected_output_ui: data.quote.expected_output_ui.clone(),
        minimum_output_ui: data.quote.minimum_output_ui.clone(),
        token_decimals: data.quote.token_decimals,
        quote_asset_decimals: data.quote.quote_asset_decimals,
        price: data.quote.price.clone(),
        price_impact_bps: data.quote.price_impact_bps,
        valid_until: data.quote.valid_until,
        expires_at_ms: data.expires_at_ms,
        client_sequence: data.client_sequence,
        route_metadata: data.route_metadata,
        readiness_flags: data.readiness_flags,
        graph_preview: data.graph_preview,
    }
}

fn map_trade_session_response(data: DelegatedTradingSession) -> TradeSessionResponseData {
    TradeSessionResponseData {
        session_id: data.session_id,
        user_id: data.user_id,
        wallet_address: data.wallet_address,
        server_wallet_id: data.server_wallet_id,
        cluster: data.cluster,
        signer_mode: data.signer_mode.as_str().to_string(),
        fallback_to_privy: data.fallback_to_privy,
        created_at_ms: data.created_at_ms,
        last_used_at_ms: data.last_used_at_ms,
        idle_timeout_ms: data.idle_timeout_ms,
        expires_at_ms: data.expires_at_ms,
        revoked_at_ms: data.revoked_at_ms,
    }
}

fn map_trade_submitted_response(
    data: crate::handlers::trading_v2_canonical::TradeSubmitResponseV2,
) -> TradeSubmittedResponseData {
    TradeSubmittedResponseData {
        order_id: data.order_id,
        status: data.status,
        signature: data.signature,
        trade_type: data.trade_type,
        token_mint: data.token_mint,
        input_mint: data.input_mint,
        output_mint: data.output_mint,
        input_decimals: data.input_decimals,
        output_decimals: data.output_decimals,
        route_type: data.route_type,
        execution_strategy: data.execution_strategy,
        legs: data.legs,
        amount_in: data.amount_in,
        amount_out: data.amount_out,
        minimum_out: Some(data.minimum_out),
        expected_out: Some(data.expected_out),
        actual_out: data.actual_out,
        input_amount_ui: Some(data.input_amount_ui),
        minimum_output_ui: Some(data.minimum_output_ui),
        expected_output_ui: Some(data.expected_output_ui),
        actual_output_ui: data.actual_output_ui,
        token_decimals: Some(data.token_decimals),
        quote_asset_decimals: Some(data.quote_asset_decimals),
        price: data.price,
        price_impact_bps: data.price_impact_bps,
        recipient: data.recipient,
        adapter: data.adapter,
        provider: data.provider,
        quote_id: data.quote_id,
        route_fingerprint: data.route_fingerprint,
        error_class: data.error_class,
        retryable: data.retryable,
        unsupported_reason: data.unsupported_reason,
        requested_rail: data.requested_rail,
        accepted_rail: data.accepted_rail,
        fee_policy_label: data.fee_policy_label,
        compute_priority_fee_micro_lamports: data.compute_priority_fee_micro_lamports,
        jito_tip_lamports: data.jito_tip_lamports,
        optimistic_state: data.optimistic_state,
        jito_bundle_id: data.jito_bundle_id,
        jito_accepted_at_ms: data.jito_accepted_at_ms,
        jito_retry_count: data.jito_retry_count,
        jito_retry_reasons: data.jito_retry_reasons,
        partial_status: data.partial_status,
        intermediate_asset_mint: data.intermediate_asset_mint,
        sponsored_gas_eligible: data.sponsored_gas_eligible,
        sponsored_gas_used: data.sponsored_gas_used,
        fee_payer_mode: data.fee_payer_mode,
        inventory_requested: data.inventory_requested,
        inventory_eligible: data.inventory_eligible,
        inventory_used: data.inventory_used,
        inventory_reason: data.inventory_reason,
    }
}

fn map_canonical_trade_submitted_response(
    data: crate::services::trading_v2_core::CanonicalSwapSubmitResponse,
) -> TradeSubmittedResponseData {
    let price = data
        .price
        .parse::<rust_decimal::Decimal>()
        .ok()
        .filter(|value| *value > rust_decimal::Decimal::ZERO)
        .map(|_| data.price.clone());

    TradeSubmittedResponseData {
        order_id: data.order_id,
        status: data.status,
        signature: data.signature,
        trade_type: data.side,
        token_mint: data.token_mint,
        input_mint: data.input_mint,
        output_mint: data.output_mint,
        input_decimals: data.input_decimals,
        output_decimals: data.output_decimals,
        route_type: data.route_type,
        execution_strategy: data.execution_strategy,
        legs: data.legs,
        amount_in: data.amount_in,
        amount_out: data.amount_out,
        minimum_out: Some(data.minimum_out),
        expected_out: Some(data.expected_out),
        actual_out: data.actual_out,
        input_amount_ui: Some(data.input_amount_ui),
        minimum_output_ui: Some(data.minimum_output_ui),
        expected_output_ui: Some(data.expected_output_ui),
        actual_output_ui: data.actual_output_ui,
        token_decimals: Some(data.token_decimals),
        quote_asset_decimals: Some(data.quote_asset_decimals),
        price: price.clone(),
        price_impact_bps: price.as_ref().map(|_| data.price_impact_bps),
        recipient: None,
        adapter: Some(data.adapter),
        provider: Some(data.provider),
        quote_id: data.quote_id,
        route_fingerprint: data.route_fingerprint,
        error_class: data.error_class,
        retryable: data.retryable,
        unsupported_reason: data.unsupported_reason,
        requested_rail: data.requested_rail,
        accepted_rail: data.accepted_rail,
        fee_policy_label: data.fee_policy_label,
        compute_priority_fee_micro_lamports: data.compute_priority_fee_micro_lamports,
        jito_tip_lamports: data.jito_tip_lamports,
        optimistic_state: data.optimistic_state,
        jito_bundle_id: data.jito_bundle_id,
        jito_accepted_at_ms: data.jito_accepted_at_ms,
        jito_retry_count: data.jito_retry_count,
        jito_retry_reasons: data.jito_retry_reasons,
        partial_status: data.partial_status,
        intermediate_asset_mint: data.intermediate_asset_mint,
        sponsored_gas_eligible: data.sponsored_gas_eligible,
        sponsored_gas_used: data.sponsored_gas_used,
        fee_payer_mode: data.fee_payer_mode,
        inventory_requested: data.inventory_requested,
        inventory_eligible: data.inventory_eligible,
        inventory_used: data.inventory_used,
        inventory_reason: data.inventory_reason,
    }
}

fn map_trade_status_response(
    data: crate::handlers::trading_v2_canonical::TradeStatusResponse,
) -> TradeStatusResponseData {
    TradeStatusResponseData {
        order_id: data.order_id,
        signature: data.signature,
        status: data.status,
        trade_type: data.trade_type,
        token_mint: data.token_mint,
        input_mint: data.input_mint,
        output_mint: data.output_mint,
        input_decimals: data.input_decimals,
        output_decimals: data.output_decimals,
        route_type: data.route_type,
        execution_strategy: data.execution_strategy,
        legs: data.legs,
        amount_in: data.amount_in,
        amount_out: data.amount_out,
        minimum_out: Some(data.minimum_out),
        expected_out: Some(data.expected_out),
        actual_out: data.actual_out,
        input_amount_ui: Some(data.input_amount_ui),
        minimum_output_ui: Some(data.minimum_output_ui),
        expected_output_ui: Some(data.expected_output_ui),
        actual_output_ui: data.actual_output_ui,
        token_decimals: Some(data.token_decimals),
        quote_asset_decimals: Some(data.quote_asset_decimals),
        price: data.price,
        price_impact_bps: data.price_impact_bps,
        recipient: data.recipient,
        created_at: data.created_at,
        confirmed_at: data.confirmed_at,
        error_message: data.error_message,
        lifecycle_seq: data.lifecycle_seq,
        adapter: data.adapter,
        provider: data.provider,
        quote_id: data.quote_id,
        route_fingerprint: data.route_fingerprint,
        requested_rail: data.requested_rail,
        accepted_rail: data.accepted_rail,
        fee_policy_label: data.fee_policy_label,
        compute_priority_fee_micro_lamports: data.compute_priority_fee_micro_lamports,
        jito_tip_lamports: data.jito_tip_lamports,
        optimistic_state: data.optimistic_state,
        jito_bundle_id: data.jito_bundle_id,
        jito_accepted_at_ms: data.jito_accepted_at_ms,
        jito_retry_count: data.jito_retry_count,
        jito_retry_reasons: data.jito_retry_reasons,
        final_truth_source: data.final_truth_source,
        final_truth_at_ms: data.final_truth_at_ms,
        error_class: data.error_class,
        retryable: data.retryable,
        unsupported_reason: data.unsupported_reason,
        partial_status: data.partial_status,
        intermediate_asset_mint: data.intermediate_asset_mint,
        sponsored_gas_eligible: data.sponsored_gas_eligible,
        sponsored_gas_used: data.sponsored_gas_used,
        fee_payer_mode: data.fee_payer_mode,
        inventory_requested: data.inventory_requested,
        inventory_eligible: data.inventory_eligible,
        inventory_used: data.inventory_used,
        inventory_reason: data.inventory_reason,
    }
}

async fn authenticated_user_from_ws(
    app_state: &AppState,
    user_id: Option<Uuid>,
) -> Result<AuthenticatedUser, AppError> {
    let user_id = require_authenticated_ws_user_id(user_id)?;

    let user = app_state
        .user_queries
        .get_user_by_id(user_id)
        .await
        .map_err(|e| AppError::Internal(format!("Database error during user lookup: {e}")))?
        .ok_or_else(|| AppError::Unauthorized("User not found. Please log in again.".into()))?;

    let authenticated_user = AuthenticatedUser {
        user_id: user.id,
        privy_user_id: user.privy_user_id.unwrap_or_default(),
        wallet_address: user.wallet_address.unwrap_or_default(),
        delegation_status: user.delegation_status.unwrap_or_else(|| "none".to_string()),
        username: user.username,
        server_wallet_id: user.server_wallet_id,
        server_wallet_address: user.server_wallet_address,
    };

    Ok(authenticated_user)
}

async fn trading_user_from_ws(
    app_state: &AppState,
    user_id: Option<Uuid>,
) -> Result<TradingUser, AppError> {
    let authenticated_user = authenticated_user_from_ws(app_state, user_id).await?;

    if authenticated_user.server_wallet_id.is_none() {
        return Err(AppError::Forbidden(
            "Trading requires a server wallet. Please re-authenticate.".to_string(),
        ));
    }

    Ok(TradingUser(authenticated_user))
}

async fn trading_user_from_state(
    app_state: &AppState,
    state: &mut ConnectionState,
) -> Result<TradingUser, AppError> {
    if let Some(trading_user) = state.trading_user.clone() {
        return Ok(trading_user);
    }

    let trading_user = trading_user_from_ws(app_state, state.user_id).await?;
    state.trading_user = Some(trading_user.clone());
    Ok(trading_user)
}

async fn check_ws_command_rate_limit(
    app_state: &AppState,
    user_id: Option<Uuid>,
    method: &str,
    path: &str,
    id: Option<i64>,
    is_write: bool,
) -> Option<UnifiedServerMessage> {
    let Some(rate_limiter) = app_state.rate_limiter.as_ref() else {
        return None;
    };

    let Some(user_id) = user_id else {
        return None;
    };

    let identifier = RateLimitIdentifier::UserId(user_id);
    match rate_limiter
        .check_rate_limit(&identifier, path, method)
        .await
    {
        Ok(RateLimitResult::Allowed { .. }) => None,
        Ok(RateLimitResult::RateLimited { retry_after, limit }) => {
            Some(UnifiedServerMessage::Error {
                message: format!("Too many requests. Limit: {limit} requests per window"),
                code: Some("RATE_LIMIT_EXCEEDED".to_string()),
                retry_after: Some(retry_after),
                id,
            })
        }
        Err(e) => {
            tracing::error!(error = %e, method = %method, path = %path, "WS command rate limit check failed");
            if is_write {
                Some(ws_error_from_app(
                    AppError::TradingProtectionUnavailable(
                        "Rate limiting protection unavailable for trade writes".to_string(),
                    ),
                    id,
                ))
            } else {
                None
            }
        }
    }
}

/// Unified WebSocket handler
pub async fn unified_websocket_handler(
    ws: WebSocketUpgrade,
    headers: HeaderMap,
    Query(query): Query<UnifiedWebSocketQuery>,
    State(state): State<AppState>,
) -> Response {
    tracing::info!("New unified WebSocket connection");

    let trading_cache = state.trading_cache.clone();
    let chart_metrics = state.chart_metrics.clone();
    let initial_user_id = ws_auth::resolve_ws_user_id(&headers, query.token.as_deref());
    // Clone state for the async block
    let state_clone = state.clone();

    ws.on_upgrade(move |socket| async move {
        // Record connection opened
        let active_count = chart_metrics.record_websocket_opened();
        tracing::debug!(
            active_connections = active_count,
            "Unified WebSocket connection opened"
        );

        match trading_cache {
            Some(cache) => {
                // Verify Redis health before proceeding
                if let Err(e) = cache.ohlc.health_check().await {
                    tracing::warn!(error = %e, "Redis health check failed, closing WebSocket");
                    let (mut sender, _) = socket.split();
                    let error_msg = ws_error(
                        "Real-time data temporarily unavailable. Please retry.".to_string(),
                        None,
                    );
                    if let Ok(msg_json) = serde_json::to_string(&error_msg) {
                        let _ = sender.send(Message::Text(msg_json.into())).await;
                    }
                    let _ = sender.send(Message::Close(None)).await;
                    chart_metrics.record_websocket_closed();
                    return;
                }

                // Handle the WebSocket connection
                if let Err(e) = handle_unified_websocket(
                    socket,
                    cache,
                    chart_metrics.clone(),
                    state_clone,
                    initial_user_id,
                )
                .await
                {
                    tracing::warn!(error = %e, "Unified WebSocket handler error");
                }
            }
            None => {
                // Redis unavailable - close connection gracefully
                tracing::warn!("Redis cache unavailable, closing WebSocket connection");
                let (mut sender, _) = socket.split();
                let error_msg = ws_error(
                    "Real-time data temporarily unavailable. Please retry.".to_string(),
                    None,
                );
                if let Ok(msg_json) = serde_json::to_string(&error_msg) {
                    let _ = sender.send(Message::Text(msg_json.into())).await;
                }
                let _ = sender.send(Message::Close(None)).await;
            }
        }

        // Record connection closed
        let remaining = chart_metrics.record_websocket_closed();
        tracing::debug!(
            active_connections = remaining,
            "Unified WebSocket connection closed"
        );
    })
}

/// Handle unified WebSocket connection
async fn handle_unified_websocket(
    socket: axum::extract::ws::WebSocket,
    trading_cache: Arc<TradingCache>,
    chart_metrics: Arc<ChartMetrics>,
    app_state: AppState,
    initial_user_id: Option<Uuid>,
) -> anyhow::Result<()> {
    let (mut sender, mut receiver) = socket.split();
    let mut state = ConnectionState::new();
    let pong_timeout = Duration::from_secs(WS_PONG_TIMEOUT_SECS);
    let websocket_manager = app_state.websocket_manager.clone();
    let slow_consumer_signal = SlowConsumerSignal::default();

    // Handle initial authentication if auth was provided in headers/query.
    if let Some(user_id) = initial_user_id {
        state.user_id = Some(user_id);
        let auth_msg = UnifiedServerMessage::Authenticated { user_id, id: None };
        if let Ok(msg_json) = serde_json::to_string(&auth_msg) {
            let _ = sender.send(Message::Text(msg_json.into())).await;
            chart_metrics.record_websocket_message_sent();
        }
    }

    // Channel for receiving subscription updates
    let (sub_tx_raw, mut sub_rx) = mpsc::channel::<String>(WS_OUTBOUND_BUFFER);
    let sub_tx = BoundedQueue::new(sub_tx_raw, slow_consumer_signal.clone());
    let trade_command_semaphore = Arc::new(Semaphore::new(WS_MAX_CONCURRENT_TRADE_COMMANDS));

    // Ping interval
    let mut ping_interval = tokio::time::interval(Duration::from_secs(WS_PING_INTERVAL_SECS));

    // Active subscription handles
    let mut ohlc_subscriptions: Vec<(String, tokio::task::JoinHandle<()>)> = Vec::new();
    let mut trade_subscriptions: Vec<(String, tokio::task::JoinHandle<()>)> = Vec::new();
    let mut token_details_subscriptions: Vec<(String, tokio::task::JoinHandle<()>)> = Vec::new();
    let mut stream_subscriptions: Vec<(String, tokio::task::JoinHandle<()>)> = Vec::new();
    let mut user_subscriptions: Vec<(String, tokio::task::JoinHandle<()>)> = Vec::new();
    let mut sol_price_subscriptions: Vec<(String, tokio::task::JoinHandle<()>)> = Vec::new();

    let (notification_event_tx_raw, mut notification_event_rx) =
        mpsc::channel::<(Uuid, WebSocketMessage)>(WS_DIRECT_MESSAGE_BUFFER);
    let notification_event_tx =
        BoundedQueue::new(notification_event_tx_raw, slow_consumer_signal.clone());

    if let Some(ref ws_manager) = websocket_manager {
        let mut receiver = ws_manager.subscribe_to_events();
        let notification_tx = notification_event_tx.clone();

        tokio::spawn(async move {
            while let Ok(event) = receiver.recv().await {
                if let DistributedWebSocketEvent::UserNotification { user_id, message } = event {
                    let _ = notification_tx.send((user_id, message));
                }
            }
        });
    }

    loop {
        if slow_consumer_signal.is_triggered() {
            close_slow_consumer_connection(&mut sender, &chart_metrics).await;
            break;
        }

        let slow_consumer_notified = slow_consumer_signal.notify.notified();
        tokio::pin!(slow_consumer_notified);

        tokio::select! {
            _ = &mut slow_consumer_notified => {
                close_slow_consumer_connection(&mut sender, &chart_metrics).await;
                break;
            }
            // Handle incoming WebSocket messages from client
            msg = receiver.next() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        state.record_activity();

                        // Rate limiting
                        if !state.check_rate_limit() {
                            let error_msg = ws_error(
                                "Rate limit exceeded. Max 10 messages per second.".to_string(),
                                None,
                            );
                            if let Ok(msg_json) = serde_json::to_string(&error_msg) {
                                let _ = sender.send(Message::Text(msg_json.into())).await;
                                chart_metrics.record_websocket_message_sent();
                            }
                            continue;
                        }

                        // Parse client message
                        if let Ok(client_msg) = serde_json::from_str::<UnifiedClientMessage>(&text) {
                            match client_msg {
                                UnifiedClientMessage::Subscribe { channels, resume_after, id } => {
                                    let result = handle_subscribe(
                                        &mut state,
                                        &channels,
                                        resume_after.as_ref(),
                                        &trading_cache,
                                        &sub_tx,
                                        &mut ohlc_subscriptions,
                                        &mut trade_subscriptions,
                                        &mut token_details_subscriptions,
                                        &mut stream_subscriptions,
                                        &mut user_subscriptions,
                                        &mut sol_price_subscriptions,
                                        &app_state,
                                        &mut sender,
                                        &chart_metrics,
                                        id,
                                    ).await;

                                    let response = match result {
                                        Ok(subscribed) => UnifiedServerMessage::Subscribed {
                                            channels: subscribed,
                                            id,
                                        },
                                        Err(e) => ws_error(e.to_string(), id),
                                    };

                                    if let Ok(msg_json) = serde_json::to_string(&response) {
                                        let _ = sender.send(Message::Text(msg_json.into())).await;
                                        chart_metrics.record_websocket_message_sent();
                                    }
                                }
                                UnifiedClientMessage::Unsubscribe { channels, id } => {
                                    handle_unsubscribe(
                                        &mut state,
                                        &channels,
                                        &mut ohlc_subscriptions,
                                        &mut trade_subscriptions,
                                        &mut token_details_subscriptions,
                                        &mut stream_subscriptions,
                                        &mut user_subscriptions,
                                        &mut sol_price_subscriptions,
                                    ).await;

                                    let response = UnifiedServerMessage::Unsubscribed {
                                        channels,
                                        id,
                                    };

                                    if let Ok(msg_json) = serde_json::to_string(&response) {
                                        let _ = sender.send(Message::Text(msg_json.into())).await;
                                        chart_metrics.record_websocket_message_sent();
                                    }
                                }
                                UnifiedClientMessage::Auth { token, id } => {
                                    let response = if let Some(user_id) = ws_auth::validate_jwt_token(&token, "unified_ws_auth_message") {
                                        state.user_id = Some(user_id);
                                        state.trading_user = None;
                                        UnifiedServerMessage::Authenticated { user_id, id }
                                    } else {
                                        ws_error("Invalid or expired token".to_string(), id)
                                    };

                                    if let Ok(msg_json) = serde_json::to_string(&response) {
                                        let _ = sender.send(Message::Text(msg_json.into())).await;
                                        chart_metrics.record_websocket_message_sent();
                                    }
                                }
                                UnifiedClientMessage::Ping { id } => {
                                    let pong = UnifiedServerMessage::Pong { id };
                                    if let Ok(msg_json) = serde_json::to_string(&pong) {
                                        let _ = sender.send(Message::Text(msg_json.into())).await;
                                        chart_metrics.record_websocket_message_sent();
                                    }
                                }
                                UnifiedClientMessage::BalanceRefresh { id } => {
                                    let app_state = app_state.clone();
                                    let tx = sub_tx.clone();
                                    let user_id = state.user_id;
                                    tokio::spawn(async move {
                                        if let Some(rate_limit_msg) = check_ws_command_rate_limit(
                                            &app_state,
                                            user_id,
                                            "GET",
                                            "/api/v1/wallets/{wallet_address}/balance",
                                            id,
                                            false,
                                        )
                                        .await
                                        {
                                            if let Ok(msg_json) =
                                                serde_json::to_string(&rate_limit_msg)
                                            {
                                                let _ = tx.send(msg_json);
                                            }
                                            return;
                                        }

                                        let response = match authenticated_user_from_ws(
                                            &app_state,
                                            user_id,
                                        )
                                        .await
                                        {
                                            Ok(authenticated_user) => {
                                                let wallet_address =
                                                    preferred_balance_wallet_address(
                                                        &authenticated_user,
                                                    )
                                                    .to_string();
                                                let channel = format!(
                                                    "user:{}:balance",
                                                    authenticated_user.user_id
                                                );

                                                match get_cached_or_build_user_balance_snapshot(
                                                    authenticated_user.user_id,
                                                    &wallet_address,
                                                    &app_state.token_indexing_queries,
                                                    &app_state.trade_indexing_queries,
                                                    &TradeV2Queries::new(
                                                        app_state.db_manager.read_pool().clone(),
                                                    ),
                                                    app_state.cache_client.as_deref(),
                                                    app_state.trading_cache.as_deref(),
                                                    true,
                                                )
                                                .await
                                                {
                                                    Ok(snapshot) => {
                                                        build_user_balance_refresh_message(
                                                            channel, &snapshot, id,
                                                        )
                                                    }
                                                    Err(e) => ws_error_from_app(e, id),
                                                }
                                            }
                                            Err(e) => ws_error_from_app(e, id),
                                        };

                                        if let Ok(msg_json) = serde_json::to_string(&response) {
                                            let _ = tx.send(msg_json);
                                        }
                                    });
                                }
                                UnifiedClientMessage::ChartHistoryV2 {
                                    token_mint,
                                    interval,
                                    from,
                                    to,
                                    limit,
                                    id,
                                } => {
                                    let app_state = app_state.clone();
                                    let tx = sub_tx.clone();
                                    let user_id = state.user_id;
                                    tokio::spawn(async move {
                                        if let Some(rate_limit_msg) = check_ws_command_rate_limit(
                                            &app_state,
                                            user_id,
                                            "GET",
                                            "/api/v2/chart/history",
                                            id,
                                            false,
                                        )
                                        .await
                                        {
                                            if let Ok(msg_json) =
                                                serde_json::to_string(&rate_limit_msg)
                                            {
                                                let _ = tx.send(msg_json);
                                            }
                                            return;
                                        }

                                        let request = match build_chart_history_v2_ws_request(
                                            token_mint,
                                            interval,
                                            from,
                                            to,
                                            limit,
                                        ) {
                                            Ok(request) => request,
                                            Err(error) => {
                                                let response = ws_error_from_app(error, id);
                                                if let Ok(msg_json) =
                                                    serde_json::to_string(&response)
                                                {
                                                    let _ = tx.send(msg_json);
                                                }
                                                return;
                                            }
                                        };

                                        let router = ChartRouter::from_state(&app_state);
                                        let timeout_ms = ws_command_timeout_ms(
                                            "WS_CHART_COMMAND_TIMEOUT_MS",
                                            DEFAULT_WS_CHART_COMMAND_TIMEOUT_MS,
                                        );
                                        let token_mint = request.token_mint.clone();
                                        let interval_ms = request.interval_ms;
                                        let response = match tokio::time::timeout(
                                            Duration::from_millis(timeout_ms),
                                            router.get_history(request),
                                        )
                                        .await
                                        {
                                            Ok(Ok(result)) => {
                                                build_chart_history_v2_ws_response(result, id)
                                            }
                                            Ok(Err(error)) => ws_error_from_app(error, id),
                                            Err(_) => {
                                                tracing::warn!(
                                                    id,
                                                    user_id = ?user_id,
                                                    token_mint = %token_mint,
                                                    interval_ms,
                                                    timeout_ms,
                                                    "WS chart.history.v2 command timed out"
                                                );
                                                ws_timeout_error(
                                                    "chart.history.v2",
                                                    "WS_CHART_HISTORY_TIMEOUT",
                                                    timeout_ms,
                                                    id,
                                                )
                                            }
                                        };

                                        if let Ok(msg_json) = serde_json::to_string(&response) {
                                            let _ = tx.send(msg_json);
                                        }
                                    });
                                }
                                UnifiedClientMessage::TradeQuote {
                                    input_mint,
                                    output_mint,
                                    amount,
                                    slippage_bps,
                                    id,
                                } => {
                                    let app_state = app_state.clone();
                                    let tx = sub_tx.clone();
                                    let user_id = state.user_id;
                                    tokio::spawn(async move {
                                        if let Some(rate_limit_msg) = check_ws_command_rate_limit(
                                            &app_state,
                                            user_id,
                                            "POST",
                                            "/api/v2/trade/quote",
                                            id,
                                            false,
                                        )
                                        .await
                                        {
                                            if let Ok(msg_json) = serde_json::to_string(&rate_limit_msg) {
                                                let _ = tx.send(msg_json);
                                            }
                                            return;
                                        }

                                        let request = TradeQuoteRequestV2 {
                                            input_mint,
                                            output_mint,
                                            amount_in: amount,
                                            slippage_bps,
                                        };
                                        let response = match ws_trade_quote(
                                            app_state,
                                            CorrelationId::new(),
                                            request,
                                        )
                                        .await
                                        {
                                            Ok(data) => UnifiedServerMessage::TradeQuote {
                                                data: map_trade_quote_response(data),
                                                id,
                                            },
                                            Err(e) => ws_error_from_app(e, id),
                                        };

                                        if let Ok(msg_json) = serde_json::to_string(&response) {
                                            let _ = tx.send(msg_json);
                                        }
                                    });
                                }
                                UnifiedClientMessage::TradeSwap {
                                    input_mint,
                                    output_mint,
                                    amount_in,
                                    minimum_out,
                                    slippage_bps,
                                    priority_fee,
                                    idempotency_key,
                                    quote_id,
                                    route_fingerprint,
                                    quote_valid_until,
                                    allow_server_reroute,
                                    prepared_intent_id,
                                    delegated_session_id,
                                    id,
                                } => {
                                    let trading_user =
                                        match trading_user_from_state(&app_state, &mut state).await
                                        {
                                            Ok(user) => user,
                                            Err(e) => {
                                                let response = ws_error_from_app(e, id);
                                                if let Ok(msg_json) = serde_json::to_string(&response)
                                                {
                                                    let _ = sub_tx.send(msg_json);
                                                }
                                                continue;
                                            }
                                        };
                                    let permit = match trade_command_semaphore
                                        .clone()
                                        .try_acquire_owned()
                                    {
                                        Ok(permit) => permit,
                                        Err(_) => {
                                            let response = UnifiedServerMessage::Error {
                                                message:
                                                    "Too many in-flight trade commands on this connection"
                                                        .to_string(),
                                                code: Some("WS_TRADE_CONCURRENCY_LIMIT".to_string()),
                                                retry_after: Some(1),
                                                id,
                                            };
                                            if let Ok(msg_json) =
                                                serde_json::to_string(&response)
                                            {
                                                let _ = sub_tx.send(msg_json);
                                            }
                                            continue;
                                        }
                                    };
                                    let app_state = app_state.clone();
                                    let tx = sub_tx.clone();
                                    let user_id = state.user_id;
                                    tokio::spawn(async move {
                                        let _permit = permit;
                                        let submit_start = Instant::now();
                                        if let Some(rate_limit_msg) = check_ws_command_rate_limit(
                                            &app_state,
                                            user_id,
                                            "POST",
                                            "/api/v2/trade/swap",
                                            id,
                                            true,
                                        )
                                        .await
                                        {
                                            if let Ok(msg_json) = serde_json::to_string(&rate_limit_msg) {
                                                let _ = tx.send(msg_json);
                                            }
                                            return;
                                        }
                                        let request = TradeSwapRequestV2 {
                                            input_mint,
                                            output_mint,
                                            amount_in,
                                            minimum_out,
                                            slippage_bps,
                                            priority_fee,
                                            idempotency_key,
                                            quote_id,
                                            route_fingerprint,
                                            quote_valid_until,
                                            allow_server_reroute,
                                            prepared_intent_id,
                                            delegated_session_id,
                                        };
                                        let response = match ws_trade_swap(
                                            trading_user,
                                            app_state,
                                            CorrelationId::new(),
                                            request,
                                        )
                                        .await
                                        {
                                            Ok(data) => {
                                                trading_lifecycle_metrics().record_submit_ack_latency_ms(
                                                    submit_start.elapsed().as_millis() as u64,
                                                );
                                                UnifiedServerMessage::TradeSubmitted {
                                                    data: map_trade_submitted_response(data),
                                                    id,
                                                }
                                            }
                                            Err(e) => ws_error_from_app(e, id),
                                        };

                                        if let Ok(msg_json) = serde_json::to_string(&response) {
                                            let _ = tx.send(msg_json);
                                        }
                                    });
                                }
                                UnifiedClientMessage::TradePrepareUpdate {
                                    input_mint,
                                    output_mint,
                                    raw_input,
                                    slippage_bps,
                                    priority_fee,
                                    client_sequence,
                                    quote_mode,
                                    id,
                                } => {
                                    let trading_user =
                                        match trading_user_from_state(&app_state, &mut state).await
                                        {
                                            Ok(user) => user,
                                            Err(e) => {
                                                let response = ws_error_from_app(e, id);
                                                if let Ok(msg_json) = serde_json::to_string(&response)
                                                {
                                                    let _ = sub_tx.send(msg_json);
                                                }
                                                continue;
                                            }
                                        };
                                    let app_state = app_state.clone();
                                    let tx = sub_tx.clone();
                                    let user_id = state.user_id;
                                    tokio::spawn(async move {
                                        if let Some(rate_limit_msg) = check_ws_command_rate_limit(
                                            &app_state,
                                            user_id,
                                            "POST",
                                            "/ws/v1 trade.prepare.update",
                                            id,
                                            false,
                                        )
                                        .await
                                        {
                                            if let Ok(msg_json) = serde_json::to_string(&rate_limit_msg) {
                                                let _ = tx.send(msg_json);
                                            }
                                            return;
                                        }
                                        let hot_path = TradingHotPathService::new(app_state);
                                        let request = PrepareTradeUpdateRequest {
                                            input_mint,
                                            output_mint,
                                            raw_input,
                                            slippage_bps,
                                            priority_fee,
                                            client_sequence,
                                            quote_mode,
                                        };
                                        let timeout_ms = ws_command_timeout_ms(
                                            "WS_TRADE_PREPARE_TIMEOUT_MS",
                                            DEFAULT_WS_TRADE_PREPARE_TIMEOUT_MS,
                                        );
                                        let input_mint = request.input_mint.clone();
                                        let output_mint = request.output_mint.clone();
                                        let client_sequence = request.client_sequence;
                                        let response = match tokio::time::timeout(
                                            Duration::from_millis(timeout_ms),
                                            hot_path.prepare_intent(&trading_user, request),
                                        )
                                        .await
                                        {
                                            Ok(Ok(data)) => UnifiedServerMessage::TradePrepared {
                                                data: map_trade_prepared_response(data),
                                                id,
                                            },
                                            Ok(Err(e)) => ws_error_from_app(e, id),
                                            Err(_) => {
                                                tracing::warn!(
                                                    id,
                                                    user_id = ?user_id,
                                                    input_mint = %input_mint,
                                                    output_mint = %output_mint,
                                                    client_sequence,
                                                    timeout_ms,
                                                    "WS trade.prepare.update command timed out"
                                                );
                                                ws_timeout_error(
                                                    "trade.prepare.update",
                                                    "WS_TRADE_PREPARE_TIMEOUT",
                                                    timeout_ms,
                                                    id,
                                                )
                                            }
                                        };
                                        if let Ok(msg_json) = serde_json::to_string(&response) {
                                            let _ = tx.send(msg_json);
                                        }
                                    });
                                }
                                UnifiedClientMessage::TradePrepareCommit {
                                    prepared_intent_id,
                                    expected_client_sequence,
                                    idempotency_key,
                                    delegated_session_id,
                                    id,
                                } => {
                                    let trading_user =
                                        match trading_user_from_state(&app_state, &mut state).await
                                        {
                                            Ok(user) => user,
                                            Err(e) => {
                                                let response = ws_error_from_app(e, id);
                                                if let Ok(msg_json) = serde_json::to_string(&response)
                                                {
                                                    let _ = sub_tx.send(msg_json);
                                                }
                                                continue;
                                            }
                                        };
                                    let permit = match trade_command_semaphore
                                        .clone()
                                        .try_acquire_owned()
                                    {
                                        Ok(permit) => permit,
                                        Err(_) => {
                                            let response = UnifiedServerMessage::Error {
                                                message:
                                                    "Too many in-flight trade commands on this connection"
                                                        .to_string(),
                                                code: Some("WS_TRADE_CONCURRENCY_LIMIT".to_string()),
                                                retry_after: Some(1),
                                                id,
                                            };
                                            if let Ok(msg_json) =
                                                serde_json::to_string(&response)
                                            {
                                                let _ = sub_tx.send(msg_json);
                                            }
                                            continue;
                                        }
                                    };
                                    let app_state = app_state.clone();
                                    let tx = sub_tx.clone();
                                    let user_id = state.user_id;
                                    tokio::spawn(async move {
                                        let _permit = permit;
                                        if let Some(rate_limit_msg) = check_ws_command_rate_limit(
                                            &app_state,
                                            user_id,
                                            "POST",
                                            "/ws/v1 trade.prepare.commit",
                                            id,
                                            true,
                                        )
                                        .await
                                        {
                                            if let Ok(msg_json) = serde_json::to_string(&rate_limit_msg) {
                                                let _ = tx.send(msg_json);
                                            }
                                            return;
                                        }
                                        let hot_path = TradingHotPathService::new(app_state.clone());
                                        let response = match hot_path
                                            .resolve_commit_swap_request(
                                                &trading_user,
                                                PrepareTradeCommitRequest {
                                                    prepared_intent_id,
                                                    expected_client_sequence,
                                                    idempotency_key,
                                                    delegated_session_id,
                                                },
                                            )
                                            .await
                                        {
                                            Ok((swap_request, _intent, _validation)) => {
                                                let response = match crate::services::trading_v2_core::TradingV2Orchestrator::new(app_state.clone()) {
                                                    Ok(orchestrator) => match orchestrator
                                                        .swap(&trading_user, swap_request)
                                                        .await
                                                    {
                                                        Ok(data) => {
                                                            UnifiedServerMessage::TradeSubmitted {
                                                                data: map_canonical_trade_submitted_response(data),
                                                                id,
                                                            }
                                                        }
                                                        Err(e) => ws_error_from_app(e, id),
                                                    },
                                                    Err(e) => ws_error_from_app(e, id),
                                                };
                                                response
                                            }
                                            Err(e) => ws_error_from_app(e, id),
                                        };
                                        if let Ok(msg_json) = serde_json::to_string(&response) {
                                            let _ = tx.send(msg_json);
                                        }
                                    });
                                }
                                UnifiedClientMessage::TradeStatus {
                                    order_id,
                                    id,
                                } => {
                                    let trading_user =
                                        match trading_user_from_state(&app_state, &mut state).await
                                        {
                                            Ok(user) => user,
                                            Err(e) => {
                                                let response = ws_error_from_app(e, id);
                                                if let Ok(msg_json) = serde_json::to_string(&response)
                                                {
                                                    let _ = sub_tx.send(msg_json);
                                                }
                                                continue;
                                            }
                                        };
                                    let permit = match trade_command_semaphore
                                        .clone()
                                        .try_acquire_owned()
                                    {
                                        Ok(permit) => permit,
                                        Err(_) => {
                                            let response = UnifiedServerMessage::Error {
                                                message:
                                                    "Too many in-flight trade commands on this connection"
                                                        .to_string(),
                                                code: Some("WS_TRADE_CONCURRENCY_LIMIT".to_string()),
                                                retry_after: Some(1),
                                                id,
                                            };
                                            if let Ok(msg_json) =
                                                serde_json::to_string(&response)
                                            {
                                                let _ = sub_tx.send(msg_json);
                                            }
                                            continue;
                                        }
                                    };
                                    let app_state = app_state.clone();
                                    let tx = sub_tx.clone();
                                    let user_id = state.user_id;
                                    tokio::spawn(async move {
                                        let _permit = permit;
                                        if let Some(rate_limit_msg) = check_ws_command_rate_limit(
                                            &app_state,
                                            user_id,
                                            "GET",
                                            "/api/v2/trade/{order_id}/status",
                                            id,
                                            false,
                                        )
                                        .await
                                        {
                                            if let Ok(msg_json) = serde_json::to_string(&rate_limit_msg) {
                                                let _ = tx.send(msg_json);
                                            }
                                            return;
                                        }
                                        let response = match ws_trade_status(
                                            trading_user,
                                            app_state,
                                            CorrelationId::new(),
                                            order_id,
                                        )
                                        .await
                                        {
                                            Ok(data) => UnifiedServerMessage::TradeStatus {
                                                data: map_trade_status_response(data),
                                                id,
                                            },
                                            Err(e) => ws_error_from_app(e, id),
                                        };

                                        if let Ok(msg_json) = serde_json::to_string(&response) {
                                            let _ = tx.send(msg_json);
                                        }
                                    });
                                }
                                UnifiedClientMessage::TradeSessionCreate { id } => {
                                    let trading_user =
                                        match trading_user_from_state(&app_state, &mut state).await
                                        {
                                            Ok(user) => user,
                                            Err(e) => {
                                                let response = ws_error_from_app(e, id);
                                                if let Ok(msg_json) = serde_json::to_string(&response)
                                                {
                                                    let _ = sub_tx.send(msg_json);
                                                }
                                                continue;
                                            }
                                        };
                                    let permit = match trade_command_semaphore
                                        .clone()
                                        .try_acquire_owned()
                                    {
                                        Ok(permit) => permit,
                                        Err(_) => {
                                            let response = UnifiedServerMessage::Error {
                                                message:
                                                    "Too many in-flight trade commands on this connection"
                                                        .to_string(),
                                                code: Some("WS_TRADE_CONCURRENCY_LIMIT".to_string()),
                                                retry_after: Some(1),
                                                id,
                                            };
                                            if let Ok(msg_json) =
                                                serde_json::to_string(&response)
                                            {
                                                let _ = sub_tx.send(msg_json);
                                            }
                                            continue;
                                        }
                                    };
                                    let app_state = app_state.clone();
                                    let tx = sub_tx.clone();
                                    let user_id = state.user_id;
                                    tokio::spawn(async move {
                                        let _permit = permit;
                                        if let Some(rate_limit_msg) = check_ws_command_rate_limit(
                                            &app_state,
                                            user_id,
                                            "POST",
                                            "/api/v2/trade/session",
                                            id,
                                            true,
                                        )
                                        .await
                                        {
                                            if let Ok(msg_json) = serde_json::to_string(&rate_limit_msg) {
                                                let _ = tx.send(msg_json);
                                            }
                                            return;
                                        }
                                        let hot_path = TradingHotPathService::new(app_state.clone());
                                        let response = match hot_path
                                            .create_session(
                                                &trading_user,
                                                TradingSessionCreateRequest::default(),
                                            )
                                            .await
                                        {
                                            Ok(data) => UnifiedServerMessage::TradeSession {
                                                data: Some(map_trade_session_response(data)),
                                                id,
                                            },
                                            Err(e) => ws_error_from_app(e, id),
                                        };

                                        if let Ok(msg_json) = serde_json::to_string(&response) {
                                            let _ = tx.send(msg_json);
                                        }
                                    });
                                }
                                UnifiedClientMessage::TradeSessionGet { id } => {
                                    let trading_user =
                                        match trading_user_from_state(&app_state, &mut state).await
                                        {
                                            Ok(user) => user,
                                            Err(e) => {
                                                let response = ws_error_from_app(e, id);
                                                if let Ok(msg_json) = serde_json::to_string(&response)
                                                {
                                                    let _ = sub_tx.send(msg_json);
                                                }
                                                continue;
                                            }
                                        };
                                    let permit = match trade_command_semaphore
                                        .clone()
                                        .try_acquire_owned()
                                    {
                                        Ok(permit) => permit,
                                        Err(_) => {
                                            let response = UnifiedServerMessage::Error {
                                                message:
                                                    "Too many in-flight trade commands on this connection"
                                                        .to_string(),
                                                code: Some("WS_TRADE_CONCURRENCY_LIMIT".to_string()),
                                                retry_after: Some(1),
                                                id,
                                            };
                                            if let Ok(msg_json) =
                                                serde_json::to_string(&response)
                                            {
                                                let _ = sub_tx.send(msg_json);
                                            }
                                            continue;
                                        }
                                    };
                                    let app_state = app_state.clone();
                                    let tx = sub_tx.clone();
                                    let user_id = state.user_id;
                                    tokio::spawn(async move {
                                        let _permit = permit;
                                        if let Some(rate_limit_msg) = check_ws_command_rate_limit(
                                            &app_state,
                                            user_id,
                                            "GET",
                                            "/api/v2/trade/session",
                                            id,
                                            false,
                                        )
                                        .await
                                        {
                                            if let Ok(msg_json) = serde_json::to_string(&rate_limit_msg) {
                                                let _ = tx.send(msg_json);
                                            }
                                            return;
                                        }
                                        let hot_path = TradingHotPathService::new(app_state.clone());
                                        let timeout_ms = ws_command_timeout_ms(
                                            "WS_TRADE_SESSION_TIMEOUT_MS",
                                            DEFAULT_WS_TRADE_SESSION_TIMEOUT_MS,
                                        );
                                        let response = match tokio::time::timeout(
                                            Duration::from_millis(timeout_ms),
                                            hot_path.get_active_session(&trading_user),
                                        )
                                        .await
                                        {
                                            Ok(Ok(data)) => UnifiedServerMessage::TradeSession {
                                                data: data.map(map_trade_session_response),
                                                id,
                                            },
                                            Ok(Err(e)) => ws_error_from_app(e, id),
                                            Err(_) => {
                                                tracing::warn!(
                                                    id,
                                                    user_id = ?user_id,
                                                    timeout_ms,
                                                    "WS trade.session.get command timed out"
                                                );
                                                ws_timeout_error(
                                                    "trade.session.get",
                                                    "WS_TRADE_SESSION_TIMEOUT",
                                                    timeout_ms,
                                                    id,
                                                )
                                            }
                                        };

                                        if let Ok(msg_json) = serde_json::to_string(&response) {
                                            let _ = tx.send(msg_json);
                                        }
                                    });
                                }
                                UnifiedClientMessage::TradeSessionRefresh { session_id, id } => {
                                    let trading_user =
                                        match trading_user_from_state(&app_state, &mut state).await
                                        {
                                            Ok(user) => user,
                                            Err(e) => {
                                                let response = ws_error_from_app(e, id);
                                                if let Ok(msg_json) = serde_json::to_string(&response)
                                                {
                                                    let _ = sub_tx.send(msg_json);
                                                }
                                                continue;
                                            }
                                        };
                                    let permit = match trade_command_semaphore
                                        .clone()
                                        .try_acquire_owned()
                                    {
                                        Ok(permit) => permit,
                                        Err(_) => {
                                            let response = UnifiedServerMessage::Error {
                                                message:
                                                    "Too many in-flight trade commands on this connection"
                                                        .to_string(),
                                                code: Some("WS_TRADE_CONCURRENCY_LIMIT".to_string()),
                                                retry_after: Some(1),
                                                id,
                                            };
                                            if let Ok(msg_json) =
                                                serde_json::to_string(&response)
                                            {
                                                let _ = sub_tx.send(msg_json);
                                            }
                                            continue;
                                        }
                                    };
                                    let app_state = app_state.clone();
                                    let tx = sub_tx.clone();
                                    let user_id = state.user_id;
                                    tokio::spawn(async move {
                                        let _permit = permit;
                                        if let Some(rate_limit_msg) = check_ws_command_rate_limit(
                                            &app_state,
                                            user_id,
                                            "POST",
                                            "/api/v2/trade/session/refresh",
                                            id,
                                            true,
                                        )
                                        .await
                                        {
                                            if let Ok(msg_json) = serde_json::to_string(&rate_limit_msg) {
                                                let _ = tx.send(msg_json);
                                            }
                                            return;
                                        }
                                        let hot_path = TradingHotPathService::new(app_state.clone());
                                        let response = match hot_path
                                            .refresh_session(
                                                &trading_user,
                                                TradingSessionRefreshRequest { session_id },
                                            )
                                            .await
                                        {
                                            Ok(data) => UnifiedServerMessage::TradeSession {
                                                data: Some(map_trade_session_response(data)),
                                                id,
                                            },
                                            Err(e) => ws_error_from_app(e, id),
                                        };

                                        if let Ok(msg_json) = serde_json::to_string(&response) {
                                            let _ = tx.send(msg_json);
                                        }
                                    });
                                }
                                UnifiedClientMessage::TradeSessionRevoke { session_id, id } => {
                                    let trading_user =
                                        match trading_user_from_state(&app_state, &mut state).await
                                        {
                                            Ok(user) => user,
                                            Err(e) => {
                                                let response = ws_error_from_app(e, id);
                                                if let Ok(msg_json) = serde_json::to_string(&response)
                                                {
                                                    let _ = sub_tx.send(msg_json);
                                                }
                                                continue;
                                            }
                                        };
                                    let permit = match trade_command_semaphore
                                        .clone()
                                        .try_acquire_owned()
                                    {
                                        Ok(permit) => permit,
                                        Err(_) => {
                                            let response = UnifiedServerMessage::Error {
                                                message:
                                                    "Too many in-flight trade commands on this connection"
                                                        .to_string(),
                                                code: Some("WS_TRADE_CONCURRENCY_LIMIT".to_string()),
                                                retry_after: Some(1),
                                                id,
                                            };
                                            if let Ok(msg_json) =
                                                serde_json::to_string(&response)
                                            {
                                                let _ = sub_tx.send(msg_json);
                                            }
                                            continue;
                                        }
                                    };
                                    let app_state = app_state.clone();
                                    let tx = sub_tx.clone();
                                    let user_id = state.user_id;
                                    tokio::spawn(async move {
                                        let _permit = permit;
                                        if let Some(rate_limit_msg) = check_ws_command_rate_limit(
                                            &app_state,
                                            user_id,
                                            "DELETE",
                                            "/api/v2/trade/session",
                                            id,
                                            true,
                                        )
                                        .await
                                        {
                                            if let Ok(msg_json) = serde_json::to_string(&rate_limit_msg) {
                                                let _ = tx.send(msg_json);
                                            }
                                            return;
                                        }
                                        let hot_path = TradingHotPathService::new(app_state.clone());
                                        let session_id_for_response = if let Some(session_id) = session_id.clone() {
                                            session_id
                                        } else {
                                            match hot_path.get_active_session(&trading_user).await {
                                                Ok(Some(session)) => session.session_id,
                                                Ok(None) => {
                                                    let response = ws_error_from_app(
                                                        AppError::NotFound(
                                                            "Active hot trading session not found"
                                                                .to_string(),
                                                        ),
                                                        id,
                                                    );
                                                    if let Ok(msg_json) =
                                                        serde_json::to_string(&response)
                                                    {
                                                        let _ = tx.send(msg_json);
                                                    }
                                                    return;
                                                }
                                                Err(e) => {
                                                    let response = ws_error_from_app(e, id);
                                                    if let Ok(msg_json) =
                                                        serde_json::to_string(&response)
                                                    {
                                                        let _ = tx.send(msg_json);
                                                    }
                                                    return;
                                                }
                                            }
                                        };
                                        let response = match hot_path
                                            .revoke_session(&trading_user, session_id)
                                            .await
                                        {
                                            Ok(()) => UnifiedServerMessage::TradeSessionRevoked {
                                                session_id: session_id_for_response,
                                                id,
                                            },
                                            Err(e) => ws_error_from_app(e, id),
                                        };

                                        if let Ok(msg_json) = serde_json::to_string(&response) {
                                            let _ = tx.send(msg_json);
                                        }
                                    });
                                }
                            }
                        } else {
                            if let Some(response) = removed_ws_method_error(&text) {
                                if let Ok(msg_json) = serde_json::to_string(&response) {
                                    let _ = sender.send(Message::Text(msg_json.into())).await;
                                    chart_metrics.record_websocket_message_sent();
                                }
                                continue;
                            }

                            // Legacy ping support
                            if text == "ping" || text.contains("\"type\":\"ping\"") {
                                let pong = UnifiedServerMessage::Pong { id: None };
                                if let Ok(msg_json) = serde_json::to_string(&pong) {
                                    let _ = sender.send(Message::Text(msg_json.into())).await;
                                    chart_metrics.record_websocket_message_sent();
                                }
                            } else {
                                let (_, id) = extract_ws_method_and_id(&text);
                                let error = UnifiedServerMessage::Error {
                                    message: "Invalid WebSocket message format".to_string(),
                                    code: Some("INVALID_WS_MESSAGE".to_string()),
                                    retry_after: None,
                                    id,
                                };
                                if let Ok(msg_json) = serde_json::to_string(&error) {
                                    let _ = sender.send(Message::Text(msg_json.into())).await;
                                    chart_metrics.record_websocket_message_sent();
                                }
                            }
                        }
                    }
                    Some(Ok(Message::Pong(_))) => {
                        state.record_activity();
                        tracing::trace!("Received protocol pong from unified WebSocket client");
                    }
                    Some(Ok(Message::Close(_))) => {
                        tracing::debug!("Unified WebSocket closed by client");
                        break;
                    }
                    Some(Err(e)) => {
                        tracing::warn!(error = %e, "Unified WebSocket receive error");
                        break;
                    }
                    None => break,
                    _ => {}
                }
            }

            // Handle subscription updates from background tasks
            update = sub_rx.recv() => {
                if let Some(update) = update {
                    if sender.send(Message::Text(update.into())).await.is_err() {
                        break;
                    }
                    chart_metrics.record_websocket_message_sent();
                }
            }

            // Handle user notification events from DistributedWebSocketManager
            notification_event = notification_event_rx.recv() => {
                if let Some((event_user_id, ws_message)) = notification_event {
                    // Only send if authenticated and subscribed to notifications
                    if state.user_id != Some(event_user_id) {
                        continue;
                    }
                    if !state.subscriptions.contains("notifications") {
                        continue;
                    }

                    // Convert WebSocketMessage to UnifiedServerMessage
                    let unified_msg = match ws_message {
                        WebSocketMessage::UserNotification {
                            notification_type,
                            payload,
                        } => UnifiedServerMessage::Notification {
                            notification_type,
                            payload,
                        },
                        _ => {
                            tracing::debug!(
                                user_id = %event_user_id,
                                "Ignoring non-notification message on notifications channel"
                            );
                            continue;
                        }
                    };

                    if let Ok(msg_json) = serde_json::to_string(&unified_msg) {
                        if sender.send(Message::Text(msg_json.into())).await.is_err() {
                            break;
                        }
                        chart_metrics.record_websocket_message_sent();
                    }
                }
            }

            // Send ping and check for timeout
            _ = ping_interval.tick() => {
                // Check if client has been unresponsive for too long
                if state.is_timed_out(pong_timeout) {
                    tracing::warn!(
                        elapsed_secs = state.last_activity.elapsed().as_secs(),
                        timeout_secs = WS_PONG_TIMEOUT_SECS,
                        "Unified WebSocket client unresponsive, disconnecting"
                    );
                    let _ = sender.send(Message::Close(Some(axum::extract::ws::CloseFrame {
                        code: 1000,
                        reason: "Connection timeout - no response to ping".into(),
                    }))).await;
                    break;
                }

                // Send ping
                let ping = UnifiedServerMessage::Pong { id: None }; // Server ping
                if let Ok(msg_json) = serde_json::to_string(&ping) {
                    if sender.send(Message::Text(msg_json.into())).await.is_err() {
                        break;
                    }
                    chart_metrics.record_websocket_message_sent();
                }
            }
        }
    }

    // Clean up subscription tasks
    for (_, handle) in ohlc_subscriptions {
        handle.abort();
    }
    for (_, handle) in trade_subscriptions {
        handle.abort();
    }
    for (_, handle) in token_details_subscriptions {
        handle.abort();
    }
    for (_, handle) in stream_subscriptions {
        handle.abort();
    }
    for (_, handle) in user_subscriptions {
        handle.abort();
    }
    for (_, handle) in sol_price_subscriptions {
        handle.abort();
    }
    Ok(())
}

/// Handle subscribe request
#[allow(clippy::too_many_arguments)]
async fn handle_subscribe(
    state: &mut ConnectionState,
    channels: &[String],
    resume_after: Option<&HashMap<String, u64>>,
    trading_cache: &Arc<TradingCache>,
    sub_tx: &BoundedQueue<String>,
    ohlc_subscriptions: &mut Vec<(String, tokio::task::JoinHandle<()>)>,
    trade_subscriptions: &mut Vec<(String, tokio::task::JoinHandle<()>)>,
    token_details_subscriptions: &mut Vec<(String, tokio::task::JoinHandle<()>)>,
    _stream_subscriptions: &mut [(String, tokio::task::JoinHandle<()>)],
    user_subscriptions: &mut Vec<(String, tokio::task::JoinHandle<()>)>,
    sol_price_subscriptions: &mut Vec<(String, tokio::task::JoinHandle<()>)>,
    app_state: &AppState,
    sender: &mut futures::stream::SplitSink<axum::extract::ws::WebSocket, Message>,
    chart_metrics: &Arc<ChartMetrics>,
    subscribe_id: Option<i64>,
) -> anyhow::Result<Vec<String>> {
    let mut subscribed = Vec::new();
    let external_live_mode = external_live_mode();

    for channel in channels {
        // Check subscription limit
        if state.subscriptions.len() >= WS_MAX_SUBSCRIPTIONS {
            return Err(anyhow::anyhow!(
                "Maximum subscription limit ({WS_MAX_SUBSCRIPTIONS}) reached"
            ));
        }

        // Already subscribed
        if state.subscriptions.contains(channel) {
            subscribed.push(channel.clone());
            continue;
        }

        // Parse channel type
        let channel_type = match ChannelType::parse(channel) {
            Some(ct) => ct,
            None => {
                return Err(anyhow::anyhow!("Invalid channel format: {channel}"));
            }
        };

        validate_channel_subscription_access(state, &channel_type, channel)?;

        // Create subscription based on channel type
        match channel_type {
            ChannelType::Ohlc { token, interval_ms } => {
                let market_profile = resolve_token_market_profile(app_state, &token).await;
                let router = ChartRouter::from_state(app_state);
                let candle_data = match router
                    .get_history(ChartHistoryRequestV2 {
                        token_mint: token.clone(),
                        interval_label: chart_interval_label_for_subscription(interval_ms),
                        interval_ms,
                        from: None,
                        to: None,
                        limit: OHLC_SNAPSHOT_LIMIT as i64,
                    })
                    .await
                {
                    Ok(history) => history
                        .candles
                        .into_iter()
                        .map(|c| OhlcCandleData {
                            bucket_ts: c.time,
                            open: c.open.clone(),
                            high: c.high.clone(),
                            low: c.low.clone(),
                            close: c.close.clone(),
                            volume: c.volume.clone(),
                            vwap: c.close,
                            optimistic: None,
                        })
                        .collect::<Vec<_>>(),
                    Err(error) => {
                        tracing::warn!(
                            token_mint = %token,
                            interval_ms,
                            error = %error,
                            "Failed to resolve OHLC snapshot through chart router"
                        );
                        Vec::new()
                    }
                };
                let rolling_change = compute_rolling_change_from_ohlc_candles(
                    &candle_data,
                    ROLLING_CHANGE_BASIS_SUBSCRIPTION_WINDOW,
                );
                let retained_candles = Arc::new(Mutex::new(candle_data.clone()));

                let snapshot = UnifiedServerMessage::OhlcSnapshot {
                    channel: channel.clone(),
                    candles: candle_data,
                    rolling_change,
                };

                let channel_clone = channel.clone();
                let retained_candles_for_live = Arc::clone(&retained_candles);
                let tx = sub_tx.clone();
                let router_for_live = router.clone();
                let token_for_live = token.clone();
                let is_external_spl = market_profile.market_mode == "external_spl";

                let handle = if is_external_spl
                    && matches!(external_live_mode, ExternalLiveMode::Datastream)
                {
                    let mut subscription = match trading_cache
                        .subscribe_external_live_current_ohlc(&token, interval_ms)
                        .await
                    {
                        Ok(subscription) => subscription,
                        Err(error) => {
                            graph_realtime_metrics().record_ws_ohlc_subscribe_fail();
                            tracing::warn!(
                                token_mint = %token,
                                interval_ms,
                                channel = %channel,
                                error = %error,
                                "Failed to attach external live OHLC subscription"
                            );
                            return Err(anyhow::anyhow!(
                                "Failed to attach external live OHLC subscription for {channel}"
                            ));
                        }
                    };
                    let trading_cache = trading_cache.clone();
                    let lease_id = Uuid::new_v4().to_string();
                    let interval_label_for_live =
                        chart_interval_label_for_subscription(interval_ms);
                    tokio::spawn(async move {
                        let mut last_emitted_candle: Option<OhlcCandleData> = None;
                        if let Err(error) = register_external_feed_lease(
                            &trading_cache,
                            EXTERNAL_FEED_KIND_PRIMARY,
                            &token_for_live,
                            &lease_id,
                        )
                        .await
                        {
                            tracing::warn!(
                                token_mint = %token_for_live,
                                interval_ms,
                                error = %error,
                                "Failed to register external primary feed lease for OHLC subscription"
                            );
                        }
                        let mut lease_interval = tokio::time::interval(Duration::from_secs(
                            EXTERNAL_FEED_LEASE_REFRESH_SECS,
                        ));

                        loop {
                            tokio::select! {
                                _ = lease_interval.tick() => {
                                    if let Err(error) = register_external_feed_lease(
                                        &trading_cache,
                                        EXTERNAL_FEED_KIND_PRIMARY,
                                        &token_for_live,
                                        &lease_id,
                                    )
                                    .await {
                                        tracing::warn!(
                                            token_mint = %token_for_live,
                                            interval_ms,
                                            error = %error,
                                            "Failed to renew external primary feed lease for OHLC subscription"
                                        );
                                    }
                                }
                                payload = subscription.recv() => {
                                    let Some(payload) = payload else {
                                        break;
                                    };
                                    let Ok(candle) = serde_json::from_str::<CachedOhlcCandle>(&payload) else {
                                        continue;
                                    };

                                    let candle_data = OhlcCandleData {
                                        bucket_ts: candle.bucket_ts,
                                        open: candle.open,
                                        high: candle.high,
                                        low: candle.low,
                                        close: candle.close,
                                        volume: candle.volume,
                                        vwap: candle.vwap,
                                        optimistic: None,
                                    };
                                    match classify_external_live_ohlc_update(
                                        last_emitted_candle.as_ref(),
                                        &candle_data,
                                    ) {
                                        ExternalLiveOhlcDecision::DropStaleBucket => {
                                            tracing::debug!(
                                                token_mint = %token_for_live,
                                                interval_ms,
                                                dropped_bucket_ts = candle_data.bucket_ts,
                                                last_emitted_bucket_ts = last_emitted_candle
                                                    .as_ref()
                                                    .map(|candle| candle.bucket_ts),
                                                "Dropping stale external live OHLC update"
                                            );
                                            continue;
                                        }
                                        ExternalLiveOhlcDecision::DropUnchangedBucket => {
                                            tracing::debug!(
                                                token_mint = %token_for_live,
                                                interval_ms,
                                                bucket_ts = candle_data.bucket_ts,
                                                "Suppressing unchanged external live OHLC update"
                                            );
                                            continue;
                                        }
                                        ExternalLiveOhlcDecision::Emit => {}
                                    }
                                    let rolling_change = {
                                        let last_bucket_ts = {
                                            let retained = retained_candles_for_live.lock().await;
                                            retained.last().map(|existing| existing.bucket_ts)
                                        };
                                        if last_bucket_ts.is_some_and(|last_bucket_ts| {
                                            candle_data.bucket_ts > last_bucket_ts
                                        }) {
                                            match router_for_live
                                                .get_history(ChartHistoryRequestV2 {
                                                    token_mint: token_for_live.clone(),
                                                    interval_label: interval_label_for_live.clone(),
                                                    interval_ms,
                                                    from: None,
                                                    to: None,
                                                    limit: OHLC_SNAPSHOT_LIMIT as i64,
                                                })
                                                .await
                                            {
                                                Ok(history) => {
                                                    let refreshed = history
                                                        .candles
                                                        .into_iter()
                                                        .map(|c| OhlcCandleData {
                                                            bucket_ts: c.time,
                                                            open: c.open.clone(),
                                                            high: c.high.clone(),
                                                            low: c.low.clone(),
                                                            close: c.close.clone(),
                                                            volume: c.volume.clone(),
                                                            vwap: c.close,
                                                            optimistic: None,
                                                        })
                                                        .collect::<Vec<_>>();
                                                    let mut retained =
                                                        retained_candles_for_live.lock().await;
                                                    *retained = refreshed;
                                                }
                                                Err(error) => {
                                                    tracing::warn!(
                                                        token_mint = %token_for_live,
                                                        interval_ms,
                                                        bucket_ts = candle_data.bucket_ts,
                                                        error = %error,
                                                        "Failed to refresh external OHLC retained window on bucket rollover"
                                                    );
                                                    continue;
                                                }
                                            }
                                        }

                                        let mut retained = retained_candles_for_live.lock().await;
                                        upsert_retained_ohlc_candle(
                                            &mut retained,
                                            candle_data.clone(),
                                            OHLC_SNAPSHOT_LIMIT,
                                        );
                                        compute_rolling_change_from_ohlc_candles(
                                            &retained,
                                            ROLLING_CHANGE_BASIS_SUBSCRIPTION_WINDOW,
                                        )
                                    };
                                    let update = UnifiedServerMessage::Ohlc {
                                        channel: channel_clone.clone(),
                                        data: candle_data.clone(),
                                        rolling_change,
                                    };

                                    if let Ok(msg_json) = serde_json::to_string(&update) {
                                        if tx.send(msg_json).is_err() {
                                            break;
                                        }
                                    }
                                    last_emitted_candle = Some(candle_data);
                                }
                            }
                        }
                    })
                } else if is_external_spl {
                    let channel_clone = channel.clone();
                    let tx = sub_tx.clone();
                    let interval_label_for_live =
                        chart_interval_label_for_subscription(interval_ms);
                    let poll_interval = external_rest_poll_interval();
                    tokio::spawn(async move {
                        let mut interval = tokio::time::interval(poll_interval);
                        interval.tick().await;
                        loop {
                            interval.tick().await;
                            let history = match router_for_live
                                .get_history(ChartHistoryRequestV2 {
                                    token_mint: token_for_live.clone(),
                                    interval_label: interval_label_for_live.clone(),
                                    interval_ms,
                                    from: None,
                                    to: None,
                                    limit: OHLC_SNAPSHOT_LIMIT as i64,
                                })
                                .await
                            {
                                Ok(history) => history,
                                Err(error) => {
                                    tracing::warn!(
                                        token_mint = %token_for_live,
                                        interval_ms,
                                        error = %error,
                                        "Failed to poll external OHLC history from tracker HTTP"
                                    );
                                    continue;
                                }
                            };

                            let refreshed = history
                                .candles
                                .into_iter()
                                .map(|c| OhlcCandleData {
                                    bucket_ts: c.time,
                                    open: c.open.clone(),
                                    high: c.high.clone(),
                                    low: c.low.clone(),
                                    close: c.close.clone(),
                                    volume: c.volume.clone(),
                                    vwap: c.close,
                                    optimistic: None,
                                })
                                .collect::<Vec<_>>();

                            let Some(latest_candle) = refreshed.last().cloned() else {
                                continue;
                            };

                            let should_send = {
                                let retained = retained_candles_for_live.lock().await;
                                match retained.last() {
                                    Some(previous) => {
                                        retained.len() != refreshed.len()
                                            || ohlc_candle_changed(previous, &latest_candle)
                                    }
                                    None => true,
                                }
                            };

                            if !should_send {
                                continue;
                            }

                            let rolling_change = compute_rolling_change_from_ohlc_candles(
                                &refreshed,
                                ROLLING_CHANGE_BASIS_SUBSCRIPTION_WINDOW,
                            );
                            {
                                let mut retained = retained_candles_for_live.lock().await;
                                *retained = refreshed;
                            }

                            let update = UnifiedServerMessage::Ohlc {
                                channel: channel_clone.clone(),
                                data: latest_candle,
                                rolling_change,
                            };

                            if let Ok(msg_json) = serde_json::to_string(&update) {
                                if tx.send(msg_json).is_err() {
                                    break;
                                }
                            }
                        }
                    })
                } else {
                    let mut subscription =
                        match trading_cache.subscribe_ohlc(&token, interval_ms).await {
                            Ok(subscription) => subscription,
                            Err(error) => {
                                graph_realtime_metrics().record_ws_ohlc_subscribe_fail();
                                tracing::warn!(
                                    token_mint = %token,
                                    interval_ms,
                                    channel = %channel,
                                    error = %error,
                                    "Failed to attach live OHLC subscription"
                                );
                                return Err(anyhow::anyhow!(
                                    "Failed to attach live OHLC subscription for {channel}"
                                ));
                            }
                        };
                    tokio::spawn(async move {
                        while let Some(payload) = subscription.recv().await {
                            let candle = match serde_json::from_str::<CachedOhlcCandle>(&payload) {
                                Ok(candle) => candle,
                                Err(_) => continue,
                            };

                            let candle_data = OhlcCandleData {
                                bucket_ts: candle.bucket_ts,
                                open: candle.open,
                                high: candle.high,
                                low: candle.low,
                                close: candle.close,
                                volume: candle.volume,
                                vwap: candle.vwap,
                                optimistic: None,
                            };
                            let rolling_change = {
                                let mut retained = retained_candles_for_live.lock().await;
                                upsert_retained_ohlc_candle(
                                    &mut retained,
                                    candle_data.clone(),
                                    OHLC_SNAPSHOT_LIMIT,
                                );
                                compute_rolling_change_from_ohlc_candles(
                                    &retained,
                                    ROLLING_CHANGE_BASIS_SUBSCRIPTION_WINDOW,
                                )
                            };
                            let update = UnifiedServerMessage::Ohlc {
                                channel: channel_clone.clone(),
                                data: candle_data,
                                rolling_change,
                            };

                            if let Ok(msg_json) = serde_json::to_string(&update) {
                                if tx.send(msg_json).is_err() {
                                    break;
                                }
                            }
                        }
                    })
                };

                ohlc_subscriptions.push((channel.clone(), handle));
                send_ws_message(sender, chart_metrics, &snapshot).await?;
            }
            ChannelType::SolUsdPrice => {
                // Match the SOL price refresh cadence in Redis (see JobScheduler::start_sol_price_refresh)
                let refresh_interval = Duration::from_secs(30);

                // Send initial snapshot immediately
                let price_usd = crate::services::sol_price::get_sol_price_usd(
                    app_state.cache_client.as_deref(),
                    "ws_sol_usd_price",
                )
                .await;
                let price_sol = if price_usd.is_finite() && price_usd > 0.0 {
                    1.0 / price_usd
                } else {
                    0.0
                };
                let snapshot = UnifiedServerMessage::SolUsdPrice {
                    channel: channel.clone(),
                    price_usd,
                    price_sol,
                    ts: chrono::Utc::now().timestamp_millis(),
                };
                send_ws_message(sender, chart_metrics, &snapshot).await?;

                // Periodic updates
                let channel_clone = channel.clone();
                let tx = sub_tx.clone();
                let cache_client = app_state.cache_client.clone();
                let handle = tokio::spawn(async move {
                    let mut interval = tokio::time::interval(refresh_interval);
                    loop {
                        interval.tick().await;
                        let price_usd = crate::services::sol_price::get_sol_price_usd(
                            cache_client.as_deref(),
                            "ws_sol_usd_price",
                        )
                        .await;
                        let price_sol = if price_usd.is_finite() && price_usd > 0.0 {
                            1.0 / price_usd
                        } else {
                            0.0
                        };
                        let update = UnifiedServerMessage::SolUsdPrice {
                            channel: channel_clone.clone(),
                            price_usd,
                            price_sol,
                            ts: chrono::Utc::now().timestamp_millis(),
                        };
                        if let Ok(msg_json) = serde_json::to_string(&update) {
                            if tx.send(msg_json).is_err() {
                                break;
                            }
                        }
                    }
                });

                sol_price_subscriptions.push((channel.clone(), handle));
            }
            ChannelType::Trades { token } => {
                let market_profile = resolve_token_market_profile(app_state, &token).await;
                // Send initial snapshot
                let trade_data: Vec<UnifiedTradeData> = if market_profile.market_mode
                    == "external_spl"
                    && matches!(external_live_mode, ExternalLiveMode::RestPoll)
                {
                    let http_client = Client::builder()
                        .timeout(Duration::from_secs(4))
                        .build()
                        .map_err(|error| anyhow::anyhow!("HTTP client error: {error}"))?;
                    fetch_external_trades_snapshot(&http_client, &token)
                        .await
                        .unwrap_or_default()
                } else if market_profile.market_mode == "external_spl" {
                    trading_cache
                        .get_recent_trades(&token, 50)
                        .await
                        .unwrap_or_default()
                        .into_iter()
                        .map(unified_trade_from_cached)
                        .collect()
                } else {
                    trading_cache
                        .get_recent_trades(&token, 50)
                        .await
                        .unwrap_or_default()
                        .into_iter()
                        .map(unified_trade_from_cached)
                        .collect()
                };

                let snapshot = UnifiedServerMessage::TradesSnapshot {
                    channel: channel.clone(),
                    trades: trade_data.clone(),
                };

                if let Ok(msg_json) = serde_json::to_string(&snapshot) {
                    let _ = sender.send(Message::Text(msg_json.into())).await;
                    chart_metrics.record_websocket_message_sent();
                }

                if market_profile.market_mode == "external_spl"
                    && matches!(external_live_mode, ExternalLiveMode::Datastream)
                {
                    let channel_clone = channel.clone();
                    let tx = sub_tx.clone();
                    let trading_cache = trading_cache.clone();
                    let lease_id = Uuid::new_v4().to_string();

                    let handle = tokio::spawn(async move {
                        if let Err(error) = register_external_feed_lease(
                            &trading_cache,
                            EXTERNAL_FEED_KIND_TX,
                            &token,
                            &lease_id,
                        )
                        .await
                        {
                            tracing::warn!(
                                token_mint = %token,
                                error = %error,
                                "Failed to register external tx feed lease for trades subscription"
                            );
                        }
                        let mut lease_interval = tokio::time::interval(Duration::from_secs(
                            EXTERNAL_FEED_LEASE_REFRESH_SECS,
                        ));
                        let mut subscription = match trading_cache.trades.subscribe(&token).await {
                            Ok(pubsub) => pubsub,
                            Err(error) => {
                                tracing::warn!(
                                    token_mint = %token,
                                    error = %error,
                                    "Failed to subscribe to external trade pubsub"
                                );
                                return;
                            }
                        };
                        let mut stream = subscription.on_message();
                        loop {
                            tokio::select! {
                                _ = lease_interval.tick() => {
                                    if let Err(error) = register_external_feed_lease(
                                        &trading_cache,
                                        EXTERNAL_FEED_KIND_TX,
                                        &token,
                                        &lease_id,
                                    ).await {
                                        tracing::warn!(
                                            token_mint = %token,
                                            error = %error,
                                            "Failed to renew external tx feed lease for trades subscription"
                                        );
                                    }
                                }
                                maybe_msg = stream.next() => {
                                    let Some(msg) = maybe_msg else {
                                        break;
                                    };
                                    let payload: String = msg.get_payload().unwrap_or_default();
                                    let Ok(trade) = serde_json::from_str::<CachedTrade>(&payload) else {
                                        continue;
                                    };
                                    let update = UnifiedServerMessage::Trade {
                                        channel: channel_clone.clone(),
                                        data: unified_trade_from_cached(trade),
                                    };

                                    if let Ok(msg_json) = serde_json::to_string(&update) {
                                        if tx.send(msg_json).is_err() {
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    });

                    trade_subscriptions.push((channel.clone(), handle));
                } else if market_profile.market_mode == "external_spl" {
                    let channel_clone = channel.clone();
                    let tx = sub_tx.clone();
                    let token_for_live = token.clone();
                    let poll_interval = external_rest_poll_interval();
                    let http_client = Client::builder()
                        .timeout(Duration::from_secs(4))
                        .build()
                        .map_err(|error| anyhow::anyhow!("HTTP client error: {error}"))?;
                    let mut seen_hashes = trade_data
                        .iter()
                        .map(|trade| trade.transaction_hash.clone())
                        .collect::<HashSet<_>>();

                    let handle = tokio::spawn(async move {
                        let mut interval = tokio::time::interval(poll_interval);
                        interval.tick().await;
                        loop {
                            interval.tick().await;
                            let refreshed =
                                match fetch_external_trades_snapshot(&http_client, &token_for_live)
                                    .await
                                {
                                    Ok(trades) => trades,
                                    Err(error) => {
                                        tracing::warn!(
                                            token_mint = %token_for_live,
                                            error = %error,
                                            "Failed to poll external trades from tracker HTTP"
                                        );
                                        continue;
                                    }
                                };

                            let mut pending_updates = refreshed
                                .into_iter()
                                .filter(|trade| !seen_hashes.contains(&trade.transaction_hash))
                                .collect::<Vec<_>>();
                            pending_updates.sort_by_key(|trade| trade.timestamp);

                            for trade in pending_updates {
                                seen_hashes.insert(trade.transaction_hash.clone());
                                let update = UnifiedServerMessage::Trade {
                                    channel: channel_clone.clone(),
                                    data: trade,
                                };

                                if let Ok(msg_json) = serde_json::to_string(&update) {
                                    if tx.send(msg_json).is_err() {
                                        return;
                                    }
                                }
                            }
                        }
                    });

                    trade_subscriptions.push((channel.clone(), handle));
                } else {
                    // Subscribe to real-time updates
                    let sub_result = trading_cache.trades.subscribe(&token).await;
                    if let Ok(mut pubsub) = sub_result {
                        let channel_clone = channel.clone();
                        let tx = sub_tx.clone();

                        let handle = tokio::spawn(async move {
                            let mut stream = pubsub.on_message();
                            while let Some(msg) = stream.next().await {
                                let payload: String = msg.get_payload().unwrap_or_default();
                                if let Ok(trade) = serde_json::from_str::<CachedTrade>(&payload) {
                                    let update = UnifiedServerMessage::Trade {
                                        channel: channel_clone.clone(),
                                        data: unified_trade_from_cached(trade),
                                    };

                                    if let Ok(msg_json) = serde_json::to_string(&update) {
                                        if tx.send(msg_json).is_err() {
                                            break;
                                        }
                                    }
                                }
                            }
                        });

                        trade_subscriptions.push((channel.clone(), handle));
                    }
                }
            }
            ChannelType::Token { token } => {
                let market_profile = resolve_token_market_profile(app_state, &token).await;
                let snapshot_data =
                    match build_token_channel_snapshot_from_db(app_state, &token).await {
                        Ok(snapshot) => snapshot,
                        Err(error) => {
                            tracing::warn!(
                                token_mint = %token,
                                error = %error,
                                snapshot_source = "tracker_or_db_snapshot",
                                "Failed to build token channel snapshot"
                            );
                            None
                        }
                    };

                // Send snapshot if available
                if let Some(data) = snapshot_data.clone() {
                    let snapshot = UnifiedServerMessage::TokenDetailsSnapshot {
                        channel: channel.clone(),
                        data,
                    };
                    if let Ok(msg_json) = serde_json::to_string(&snapshot) {
                        let _ = sender.send(Message::Text(msg_json.into())).await;
                        chart_metrics.record_websocket_message_sent();
                    }
                }

                if market_profile.market_mode == "external_spl"
                    && matches!(external_live_mode, ExternalLiveMode::Datastream)
                {
                    let channel_clone = channel.clone();
                    let tx = sub_tx.clone();
                    let mut subscription = match trading_cache.subscribe_token_details(&token).await
                    {
                        Ok(subscription) => subscription,
                        Err(error) => {
                            tracing::warn!(
                                token_mint = %token,
                                error = %error,
                                "Failed to attach external token details subscription"
                            );
                            return Err(anyhow::anyhow!(
                                "Failed to attach external token details subscription for {channel}"
                            ));
                        }
                    };
                    let trading_cache = trading_cache.clone();
                    let lease_id = Uuid::new_v4().to_string();

                    let handle = tokio::spawn(async move {
                        if let Err(error) = register_external_feed_lease(
                            &trading_cache,
                            EXTERNAL_FEED_KIND_PRIMARY,
                            &token,
                            &lease_id,
                        )
                        .await
                        {
                            tracing::warn!(
                                token_mint = %token,
                                error = %error,
                                "Failed to register external primary feed lease for token subscription"
                            );
                        }
                        let mut lease_interval = tokio::time::interval(Duration::from_secs(
                            EXTERNAL_FEED_LEASE_REFRESH_SECS,
                        ));
                        loop {
                            tokio::select! {
                                _ = lease_interval.tick() => {
                                    if let Err(error) = register_external_feed_lease(
                                        &trading_cache,
                                        EXTERNAL_FEED_KIND_PRIMARY,
                                        &token,
                                        &lease_id,
                                    )
                                    .await {
                                        tracing::warn!(
                                            token_mint = %token,
                                            error = %error,
                                            "Failed to renew external primary feed lease for token subscription"
                                        );
                                    }
                                }
                                payload = subscription.recv() => {
                                    let Some(payload) = payload else {
                                        break;
                                    };
                                    let Ok(details) = serde_json::from_str::<CachedTokenDetails>(&payload) else {
                                        continue;
                                    };
                                    let update = UnifiedServerMessage::TokenDetails {
                                        channel: channel_clone.clone(),
                                        data: token_details_data_from_cached(&details, None),
                                    };

                                    if let Ok(msg_json) = serde_json::to_string(&update) {
                                        if tx.send(msg_json).is_err() {
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    });

                    token_details_subscriptions.push((channel.clone(), handle));
                } else if market_profile.market_mode == "external_spl" {
                    let channel_clone = channel.clone();
                    let tx = sub_tx.clone();
                    let app_state = app_state.clone();
                    let token_for_live = token.clone();
                    let poll_interval = external_rest_poll_interval();
                    let mut previous = snapshot_data;

                    let handle = tokio::spawn(async move {
                        let mut interval = tokio::time::interval(poll_interval);
                        interval.tick().await;
                        loop {
                            interval.tick().await;
                            let snapshot = match build_token_channel_snapshot_from_db(
                                &app_state,
                                &token_for_live,
                            )
                            .await
                            {
                                Ok(snapshot) => snapshot,
                                Err(error) => {
                                    tracing::warn!(
                                        token_mint = %token_for_live,
                                        error = %error,
                                        "Failed to poll external token details from tracker HTTP"
                                    );
                                    continue;
                                }
                            };

                            let Some(next) = snapshot else {
                                continue;
                            };
                            let changed = previous
                                .as_ref()
                                .map(|prev| token_details_changed(prev, &next))
                                .unwrap_or(true);
                            if !changed {
                                continue;
                            }
                            previous = Some(next.clone());

                            let update = UnifiedServerMessage::TokenDetails {
                                channel: channel_clone.clone(),
                                data: next,
                            };

                            if let Ok(msg_json) = serde_json::to_string(&update) {
                                if tx.send(msg_json).is_err() {
                                    break;
                                }
                            }
                        }
                    });

                    token_details_subscriptions.push((channel.clone(), handle));
                } else {
                    // Subscribe to real-time updates via dispatcher
                    let sub_result = trading_cache.subscribe_token_details(&token).await;
                    if let Ok(mut subscription) = sub_result {
                        let channel_clone = channel.clone();
                        let tx = sub_tx.clone();

                        let handle = tokio::spawn(async move {
                            while let Some(payload) = subscription.recv().await {
                                if let Ok(details) =
                                    serde_json::from_str::<CachedTokenDetails>(&payload)
                                {
                                    let update = UnifiedServerMessage::TokenDetails {
                                        channel: channel_clone.clone(),
                                        data: token_details_data_from_cached(&details, None),
                                    };

                                    if let Ok(msg_json) = serde_json::to_string(&update) {
                                        if tx.send(msg_json).is_err() {
                                            break;
                                        }
                                    }
                                } else {
                                    tracing::warn!(
                                        channel = %channel_clone,
                                        "Received malformed token details payload from Redis pubsub"
                                    );
                                }
                            }
                        });

                        token_details_subscriptions.push((channel.clone(), handle));
                    }
                }
            }
            ChannelType::Notifications => {
                // Notifications handled via distributed WebSocket manager
                // For now, just acknowledge the subscription
                // TODO: Integrate with DistributedWebSocketManager
            }
            ChannelType::UserBalance { user_id } => {
                let authenticated_user = authenticated_user_from_ws(app_state, state.user_id)
                    .await
                    .map_err(|e| anyhow::anyhow!(e.to_string()))?;
                let wallet_address =
                    preferred_balance_wallet_address(&authenticated_user).to_string();
                match get_cached_or_build_user_balance_snapshot(
                    authenticated_user.user_id,
                    &wallet_address,
                    &app_state.token_indexing_queries,
                    &app_state.trade_indexing_queries,
                    &TradeV2Queries::new(app_state.db_manager.read_pool().clone()),
                    app_state.cache_client.as_deref(),
                    app_state.trading_cache.as_deref(),
                    false,
                )
                .await
                {
                    Ok(snapshot) => {
                        let snapshot_message =
                            build_user_balance_snapshot_message(channel.clone(), &snapshot);
                        if let Err(e) =
                            send_ws_message(sender, chart_metrics, &snapshot_message).await
                        {
                            tracing::warn!(
                                user_id = %user_id,
                                channel = %channel,
                                error = %e,
                                "Failed to send initial user balance websocket snapshot"
                            );
                        }
                    }
                    Err(e) => {
                        tracing::warn!(
                            user_id = %user_id,
                            channel = %channel,
                            wallet_address = %wallet_address,
                            error = %e,
                            "Failed to build initial user balance websocket snapshot"
                        );
                        let error = ws_error_from_app(e, subscribe_id);
                        if let Ok(msg_json) = serde_json::to_string(&error) {
                            let _ = sender.send(Message::Text(msg_json.into())).await;
                            chart_metrics.record_websocket_message_sent();
                        }
                    }
                }

                // Subscribe to Redis pub/sub for real-time balance updates
                let channel_name = user_balance_pubsub_channel(user_id);
                match trading_cache.subscribe_user_channel(&channel_name).await {
                    Ok(mut pubsub) => {
                        let channel_clone = channel.clone();
                        let channel_for_task = channel_clone.clone();
                        let tx = sub_tx.clone();
                        let reconcile_interval_secs =
                            runtime_config().balance_ws.reconcile_interval_secs;

                        let handle = tokio::spawn(async move {
                            let mut stream = pubsub.on_message();
                            let mut reconcile_interval =
                                tokio::time::interval(Duration::from_secs(reconcile_interval_secs));
                            reconcile_interval
                                .set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                            reconcile_interval.tick().await;

                            loop {
                                tokio::select! {
                                    maybe_msg = stream.next() => {
                                        let Some(msg) = maybe_msg else {
                                            break;
                                        };
                                        let payload: String = msg.get_payload().unwrap_or_default();
                                        if tx.send(payload).is_err() {
                                            break;
                                        }
                                    }
                                    _ = reconcile_interval.tick() => {
                                        let invalidate = build_invalidate_message(
                                            channel_for_task.clone(),
                                            "periodic_reconcile",
                                        );
                                        match serde_json::to_string(&invalidate) {
                                            Ok(payload) => {
                                                if tx.send(payload).is_err() {
                                                    user_balance_ws_metrics().record_publish_fail();
                                                    break;
                                                }
                                                user_balance_ws_metrics().record_published(
                                                    "invalidate",
                                                    UserBalanceWsSource::Reconcile.as_str(),
                                                );
                                            }
                                            Err(e) => {
                                                tracing::warn!(
                                                    error = %e,
                                                    channel = %channel_for_task,
                                                    "Failed to serialize periodic user balance invalidate"
                                                );
                                                user_balance_ws_metrics().record_publish_fail();
                                            }
                                        }
                                    }
                                }
                            }
                        });

                        user_subscriptions.push((channel.clone(), handle));
                        tracing::debug!(
                            user_id = %user_id,
                            channel = %channel_clone,
                            "Subscribed to user balance channel with Redis pub/sub"
                        );
                    }
                    Err(e) => {
                        tracing::warn!(
                            user_id = %user_id,
                            error = %e,
                            "Failed to subscribe to user balance channel"
                        );
                    }
                }
            }
            ChannelType::WalletPortfolio { user_id } => match ClickHouseClient::from_env() {
                None => {
                    let error = ws_error_coded(
                            "Wallet portfolio requires ClickHouse. Set CLICKHOUSE_ENABLED=true and CLICKHOUSE_HTTP_URL."
                                .to_string(),
                            "CLICKHOUSE_DISABLED",
                            subscribe_id,
                        );
                    if let Ok(msg_json) = serde_json::to_string(&error) {
                        let _ = sender.send(Message::Text(msg_json.into())).await;
                        chart_metrics.record_websocket_message_sent();
                    }
                }
                Some(client) => {
                    let latest = fetch_wallet_portfolio_snapshot_data(&client, user_id).await;

                    match latest {
                        Ok(Some(data)) => {
                            let snapshot = UnifiedServerMessage::WalletPortfolioSnapshot {
                                channel: channel.clone(),
                                data,
                                id: subscribe_id,
                            };
                            if let Ok(msg_json) = serde_json::to_string(&snapshot) {
                                let _ = sender.send(Message::Text(msg_json.into())).await;
                                chart_metrics.record_websocket_message_sent();
                            }
                        }
                        Ok(None) => {
                            let error = ws_error(
                                "Wallet portfolio snapshot not found".to_string(),
                                subscribe_id,
                            );
                            if let Ok(msg_json) = serde_json::to_string(&error) {
                                let _ = sender.send(Message::Text(msg_json.into())).await;
                                chart_metrics.record_websocket_message_sent();
                            }
                        }
                        Err(e) => {
                            tracing::warn!(
                                user_id = %user_id,
                                channel = %channel,
                                error = %e,
                                "Failed to build wallet portfolio websocket snapshot"
                            );
                            let error = ws_error_from_app(e, subscribe_id);
                            if let Ok(msg_json) = serde_json::to_string(&error) {
                                let _ = sender.send(Message::Text(msg_json.into())).await;
                                chart_metrics.record_websocket_message_sent();
                            }
                        }
                    }
                }
            },
            ChannelType::WalletOhlc { user_id, window } => match ClickHouseClient::from_env() {
                None => {
                    let error = ws_error_coded(
                            "Wallet OHLC requires ClickHouse. Set CLICKHOUSE_ENABLED=true and CLICKHOUSE_HTTP_URL."
                                .to_string(),
                            "CLICKHOUSE_DISABLED",
                            subscribe_id,
                        );
                    if let Ok(msg_json) = serde_json::to_string(&error) {
                        let _ = sender.send(Message::Text(msg_json.into())).await;
                        chart_metrics.record_websocket_message_sent();
                    }
                }
                Some(client) => {
                    let latest = client.fetch_user_latest_portfolio_snapshot(user_id).await;

                    match latest {
                        Ok(Some(snapshot_row)) => {
                            let from_opt = ClickHouseClient::portfolio_window_range_ms(
                                snapshot_row.bucket_ts,
                                &window,
                            )
                            .expect("wallet.ohlc window validated by ChannelType::parse");
                            let series_res = client
                                .fetch_user_portfolio_snapshots_in_range(
                                    user_id,
                                    from_opt,
                                    snapshot_row.bucket_ts,
                                )
                                .await;

                            match series_res {
                                Ok(rows) => {
                                    let data = build_wallet_portfolio_chart_data(
                                        window.clone(),
                                        snapshot_row.bucket_ts,
                                        rows,
                                    );
                                    let msg = UnifiedServerMessage::WalletOhlcSnapshot {
                                        channel: channel.clone(),
                                        data,
                                        id: subscribe_id,
                                    };
                                    if let Ok(msg_json) = serde_json::to_string(&msg) {
                                        let _ = sender.send(Message::Text(msg_json.into())).await;
                                        chart_metrics.record_websocket_message_sent();
                                    }
                                }
                                Err(e) => {
                                    tracing::warn!(
                                        user_id = %user_id,
                                        channel = %channel,
                                        error = %e,
                                        "Failed to fetch wallet portfolio time series from ClickHouse (OHLC subscribe)"
                                    );
                                    let error = ws_error_from_app(e, subscribe_id);
                                    if let Ok(msg_json) = serde_json::to_string(&error) {
                                        let _ = sender.send(Message::Text(msg_json.into())).await;
                                        chart_metrics.record_websocket_message_sent();
                                    }
                                }
                            }
                        }
                        Ok(None) => {
                            let error = ws_error(
                                "Wallet portfolio snapshot not found".to_string(),
                                subscribe_id,
                            );
                            if let Ok(msg_json) = serde_json::to_string(&error) {
                                let _ = sender.send(Message::Text(msg_json.into())).await;
                                chart_metrics.record_websocket_message_sent();
                            }
                        }
                        Err(e) => {
                            tracing::warn!(
                                user_id = %user_id,
                                channel = %channel,
                                error = %e,
                                "Failed to build wallet portfolio OHLC websocket snapshot (latest step)"
                            );
                            let error = ws_error_from_app(e, subscribe_id);
                            if let Ok(msg_json) = serde_json::to_string(&error) {
                                let _ = sender.send(Message::Text(msg_json.into())).await;
                                chart_metrics.record_websocket_message_sent();
                            }
                        }
                    }
                }
            },
            ChannelType::UserTransactions { user_id } => {
                let channel_name = user_transactions_pubsub_channel(user_id);
                match trading_cache.subscribe_user_channel(&channel_name).await {
                    Ok(mut pubsub) => {
                        let channel_clone = channel.clone();
                        let tx = sub_tx.clone();
                        let resume_after_seq =
                            resume_after.and_then(|map| map.get(channel)).copied();
                        let subscribe_started = std::time::Instant::now();

                        let initial_delivery_seq = initialize_user_transaction_subscription(
                            app_state,
                            user_id,
                            channel.clone(),
                            sender,
                            chart_metrics,
                            resume_after_seq,
                        )
                        .await?;

                        let handle = tokio::spawn(async move {
                            let mut stream = pubsub.on_message();
                            let mut last_delivery_seq = initial_delivery_seq;
                            while let Some(msg) = stream.next().await {
                                let payload: String = msg.get_payload().unwrap_or_default();
                                let should_forward =
                                    match serde_json::from_str::<UnifiedServerMessage>(&payload) {
                                        Ok(UnifiedServerMessage::UserTransaction {
                                            data, ..
                                        }) => {
                                            if let Some(delivery_seq) = data.delivery_seq {
                                                if delivery_seq <= last_delivery_seq {
                                                    trading_lifecycle_metrics()
                                                        .record_delivery_seq_regression();
                                                    false
                                                } else {
                                                    last_delivery_seq = delivery_seq;
                                                    true
                                                }
                                            } else {
                                                true
                                            }
                                        }
                                        _ => true,
                                    };

                                if should_forward && tx.send(payload).is_err() {
                                    break;
                                }
                            }
                        });

                        trading_lifecycle_metrics()
                            .record_user_attach_ms(subscribe_started.elapsed().as_millis() as u64);
                        user_subscriptions.push((channel.clone(), handle));
                        tracing::debug!(
                            user_id = %user_id,
                            channel = %channel_clone,
                            "Subscribed to user transactions channel with Redis pub/sub"
                        );
                    }
                    Err(e) => {
                        tracing::warn!(
                            user_id = %user_id,
                            error = %e,
                            "Failed to subscribe to user transactions channel"
                        );
                    }
                }
            }
            ChannelType::UserOptimisticTrades { user_id, token } => {
                if !trading_optimistic_overlay_enabled() {
                    return Err(anyhow::anyhow!(
                        "Private optimistic trade channels are disabled: {channel}"
                    ));
                }

                let market_profile = resolve_token_market_profile(app_state, &token).await;
                let overlays = list_private_overlays(trading_cache, &user_id.to_string(), &token)
                    .await
                    .map_err(|error| anyhow::anyhow!(error.to_string()))?;
                for overlay in overlays {
                    let event = trade_event_from_overlay(
                        trading_cache,
                        &overlay,
                        market_profile.is_external_spl(),
                    )
                    .await
                    .map_err(|error| anyhow::anyhow!(error.to_string()))?;
                    let message = optimistic_overlay_server_message(channel, event);
                    send_ws_message(sender, chart_metrics, &message).await?;
                }

                let mut pubsub = trading_cache
                    .private_optimistic
                    .subscribe_trade(&user_id.to_string(), &token)
                    .await
                    .map_err(|error| {
                        anyhow::anyhow!(
                        "Failed to subscribe to private optimistic trades for {channel}: {error}"
                    )
                    })?;
                let channel_clone = channel.clone();
                let tx = sub_tx.clone();
                let handle = tokio::spawn(async move {
                    let mut stream = pubsub.on_message();
                    while let Some(msg) = stream.next().await {
                        let payload: String = msg.get_payload().unwrap_or_default();
                        if let Ok(event) =
                            serde_json::from_str::<OptimisticOverlayEventData>(&payload)
                        {
                            let update = optimistic_overlay_server_message(&channel_clone, event);
                            if let Ok(msg_json) = serde_json::to_string(&update) {
                                if tx.send(msg_json).is_err() {
                                    break;
                                }
                            }
                        }
                    }
                });
                user_subscriptions.push((channel.clone(), handle));
            }
            ChannelType::UserOptimisticOhlc {
                user_id,
                token,
                interval_ms,
            } => {
                if !trading_optimistic_overlay_enabled() {
                    return Err(anyhow::anyhow!(
                        "Private optimistic OHLC channels are disabled: {channel}"
                    ));
                }

                let market_profile = resolve_token_market_profile(app_state, &token).await;
                let overlays = list_private_overlays(trading_cache, &user_id.to_string(), &token)
                    .await
                    .map_err(|error| anyhow::anyhow!(error.to_string()))?;
                for overlay in overlays {
                    let event = ohlc_event_from_overlay(
                        trading_cache,
                        &overlay,
                        interval_ms,
                        market_profile.is_external_spl(),
                    )
                    .await
                    .map_err(|error| anyhow::anyhow!(error.to_string()))?;
                    let message = optimistic_overlay_server_message(channel, event);
                    send_ws_message(sender, chart_metrics, &message).await?;
                }

                let mut pubsub = trading_cache
                    .private_optimistic
                    .subscribe_ohlc(&user_id.to_string(), &token, interval_ms)
                    .await
                    .map_err(|error| {
                        anyhow::anyhow!(
                            "Failed to subscribe to private optimistic OHLC for {channel}: {error}"
                        )
                    })?;
                let channel_clone = channel.clone();
                let tx = sub_tx.clone();
                let handle = tokio::spawn(async move {
                    let mut stream = pubsub.on_message();
                    while let Some(msg) = stream.next().await {
                        let payload: String = msg.get_payload().unwrap_or_default();
                        if let Ok(event) =
                            serde_json::from_str::<OptimisticOverlayEventData>(&payload)
                        {
                            let update = optimistic_overlay_server_message(&channel_clone, event);
                            if let Ok(msg_json) = serde_json::to_string(&update) {
                                if tx.send(msg_json).is_err() {
                                    break;
                                }
                            }
                        }
                    }
                });
                user_subscriptions.push((channel.clone(), handle));
            }
        }

        state.subscriptions.insert(channel.clone());
        subscribed.push(channel.clone());
    }

    Ok(subscribed)
}

async fn initialize_user_transaction_subscription(
    app_state: &AppState,
    user_id: Uuid,
    channel: String,
    sender: &mut futures::stream::SplitSink<axum::extract::ws::WebSocket, Message>,
    chart_metrics: &Arc<ChartMetrics>,
    resume_after_seq: Option<u64>,
) -> anyhow::Result<u64> {
    let trade_v2_queries = db::TradeV2Queries::new(app_state.db_manager.read_pool().clone());

    if let Some(after_seq) = resume_after_seq {
        let replay_started = std::time::Instant::now();
        let replay_limit = trade_lifecycle::ws_user_tx_replay_limit();
        let rows = trade_lifecycle::replay_user_transactions_after_delivery(
            &trade_v2_queries,
            user_id,
            after_seq,
            replay_limit + 1,
        )
        .await
        .map_err(|e| anyhow::anyhow!(e.to_string()))?;

        if rows.len() > replay_limit as usize {
            trading_lifecycle_metrics().record_replay_gap();
            send_ws_message(
                sender,
                chart_metrics,
                &UnifiedServerMessage::Error {
                    message: "Replay cursor is too far behind; sent fresh transaction snapshot"
                        .to_string(),
                    code: Some("resume_gap".to_string()),
                    retry_after: None,
                    id: None,
                },
            )
            .await?;

            let snapshot = trade_lifecycle::build_user_transactions_snapshot(
                &trade_v2_queries,
                user_id,
                channel,
                trade_lifecycle::ws_user_tx_snapshot_limit(),
            )
            .await
            .map_err(|e| anyhow::anyhow!(e.to_string()))?;
            let snapshot_seq = match &snapshot {
                UnifiedServerMessage::UserTransactionsSnapshot {
                    last_delivery_seq, ..
                } => *last_delivery_seq,
                _ => 0,
            };
            send_ws_message(sender, chart_metrics, &snapshot).await?;
            return Ok(snapshot_seq);
        }

        let mut last_delivery_seq = after_seq;
        for row in &rows {
            last_delivery_seq = last_delivery_seq.max(row.delivery_seq as u64);
            let message =
                trade_lifecycle::user_transaction_message_from_delivery(channel.clone(), row);
            send_ws_message(sender, chart_metrics, &message).await?;
        }
        trading_lifecycle_metrics().record_replay_batch(
            rows.len() as u64,
            replay_started.elapsed().as_millis() as u64,
        );
        return Ok(last_delivery_seq);
    }

    let snapshot = trade_lifecycle::build_user_transactions_snapshot(
        &trade_v2_queries,
        user_id,
        channel,
        trade_lifecycle::ws_user_tx_snapshot_limit(),
    )
    .await
    .map_err(|e| anyhow::anyhow!(e.to_string()))?;
    let snapshot_seq = match &snapshot {
        UnifiedServerMessage::UserTransactionsSnapshot {
            last_delivery_seq, ..
        } => *last_delivery_seq,
        _ => 0,
    };
    send_ws_message(sender, chart_metrics, &snapshot).await?;
    Ok(snapshot_seq)
}

fn optimistic_overlay_server_message(
    channel: &str,
    mut data: OptimisticOverlayEventData,
) -> UnifiedServerMessage {
    data.channel = channel.to_string();
    match data.kind {
        OptimisticOverlayEventKind::Overlay => {
            UnifiedServerMessage::TradeOptimisticOverlay { data }
        }
        OptimisticOverlayEventKind::Rollback => {
            UnifiedServerMessage::TradeOptimisticRollback { data }
        }
        OptimisticOverlayEventKind::Cleared => {
            UnifiedServerMessage::TradeOptimisticCleared { data }
        }
    }
}

async fn close_slow_consumer_connection(
    sender: &mut futures::stream::SplitSink<axum::extract::ws::WebSocket, Message>,
    chart_metrics: &Arc<ChartMetrics>,
) {
    let error = ws_error(
        "Connection closed because the client could not keep up with real-time updates."
            .to_string(),
        None,
    );
    if let Ok(msg_json) = serde_json::to_string(&error) {
        let _ = sender.send(Message::Text(msg_json.into())).await;
        chart_metrics.record_websocket_message_sent();
    }
    let _ = sender
        .send(Message::Close(Some(axum::extract::ws::CloseFrame {
            code: 1013,
            reason: "Slow consumer".into(),
        })))
        .await;
}

async fn send_ws_message(
    sender: &mut futures::stream::SplitSink<axum::extract::ws::WebSocket, Message>,
    chart_metrics: &Arc<ChartMetrics>,
    message: &UnifiedServerMessage,
) -> anyhow::Result<()> {
    let payload = serde_json::to_string(message)?;
    sender.send(Message::Text(payload.into())).await?;
    chart_metrics.record_websocket_message_sent();
    Ok(())
}

/// Handle unsubscribe request
async fn handle_unsubscribe(
    state: &mut ConnectionState,
    channels: &[String],
    ohlc_subscriptions: &mut Vec<(String, tokio::task::JoinHandle<()>)>,
    trade_subscriptions: &mut Vec<(String, tokio::task::JoinHandle<()>)>,
    token_details_subscriptions: &mut Vec<(String, tokio::task::JoinHandle<()>)>,
    stream_subscriptions: &mut Vec<(String, tokio::task::JoinHandle<()>)>,
    user_subscriptions: &mut Vec<(String, tokio::task::JoinHandle<()>)>,
    sol_price_subscriptions: &mut Vec<(String, tokio::task::JoinHandle<()>)>,
) {
    for channel in channels {
        state.subscriptions.remove(channel);

        // Cancel OHLC subscription task
        while let Some(pos) = ohlc_subscriptions
            .iter()
            .position(|(c, _)| c == channel || c.starts_with(&format!("{channel}#")))
        {
            let (_, handle) = ohlc_subscriptions.remove(pos);
            handle.abort();
        }

        // Cancel trade subscription task
        while let Some(pos) = trade_subscriptions
            .iter()
            .position(|(c, _)| c == channel || c.starts_with(&format!("{channel}#")))
        {
            let (_, handle) = trade_subscriptions.remove(pos);
            handle.abort();
        }

        // Cancel token details subscription task
        if let Some(pos) = token_details_subscriptions
            .iter()
            .position(|(c, _)| c == channel)
        {
            let (_, handle) = token_details_subscriptions.remove(pos);
            handle.abort();
        }

        // Cancel stream subscription task (if any)
        if let Some(pos) = stream_subscriptions.iter().position(|(c, _)| c == channel) {
            let (_, handle) = stream_subscriptions.remove(pos);
            handle.abort();
        }

        // Cancel user subscription task (balance or transactions)
        if let Some(pos) = user_subscriptions.iter().position(|(c, _)| c == channel) {
            let (_, handle) = user_subscriptions.remove(pos);
            handle.abort();
        }

        // Cancel SOL/USD price subscription task
        if let Some(pos) = sol_price_subscriptions
            .iter()
            .position(|(c, _)| c == channel)
        {
            let (_, handle) = sol_price_subscriptions.remove(pos);
            handle.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::clickhouse::UserPortfolioSnapshotV2Row;
    use crate::services::optimistic_trade_overlay::merge_trade_views;
    use crate::services::wallet_portfolio_chart::{
        build_wallet_portfolio_chart_data, wallet_portfolio_data_from_snapshot,
    };
    use shared::types::OptimisticOhlcData;

    fn db_candle(bucket_ts: i64, price: &str) -> OhlcCandleData {
        OhlcCandleData {
            bucket_ts,
            open: price.to_string(),
            high: price.to_string(),
            low: price.to_string(),
            close: price.to_string(),
            volume: "1".to_string(),
            vwap: price.to_string(),
            optimistic: None,
        }
    }

    fn current_candle(bucket_ts: i64, price: &str) -> CachedOhlcCandle {
        CachedOhlcCandle {
            bucket_ts,
            open: price.to_string(),
            high: price.to_string(),
            low: price.to_string(),
            close: price.to_string(),
            volume: "1".to_string(),
            vwap: price.to_string(),
            trade_count: 1,
            pending_volume: String::new(),
            pending_trade_count: 0,
        }
    }

    fn optimistic_candle(bucket_ts: i64, price: &str, display_close: &str) -> OhlcCandleData {
        OhlcCandleData {
            bucket_ts,
            open: price.to_string(),
            high: price.to_string(),
            low: price.to_string(),
            close: price.to_string(),
            volume: "1".to_string(),
            vwap: price.to_string(),
            optimistic: Some(OptimisticOhlcData {
                display_close: display_close.to_string(),
                display_high: display_close.to_string(),
                display_low: display_close.to_string(),
                display_volume: "1".to_string(),
                display_vwap: display_close.to_string(),
                display_trade_count: 1,
                pending_trade_count: 1,
            }),
        }
    }

    fn trade_with_hash(transaction_hash: &str, timestamp_ms: i64) -> CachedTrade {
        CachedTrade {
            order_id: None,
            transaction_hash: transaction_hash.to_string(),
            transaction_type: "buy".to_string(),
            status: "confirmed".to_string(),
            price_sol: "0.000001".to_string(),
            amount_sol: "0.1".to_string(),
            amount_token: "1000".to_string(),
            user_address: "wallet".to_string(),
            timestamp_ms,
        }
    }

    fn cached_token_details(ath_usd: Option<&str>) -> CachedTokenDetails {
        CachedTokenDetails {
            token_mint: "mint".to_string(),
            price_sol: "0.000003".to_string(),
            price_usd: "0.0002".to_string(),
            market_cap_usd: "200000".to_string(),
            ath_usd: ath_usd.map(|v| v.to_string()),
            price_change_pct_24h: "0".to_string(),
            updated_at: 123,
        }
    }

    fn connection_state_with_user(user_id: Option<Uuid>) -> ConnectionState {
        let mut state = ConnectionState::new();
        state.user_id = user_id;
        state
    }

    fn portfolio_snapshot(bucket_ts: i64, portfolio_value_usd: f64) -> UserPortfolioSnapshotV2Row {
        UserPortfolioSnapshotV2Row {
            user_id: Uuid::nil(),
            wallet_address: "wallet".to_string(),
            bucket_ts,
            portfolio_value_usd,
            sol_usd_price: 100.0,
            sol_value_usd: 40.0,
            token_value_usd: 60.0,
            usdc_balance: 8.25,
            source: "test".to_string(),
            ingest_ts_ms: bucket_ts + 1,
        }
    }

    #[test]
    fn trade_snapshot_merge_preserves_newest_confirmed_entry() {
        let trades = vec![
            trade_with_hash("tx1", 300),
            trade_with_hash("tx2", 200),
            trade_with_hash("tx1", 100),
        ];

        let merged = merge_trade_views(trades, Vec::new(), 50);
        assert_eq!(merged.len(), 2);
        assert_eq!(merged[0].transaction_hash, "tx1");
        assert_eq!(merged[0].timestamp, 300);
        assert_eq!(merged[1].transaction_hash, "tx2");
    }

    #[test]
    fn normalize_snapshot_candles_orders_oldest_first() {
        let candles = vec![
            db_candle(3000, "3"),
            db_candle(1000, "1"),
            db_candle(2000, "2"),
        ];
        let normalized = normalize_ohlc_snapshot_candles(candles, None, OHLC_SNAPSHOT_LIMIT);
        assert_eq!(normalized.len(), 3);
        assert_eq!(normalized[0].bucket_ts, 1000);
        assert_eq!(normalized[1].bucket_ts, 2000);
        assert_eq!(normalized[2].bucket_ts, 3000);
    }

    #[test]
    fn normalize_snapshot_candles_dedupes_same_bucket_ts() {
        let candles = vec![
            db_candle(1000, "1"),
            db_candle(1000, "2"),
            db_candle(2000, "3"),
        ];
        let normalized = normalize_ohlc_snapshot_candles(candles, None, OHLC_SNAPSHOT_LIMIT);
        assert_eq!(normalized.len(), 2);
        assert_eq!(normalized[0].bucket_ts, 1000);
        assert_eq!(normalized[1].bucket_ts, 2000);
    }

    #[test]
    fn normalize_snapshot_candles_prefers_current_over_db_on_same_bucket() {
        let candles = vec![db_candle(1000, "1"), db_candle(2000, "2")];
        let normalized = normalize_ohlc_snapshot_candles(
            candles,
            Some(current_candle(2000, "9")),
            OHLC_SNAPSHOT_LIMIT,
        );
        assert_eq!(normalized.len(), 2);
        assert_eq!(normalized[1].bucket_ts, 2000);
        assert_eq!(normalized[1].close, "9");
    }

    #[test]
    fn normalize_snapshot_candles_enforces_limit_100_after_merge() {
        let candles: Vec<OhlcCandleData> = (0..100).map(|i| db_candle(i, "1")).collect();
        let normalized =
            normalize_ohlc_snapshot_candles(candles, Some(current_candle(100, "2")), 100);
        assert_eq!(normalized.len(), 100);
        assert_eq!(normalized[0].bucket_ts, 1);
        assert_eq!(normalized[99].bucket_ts, 100);
    }

    #[test]
    fn normalize_snapshot_candles_handles_empty_inputs() {
        let normalized = normalize_ohlc_snapshot_candles(Vec::new(), None, OHLC_SNAPSHOT_LIMIT);
        assert!(normalized.is_empty());
    }

    #[test]
    fn retained_ohlc_window_replaces_existing_bucket_and_trims_oldest() {
        let mut retained = vec![db_candle(1000, "1"), db_candle(2000, "2")];

        upsert_retained_ohlc_candle(&mut retained, db_candle(2000, "9"), 2);
        assert_eq!(retained.len(), 2);
        assert_eq!(retained[1].bucket_ts, 2000);
        assert_eq!(retained[1].close, "9");

        upsert_retained_ohlc_candle(&mut retained, db_candle(3000, "3"), 2);
        assert_eq!(retained.len(), 2);
        assert_eq!(retained[0].bucket_ts, 2000);
        assert_eq!(retained[1].bucket_ts, 3000);
    }

    #[test]
    fn external_live_ohlc_emits_changed_same_bucket_and_drops_unchanged() {
        let previous = db_candle(2000, "2");
        let changed_same_bucket = db_candle(2000, "9");
        let unchanged_same_bucket = db_candle(2000, "2");

        assert_eq!(
            classify_external_live_ohlc_update(Some(&previous), &changed_same_bucket),
            ExternalLiveOhlcDecision::Emit
        );
        assert_eq!(
            classify_external_live_ohlc_update(Some(&previous), &unchanged_same_bucket),
            ExternalLiveOhlcDecision::DropUnchangedBucket
        );
    }

    #[test]
    fn external_live_ohlc_drops_older_bucket_after_newer_bucket_emitted() {
        let previous = db_candle(2000, "2");
        let late_older_bucket = db_candle(1000, "1");

        assert_eq!(
            classify_external_live_ohlc_update(Some(&previous), &late_older_bucket),
            ExternalLiveOhlcDecision::DropStaleBucket
        );
    }

    #[test]
    fn external_live_ohlc_regression_sequence_is_monotonic() {
        let mut last_emitted: Option<OhlcCandleData> = None;
        let updates = [
            db_candle(2000, "2"),
            db_candle(2000, "9"),
            db_candle(1000, "1"),
        ];
        let mut emitted = Vec::new();

        for update in updates {
            if classify_external_live_ohlc_update(last_emitted.as_ref(), &update)
                == ExternalLiveOhlcDecision::Emit
            {
                last_emitted = Some(update.clone());
                emitted.push(update);
            }
        }

        assert_eq!(emitted.len(), 2);
        assert_eq!(emitted[0].bucket_ts, 2000);
        assert_eq!(emitted[0].close, "2");
        assert_eq!(emitted[1].bucket_ts, 2000);
        assert_eq!(emitted[1].close, "9");
    }

    #[test]
    fn websocket_rolling_change_uses_optimistic_display_close() {
        let candles = vec![db_candle(1000, "10"), optimistic_candle(2000, "11", "12")];
        let rolling_change = compute_rolling_change_from_ohlc_candles(
            &candles,
            ROLLING_CHANGE_BASIS_SUBSCRIPTION_WINDOW,
        )
        .expect("rolling change should be computed");

        assert_eq!(rolling_change.reference_price, "10");
        assert_eq!(rolling_change.current_price, "12");
        assert_eq!(rolling_change.absolute_change, "2");
        assert_eq!(rolling_change.percent_change, "20");
    }

    #[test]
    fn token_details_data_prefers_cached_ath_over_fallback() {
        let details = cached_token_details(Some("1.50"));
        let payload = token_details_data_from_cached(&details, Some("1.25".to_string()));
        assert_eq!(payload.ath_usd.as_deref(), Some("1.50"));
    }

    #[test]
    fn token_details_data_uses_fallback_ath_when_cached_missing() {
        let details = cached_token_details(None);
        let payload = token_details_data_from_cached(&details, Some("1.25".to_string()));
        assert_eq!(payload.ath_usd.as_deref(), Some("1.25"));
    }

    #[test]
    fn token_details_data_allows_missing_ath() {
        let details = cached_token_details(None);
        let payload = token_details_data_from_cached(&details, None);
        assert!(payload.ath_usd.is_none());
    }

    #[test]
    fn trade_send_returns_explicit_removed_error() {
        let msg = removed_ws_method_error(r#"{"method":"trade.send","id":42}"#)
            .expect("trade.send should return an explicit error");

        match msg {
            UnifiedServerMessage::Error {
                message, code, id, ..
            } => {
                assert!(message.contains("trade.send"));
                assert_eq!(code.as_deref(), Some("WS_METHOD_REMOVED"));
                assert_eq!(id, Some(42));
            }
            other => panic!("expected error response, got {other:?}"),
        }
    }

    #[test]
    fn extract_ws_method_and_id_handles_missing_fields() {
        let (method, id) = extract_ws_method_and_id(r#"{"method":"trade.quote"}"#);
        assert_eq!(method.as_deref(), Some("trade.quote"));
        assert_eq!(id, None);

        let (method, id) = extract_ws_method_and_id(r#"{"method":"trade.swap","id":7}"#);
        assert_eq!(method.as_deref(), Some("trade.swap"));
        assert_eq!(id, Some(7));

        let (method, id) = extract_ws_method_and_id(r#"{"method":"chart.history.v2","id":19}"#);
        assert_eq!(method.as_deref(), Some("chart.history.v2"));
        assert_eq!(id, Some(19));

        let (method, id) = extract_ws_method_and_id("not-json");
        assert_eq!(method, None);
        assert_eq!(id, None);
    }

    #[test]
    fn chart_history_v2_ws_request_rejects_invalid_interval() {
        let error = build_chart_history_v2_ws_request(
            "mint".to_string(),
            "2m".to_string(),
            None,
            None,
            None,
        )
        .expect_err("invalid interval should fail");

        match error {
            AppError::BadRequest(message) => {
                assert!(message.contains("Unsupported chart interval"));
                assert!(message.contains("2m"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn chart_history_v2_ws_request_supports_7d_interval() {
        let request = build_chart_history_v2_ws_request(
            "mint".to_string(),
            "7d".to_string(),
            None,
            None,
            Some(12),
        )
        .expect("7d interval should parse");

        assert_eq!(request.interval_label, "7d");
        assert_eq!(request.interval_ms, 604_800_000);
        assert_eq!(request.limit, 12);
    }

    #[test]
    fn ohlc_snapshot_interval_label_supports_7d() {
        assert_eq!(
            chart_interval_label_for_subscription(604_800_000),
            "7d".to_string()
        );
    }

    #[test]
    fn chart_history_v2_ws_response_propagates_request_id() {
        let message = build_chart_history_v2_ws_response(
            ChartHistoryResultV2 {
                token_mint: "mint".to_string(),
                interval_label: "1m".to_string(),
                interval_ms: 60_000,
                candles: vec![crate::services::chart_v2::ChartCandleV2 {
                    time: 1000,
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
                source: crate::services::chart_v2::ChartSource::Internal,
                as_of_ts: 1000,
                freshness_ms: 0,
                stale: false,
                quality: crate::services::chart_v2::ChartQuality::Ok,
            },
            Some(23),
        );

        match message {
            UnifiedServerMessage::ChartHistoryV2 {
                interval_ms,
                id,
                candles,
                market_cap_usd,
                volume,
                volume_24h,
                ath_usd,
                ..
            } => {
                assert_eq!(interval_ms, 60_000);
                assert_eq!(id, Some(23));
                assert_eq!(candles.len(), 1);
                assert_eq!(candles[0].time, 1000);
                assert_eq!(market_cap_usd.as_deref(), Some("123.45"));
                assert_eq!(volume, "10");
                assert_eq!(volume_24h.as_deref(), Some("42"));
                assert_eq!(ath_usd.as_deref(), Some("200"));
            }
            other => panic!("unexpected response: {other:?}"),
        }
    }

    #[test]
    fn channel_type_parse_rejects_invalid_channel_names() {
        assert!(ChannelType::parse("ohlc:missing_interval").is_none());
        assert!(ChannelType::parse("trades").is_none());
        assert!(ChannelType::parse("user:not-a-uuid:transactions").is_none());
        assert!(ChannelType::parse("garbage:channel").is_none());
    }

    #[test]
    fn user_scoped_channels_require_auth_and_specific_user_id() {
        let user_id = Uuid::new_v4();
        let transactions = ChannelType::parse(&format!("user:{user_id}:transactions"))
            .expect("transactions channel should parse");
        let balance =
            ChannelType::parse(&format!("user:{user_id}:balance")).expect("balance should parse");
        let optimistic_trades =
            ChannelType::parse(&format!("user:{user_id}:optimistic_trades:mint"))
                .expect("optimistic trades channel should parse");
        let optimistic_ohlc =
            ChannelType::parse(&format!("user:{user_id}:optimistic_ohlc:mint:60000"))
                .expect("optimistic ohlc channel should parse");

        assert!(transactions.requires_auth());
        assert!(balance.requires_auth());
        assert!(optimistic_trades.requires_auth());
        assert!(optimistic_ohlc.requires_auth());
        assert_eq!(transactions.required_user_id(), Some(user_id));
        assert_eq!(balance.required_user_id(), Some(user_id));
        assert_eq!(optimistic_trades.required_user_id(), Some(user_id));
        assert_eq!(optimistic_ohlc.required_user_id(), Some(user_id));
    }

    #[test]
    fn connection_rate_limit_enforces_per_second_ceiling_and_resets() {
        let mut state = ConnectionState::new();

        for _ in 0..WS_MAX_MESSAGES_PER_SECOND {
            assert!(state.check_rate_limit());
        }
        assert!(!state.check_rate_limit());

        state.rate_limit_reset = Instant::now() - Duration::from_secs(2);
        assert!(state.check_rate_limit());
    }

    #[test]
    fn optimistic_overlay_message_uses_subscription_channel_and_variant() {
        let overlay = OptimisticOverlayEventData {
            channel: "internal".to_string(),
            kind: OptimisticOverlayEventKind::Overlay,
            overlay_id: "overlay-1".to_string(),
            order_id: Some("order-1".to_string()),
            token_mint: "mint".to_string(),
            state: shared::types::OptimisticOverlayState::Submitted,
            trade: None,
            ohlc: None,
            signature: Some("sig".to_string()),
            interval_ms: Some(60_000),
            expires_at_ms: Some(1234),
        };

        match optimistic_overlay_server_message("user:1:optimistic_trades:mint", overlay) {
            UnifiedServerMessage::TradeOptimisticOverlay { data } => {
                assert_eq!(data.channel, "user:1:optimistic_trades:mint");
                assert_eq!(data.overlay_id, "overlay-1");
                assert_eq!(data.signature.as_deref(), Some("sig"));
            }
            other => panic!("unexpected optimistic overlay message: {other:?}"),
        }
    }

    #[test]
    fn user_balance_subscription_validation_requires_auth() {
        let user_id = Uuid::new_v4();
        let channel = format!("user:{user_id}:balance");
        let channel_type = ChannelType::parse(&channel).expect("balance channel should parse");
        let state = connection_state_with_user(None);

        let error = validate_channel_subscription_access(&state, &channel_type, &channel)
            .expect_err("unauthenticated subscribe should fail");

        assert_eq!(
            error.to_string(),
            format!("Authentication required for channel: {channel}")
        );
    }

    #[test]
    fn user_balance_subscription_validation_rejects_other_user_channel() {
        let channel_user_id = Uuid::new_v4();
        let auth_user_id = Uuid::new_v4();
        let channel = format!("user:{channel_user_id}:balance");
        let channel_type = ChannelType::parse(&channel).expect("balance channel should parse");
        let state = connection_state_with_user(Some(auth_user_id));

        let error = validate_channel_subscription_access(&state, &channel_type, &channel)
            .expect_err("foreign balance subscribe should fail");

        assert_eq!(
            error.to_string(),
            format!("Cannot subscribe to another user's channel: {channel}")
        );
    }

    #[test]
    fn user_balance_subscription_validation_allows_authenticated_self_subscribe() {
        let user_id = Uuid::new_v4();
        let channel = format!("user:{user_id}:balance");
        let channel_type = ChannelType::parse(&channel).expect("balance channel should parse");
        let state = connection_state_with_user(Some(user_id));

        validate_channel_subscription_access(&state, &channel_type, &channel)
            .expect("self subscribe should succeed");
    }

    #[test]
    fn user_balance_snapshot_message_uses_wallet_address_and_snapshot_type() {
        let message = build_user_balance_snapshot_message(
            "user:00000000-0000-0000-0000-000000000000:balance".to_string(),
            &UserBalanceResponse {
                wallet_address: "server-wallet".to_string(),
                sol_balance: "1.000000000".to_string(),
                sol_balance_usd: "140.00".to_string(),
                usdc_balance: "12.500000".to_string(),
                token_holdings: Vec::new(),
                total_value_usd: "140.00".to_string(),
            },
        );

        match message {
            UnifiedServerMessage::UserBalanceSnapshot { channel, data } => {
                assert_eq!(channel, "user:00000000-0000-0000-0000-000000000000:balance");
                assert_eq!(data.wallet_address, "server-wallet");
                assert_eq!(data.sol_balance, "1.000000000");
                assert_eq!(data.usdc_balance, "12.500000");
                assert_eq!(data.total_value_usd, "140.00");
            }
            other => panic!("unexpected response: {other:?}"),
        }
    }

    #[test]
    fn user_balance_refresh_requires_authenticated_user_id() {
        let error =
            require_authenticated_ws_user_id(None).expect_err("missing ws auth should be rejected");

        match error {
            AppError::Unauthorized(message) => {
                assert_eq!(message, "Authentication required");
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn user_balance_refresh_message_preserves_request_id_and_wallet_address() {
        let message = build_user_balance_refresh_message(
            "user:00000000-0000-0000-0000-000000000000:balance".to_string(),
            &UserBalanceResponse {
                wallet_address: "server-wallet".to_string(),
                sol_balance: "1.000000000".to_string(),
                sol_balance_usd: "140.00".to_string(),
                usdc_balance: "12.500000".to_string(),
                token_holdings: Vec::new(),
                total_value_usd: "140.00".to_string(),
            },
            Some(18),
        );

        match message {
            UnifiedServerMessage::BalanceRefresh { channel, data, id } => {
                assert_eq!(channel, "user:00000000-0000-0000-0000-000000000000:balance");
                assert_eq!(data.wallet_address, "server-wallet");
                assert_eq!(data.usdc_balance, "12.500000");
                assert_eq!(data.total_value_usd, "140.00");
                assert_eq!(id, Some(18));
            }
            other => panic!("unexpected response: {other:?}"),
        }
    }

    #[test]
    fn wallet_scoped_channels_require_auth_and_specific_user_id() {
        let user_id = Uuid::new_v4();
        let portfolio =
            ChannelType::parse(&format!("wallet.portfolio:{user_id}")).expect("portfolio parses");
        let ohlc = ChannelType::parse(&format!("wallet.ohlc:{user_id}:24h")).expect("ohlc parses");

        assert!(portfolio.requires_auth());
        assert!(ohlc.requires_auth());
        assert_eq!(portfolio.required_user_id(), Some(user_id));
        assert_eq!(ohlc.required_user_id(), Some(user_id));
    }

    #[test]
    fn wallet_ohlc_rejects_invalid_window() {
        let user_id = Uuid::new_v4();
        assert!(ChannelType::parse(&format!("wallet.ohlc:{user_id}:BADWINDOW")).is_none());
    }

    #[test]
    fn wallet_ohlc_snapshot_serializes_shared_chart_shape() {
        let data = build_wallet_portfolio_chart_data(
            "24h".to_string(),
            2000,
            vec![
                portfolio_snapshot(1000, 10.0),
                portfolio_snapshot(2000, 12.5),
            ],
        );
        let message = UnifiedServerMessage::WalletOhlcSnapshot {
            channel: "wallet.ohlc:user:24h".to_string(),
            data,
            id: Some(7),
        };

        let value = serde_json::to_value(message).expect("wallet chart snapshot should serialize");
        let candles = value["data"]["candles"]
            .as_array()
            .expect("candles should be an array");

        assert_eq!(value["data"]["usdc_balance"], "8.250000");
        assert_eq!(value["data"]["as_of_bucket_ts"], 2000);
        assert_eq!(value["data"]["series_start_bucket_ts"], 1000);
        assert_eq!(candles.len(), 2);
        assert_eq!(candles[0]["bucket_ts"], 1000);
        assert_eq!(candles[0]["open"], "10.00");
        assert_eq!(candles[1]["bucket_ts"], 2000);
        assert_eq!(candles[1]["open"], "10.00");
        assert_eq!(candles[1]["close"], "12.50");
        assert!(candles[0].get("open_usd").is_none());
        assert!(candles[0].get("bucket_ts_ms").is_none());
    }

    #[test]
    fn wallet_portfolio_snapshot_serializes_usdc_balance() {
        let message = UnifiedServerMessage::WalletPortfolioSnapshot {
            channel: "wallet.portfolio:user".to_string(),
            data: wallet_portfolio_data_from_snapshot(portfolio_snapshot(2000, 12.5)),
            id: Some(8),
        };

        let value =
            serde_json::to_value(message).expect("wallet portfolio snapshot should serialize");
        assert_eq!(value["data"]["usdc_balance"], "8.250000");
        assert_eq!(value["data"]["as_of_bucket_ts_ms"], 2000);
    }

    #[test]
    fn public_channels_do_not_require_auth() {
        let ohlc = ChannelType::parse("ohlc:5hfftrdCyQDjiqFNL8Ce84FfoHGTmgSLJxcozFMKwSTM:60000")
            .expect("ohlc channel should parse");
        let trades = ChannelType::parse("trades:3NZ9JMVBmGAqocybic2c7LQCJScmgsAZ6vQqTDzcqmJh")
            .expect("trades channel should parse");
        let token = ChannelType::parse("token:3NZ9JMVBmGAqocybic2c7LQCJScmgsAZ6vQqTDzcqmJh")
            .expect("token channel should parse");
        assert!(!ohlc.requires_auth());
        assert!(!trades.requires_auth());
        assert!(!token.requires_auth());
        assert_eq!(ohlc.required_user_id(), None);
        assert_eq!(trades.required_user_id(), None);
        assert_eq!(token.required_user_id(), None);
        assert!(ChannelType::parse("home").is_none());
        assert!(ChannelType::parse("stream:00000000-0000-0000-0000-000000000001").is_none());
    }

    #[test]
    fn canonical_trade_submitted_omits_placeholder_pricing() {
        let mapped = map_canonical_trade_submitted_response(
            crate::services::trading_v2_core::CanonicalSwapSubmitResponse {
                order_id: "order-1".to_string(),
                status: "queued".to_string(),
                signature: None,
                adapter: "pump_stm".to_string(),
                provider: "streamfun".to_string(),
                quote_id: Some("quote-1".to_string()),
                route_fingerprint: Some("route-1".to_string()),
                token_mint: "mint-1".to_string(),
                side: "buy".to_string(),
                input_mint: "So11111111111111111111111111111111111111112".to_string(),
                output_mint: "mint-1".to_string(),
                input_decimals: 9,
                output_decimals: 6,
                route_type: shared::types::TradeRouteType::Direct,
                execution_strategy: shared::types::TradeExecutionStrategy::Direct,
                legs: Vec::new(),
                amount_in: "100".to_string(),
                amount_out: "250".to_string(),
                minimum_out: "250".to_string(),
                expected_out: "250".to_string(),
                actual_out: None,
                input_amount_ui: "0.000000100".to_string(),
                minimum_output_ui: "0.000250".to_string(),
                expected_output_ui: "0.000250".to_string(),
                actual_output_ui: None,
                token_decimals: 6,
                quote_asset_decimals: 9,
                price: "0".to_string(),
                price_impact_bps: 0,
                flow_family: None,
                submit_shard: None,
                confirmation_shard: None,
                effective_signer_mode: None,
                fallback_to_privy: None,
                fallback_reason: None,
                error_class: None,
                error_message: None,
                retryable: None,
                unsupported_reason: None,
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
                partial_status: None,
                intermediate_asset_mint: None,
                sponsored_gas_eligible: None,
                sponsored_gas_used: None,
                fee_payer_mode: None,
                inventory_requested: None,
                inventory_eligible: None,
                inventory_used: None,
                inventory_reason: None,
            },
        );

        assert_eq!(mapped.price, None);
        assert_eq!(mapped.price_impact_bps, None);
    }
}
