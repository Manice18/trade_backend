use std::collections::HashSet;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use cache::modules::ohlc_cache::CachedOhlcCandle;
use cache::modules::token_details_cache::CachedTokenDetails;
use cache::modules::trade_feed_cache::CachedTrade;
use futures::{SinkExt, StreamExt};
use redis::AsyncCommands;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use uuid::Uuid;

use crate::chart_metrics::ChartMetrics;
use crate::services::sol_price::get_sol_price_usd;
use crate::state::AppState;

const WSOL_MINT: &str = "So11111111111111111111111111111111111111112";
const EXTERNAL_FEED_RECONNECT_DELAY_SECS: u64 = 3;
const EXTERNAL_FEED_KIND_TX: &str = "tx";
const EXTERNAL_FEED_KIND_PRIMARY: &str = "primary";
const EXTERNAL_FEED_LEADER_KEY: &str = "external_feed:leader";
const EXTERNAL_FEED_LEADER_TTL_SECS: u64 = 15;
const OHLC_INTERVALS_MS: [i64; 8] = [
    1_000,
    60_000,
    300_000,
    900_000,
    3_600_000,
    14_400_000,
    86_400_000,
    604_800_000,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExternalLiveMode {
    Datastream,
    RestPoll,
}

#[derive(Clone)]
pub struct ExternalMarketFeedContext {
    pub trading_cache: Option<Arc<cache::TradingCache>>,
    pub chart_metrics: Arc<ChartMetrics>,
    pub cache_client: Option<Arc<cache::CacheClient>>,
    pub ws_url: String,
    pub enabled: bool,
    pub cleanup_interval_secs: u64,
    pub leader_lease_ttl_secs: u64,
    pub worker_id: String,
}

impl ExternalMarketFeedContext {
    pub fn from_state(state: &AppState) -> Option<Self> {
        let enabled = std::env::var("EXTERNAL_MARKET_FEED_ENABLED")
            .map(|value| value.eq_ignore_ascii_case("true"))
            .unwrap_or(true);
        let live_mode = external_live_mode();
        let ws_url = resolve_solana_tracker_datastream_ws_url();
        let trading_cache = state.trading_cache.clone()?;

        Some(Self {
            trading_cache: Some(trading_cache),
            chart_metrics: state.chart_metrics.clone(),
            cache_client: state.cache_client.clone(),
            ws_url,
            enabled: enabled && matches!(live_mode, ExternalLiveMode::Datastream),
            cleanup_interval_secs: std::env::var("EXTERNAL_FEED_CLEANUP_INTERVAL_SECS")
                .ok()
                .and_then(|raw| raw.parse::<u64>().ok())
                .unwrap_or(5)
                .max(1),
            leader_lease_ttl_secs: std::env::var("EXTERNAL_FEED_LEADER_TTL_SECS")
                .ok()
                .and_then(|raw| raw.parse::<u64>().ok())
                .unwrap_or(EXTERNAL_FEED_LEADER_TTL_SECS)
                .max(1),
            worker_id: std::env::var("HOSTNAME")
                .ok()
                .filter(|value| !value.trim().is_empty())
                .unwrap_or_else(|| format!("external-feed-{}", Uuid::new_v4())),
        })
    }
}

fn explicit_external_live_mode() -> Option<ExternalLiveMode> {
    match std::env::var("EXTERNAL_LIVE_MODE")
        .ok()
        .map(|value| value.trim().to_ascii_lowercase())
        .as_deref()
    {
        Some("datastream") => Some(ExternalLiveMode::Datastream),
        Some("rest") | Some("rest_poll") | Some("http") | Some("poll") => {
            Some(ExternalLiveMode::RestPoll)
        }
        Some("auto") | None | Some("") => None,
        Some(other) => {
            tracing::warn!(
                mode = other,
                "Unsupported EXTERNAL_LIVE_MODE; falling back to auto detection"
            );
            None
        }
    }
}

fn datastream_credentials_configured() -> bool {
    std::env::var("SOLANA_TRACKER_DATASTREAM_KEY")
        .ok()
        .is_some_and(|value| !value.trim().is_empty())
        || std::env::var("SOLANA_TRACKER_DATASTREAM_WS_URL")
            .ok()
            .is_some_and(|value| !value.trim().is_empty())
}

pub fn external_live_mode() -> ExternalLiveMode {
    explicit_external_live_mode().unwrap_or_else(|| {
        if datastream_credentials_configured() {
            ExternalLiveMode::Datastream
        } else {
            ExternalLiveMode::RestPoll
        }
    })
}

fn resolve_solana_tracker_datastream_ws_url() -> String {
    if let Ok(ws_url) = std::env::var("SOLANA_TRACKER_DATASTREAM_WS_URL") {
        if !ws_url.trim().is_empty() {
            return ws_url;
        }
    }

    if let Ok(datastream_key) = std::env::var("SOLANA_TRACKER_DATASTREAM_KEY") {
        if !datastream_key.trim().is_empty() {
            return format!(
                "wss://datastream.solanatracker.io/{}",
                datastream_key.trim()
            );
        }
    }

    if let Ok(ws_url) = std::env::var("SOLANA_TRACKER_WS_URL") {
        if !ws_url.trim().is_empty() {
            return ws_url;
        }
    }

    if let Ok(api_key) = std::env::var("SOLANA_TRACKER_API_KEY") {
        if !api_key.trim().is_empty() {
            return format!("wss://datastream.solanatracker.io/{}", api_key.trim());
        }
    }

    "wss://datastream.solanatracker.io".to_string()
}

fn redact_solana_tracker_datastream_ws_url(ws_url: &str) -> String {
    match reqwest::Url::parse(ws_url) {
        Ok(url) => {
            let scheme = url.scheme();
            let host = url.host_str().unwrap_or("unknown-host");
            let port = url
                .port()
                .map(|value| format!(":{value}"))
                .unwrap_or_default();
            let path = url.path().trim_matches('/');
            if path.is_empty() {
                format!("{scheme}://{host}{port}")
            } else {
                format!("{scheme}://{host}{port}/<redacted>")
            }
        }
        Err(_) => "<invalid-datastream-url>".to_string(),
    }
}

#[derive(Default)]
struct DesiredFeeds {
    tx_tokens: HashSet<String>,
    token_tokens: HashSet<String>,
}

#[derive(Debug, Default)]
struct FeedSessionOutcome {
    close_frame: Option<String>,
    saw_joined_frame: bool,
    saw_message_frame: bool,
    ended_idle: bool,
}

impl FeedSessionOutcome {
    fn saw_subscription_ack_or_message(&self) -> bool {
        self.saw_joined_frame || self.saw_message_frame
    }

    fn immediate_close(&self) -> bool {
        self.close_frame.is_some() && !self.saw_subscription_ack_or_message()
    }
}

fn desired_feeds_active(desired: &DesiredFeeds) -> bool {
    !desired.tx_tokens.is_empty() || !desired.token_tokens.is_empty()
}

fn external_feed_leader_key() -> String {
    cache::cluster_scoped_prefix(EXTERNAL_FEED_LEADER_KEY)
}

async fn load_desired_feed_tokens(
    context: &ExternalMarketFeedContext,
    feed_kind: &str,
) -> HashSet<String> {
    let now_ms = chrono::Utc::now().timestamp_millis();
    let tokens = match context
        .trading_cache
        .as_ref()
        .expect("from_state requires trading cache")
        .list_external_feed_tokens(feed_kind, now_ms)
        .await
    {
        Ok(tokens) => tokens,
        Err(error) => {
            tracing::warn!(
                feed_kind,
                error = %error,
                "Failed to list external feed tokens"
            );
            return HashSet::new();
        }
    };

    let mut desired = HashSet::new();
    for token in tokens {
        match context
            .trading_cache
            .as_ref()
            .expect("from_state requires trading cache")
            .prune_external_feed_token(feed_kind, &token, now_ms)
            .await
        {
            Ok(count) if count > 0 => {
                desired.insert(token);
            }
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(
                    feed_kind,
                    token_mint = %token,
                    error = %error,
                    "Failed to prune external feed token lease set"
                );
            }
        }
    }

    desired
}

async fn desired_feeds(context: &ExternalMarketFeedContext) -> DesiredFeeds {
    DesiredFeeds {
        tx_tokens: load_desired_feed_tokens(context, EXTERNAL_FEED_KIND_TX).await,
        token_tokens: load_desired_feed_tokens(context, EXTERNAL_FEED_KIND_PRIMARY).await,
    }
}

async fn try_acquire_or_renew_leader_lease(
    context: &ExternalMarketFeedContext,
) -> anyhow::Result<bool> {
    let key = external_feed_leader_key();
    let mut conn = context
        .trading_cache
        .as_ref()
        .expect("from_state requires trading cache")
        .redis_handle()
        .get_connection()
        .await?;
    let acquired: Option<String> = redis::cmd("SET")
        .arg(&key)
        .arg(&context.worker_id)
        .arg("NX")
        .arg("EX")
        .arg(context.leader_lease_ttl_secs as i64)
        .query_async(&mut conn)
        .await?;

    if acquired.is_some() {
        return Ok(true);
    }

    let owner: Option<String> = conn.get(&key).await?;
    if owner.as_deref() != Some(context.worker_id.as_str()) {
        return Ok(false);
    }

    let _: bool = conn
        .expire(&key, context.leader_lease_ttl_secs as i64)
        .await?;
    Ok(true)
}

async fn wait_for_active_feeds(context: &ExternalMarketFeedContext) -> DesiredFeeds {
    loop {
        let desired = desired_feeds(context).await;
        context.chart_metrics.set_external_live_token_count(
            desired.tx_tokens.len().max(desired.token_tokens.len()) as u64,
        );
        context.chart_metrics.set_external_pinned_major_count(0);
        context.chart_metrics.set_external_dynamic_cap_usage(0);

        if desired_feeds_active(&desired) {
            match try_acquire_or_renew_leader_lease(context).await {
                Ok(true) => return desired,
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(error = %error, "Failed to acquire external feed leader lease");
                }
            }
        }

        tokio::time::sleep(Duration::from_secs(context.cleanup_interval_secs)).await;
    }
}

pub async fn run_external_market_feed_loop(context: ExternalMarketFeedContext) {
    if !context.enabled {
        tracing::info!(
            "External market feed worker disabled via EXTERNAL_MARKET_FEED_ENABLED=false"
        );
        return;
    }

    let mut immediate_close_streak = 0u32;
    loop {
        let desired = wait_for_active_feeds(&context).await;

        match connect_async(&context.ws_url).await {
            Ok((socket, _)) => {
                context.chart_metrics.record_external_live_session_started();
                tracing::info!(
                    url = %redact_solana_tracker_datastream_ws_url(&context.ws_url),
                    desired_tx_rooms = desired.tx_tokens.len(),
                    desired_primary_rooms = desired.token_tokens.len(),
                    "Connected to Solana Tracker datastream websocket"
                );
                match run_external_feed_session(&context, socket, desired).await {
                    Ok(outcome) if outcome.immediate_close() => {
                        immediate_close_streak = immediate_close_streak.saturating_add(1);
                        context.chart_metrics.record_external_live_immediate_close();
                        tracing::warn!(
                            close_frame = outcome.close_frame.as_deref().unwrap_or("none"),
                            immediate_close_streak,
                            "External market feed session closed before any joined/message frame"
                        );
                    }
                    Ok(outcome) => {
                        immediate_close_streak = 0;
                        if outcome.ended_idle {
                            continue;
                        }
                        if let Some(close_frame) = outcome.close_frame {
                            tracing::info!(
                                close_frame = %close_frame,
                                saw_joined_frame = outcome.saw_joined_frame,
                                saw_message_frame = outcome.saw_message_frame,
                                "External market feed session closed after startup"
                            );
                        }
                    }
                    Err(error) => {
                        immediate_close_streak = 0;
                        tracing::warn!(
                            error = %error,
                            "External market feed session ended; reconnecting"
                        );
                    }
                }
            }
            Err(error) => {
                immediate_close_streak = 0;
                tracing::warn!(
                    error = %error,
                    url = %redact_solana_tracker_datastream_ws_url(&context.ws_url),
                    "Failed to connect external market feed websocket"
                );
            }
        }

        tokio::time::sleep(reconnect_delay_for_streak(immediate_close_streak)).await;
    }
}

async fn run_external_feed_session(
    context: &ExternalMarketFeedContext,
    socket: tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    initial_desired: DesiredFeeds,
) -> anyhow::Result<FeedSessionOutcome> {
    let (mut write, mut read) = socket.split();
    let mut sync_interval =
        tokio::time::interval(Duration::from_secs(context.cleanup_interval_secs));
    let mut joined_tx = HashSet::<String>::new();
    let mut joined_primary = HashSet::<String>::new();
    let mut outcome = FeedSessionOutcome::default();

    sync_join_set(
        &mut write,
        &mut joined_tx,
        initial_desired.tx_tokens,
        |token| room_tx(&token),
    )
    .await?;
    sync_join_set(
        &mut write,
        &mut joined_primary,
        initial_desired.token_tokens,
        |token| room_primary(&token),
    )
    .await?;

    loop {
        tokio::select! {
            _ = sync_interval.tick() => {
                if context.trading_cache.is_none() {
                    continue;
                }

                if !try_acquire_or_renew_leader_lease(context).await.unwrap_or(false) {
                    outcome.close_frame = Some("lost_leader_lease".to_string());
                    return Ok(outcome);
                }

                let desired = desired_feeds(context).await;
                context.chart_metrics.set_external_live_token_count(desired.tx_tokens.len().max(desired.token_tokens.len()) as u64);
                context.chart_metrics.set_external_pinned_major_count(0);
                context.chart_metrics.set_external_dynamic_cap_usage(0);

                sync_join_set(&mut write, &mut joined_tx, desired.tx_tokens, |token| room_tx(&token)).await?;
                sync_join_set(&mut write, &mut joined_primary, desired.token_tokens, |token| room_primary(&token)).await?;

                if joined_tx.is_empty() && joined_primary.is_empty() {
                    outcome.ended_idle = true;
                    return Ok(outcome);
                }
            }
            Some(message) = read.next() => {
                match message? {
                    Message::Text(text) => {
                        let payload: Value = serde_json::from_str(text.as_str())?;
                        match payload.get("type").and_then(Value::as_str) {
                            Some("joined") => {
                                outcome.saw_joined_frame = true;
                            }
                            Some("message") => {
                                outcome.saw_message_frame = true;
                                context.chart_metrics.record_external_live_message();
                            }
                            _ => {}
                        }
                        if let Err(error) = handle_tracker_payload(context, &payload).await {
                            tracing::debug!(error = %error, "Failed to handle external market feed message");
                        }
                    }
                    Message::Ping(payload) => {
                        write.send(Message::Pong(payload)).await?;
                    }
                    Message::Close(frame) => {
                        tracing::info!(?frame, "External market feed websocket closed");
                        outcome.close_frame = Some(match frame {
                            Some(frame) => format!("{:?}", frame),
                            None => "none".to_string(),
                        });
                        return Ok(outcome);
                    }
                    _ => {}
                }
            }
            else => {
                outcome.close_frame = Some("stream_ended".to_string());
                return Ok(outcome);
            }
        }
    }
}

fn reconnect_delay_for_streak(immediate_close_streak: u32) -> Duration {
    let secs = match immediate_close_streak {
        0..=1 => EXTERNAL_FEED_RECONNECT_DELAY_SECS,
        2..=4 => 10,
        _ => 30,
    };
    Duration::from_secs(secs)
}

async fn sync_join_set<F, S>(
    write: &mut S,
    joined: &mut HashSet<String>,
    desired: HashSet<String>,
    room_builder: F,
) -> anyhow::Result<()>
where
    F: Fn(String) -> String,
    S: futures::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    for token in joined.difference(&desired).cloned().collect::<Vec<_>>() {
        let room = room_builder(token.clone());
        tracing::debug!(action = "leave", room = %room, "Syncing external market feed room");
        write
            .send(Message::Text(
                json!({"type": "leave", "room": room}).to_string().into(),
            ))
            .await?;
        joined.remove(&token);
    }

    for token in desired.difference(joined).cloned().collect::<Vec<_>>() {
        let room = room_builder(token.clone());
        tracing::debug!(action = "join", room = %room, "Syncing external market feed room");
        write
            .send(Message::Text(
                json!({"type": "join", "room": room}).to_string().into(),
            ))
            .await?;
        joined.insert(token);
    }

    Ok(())
}

async fn handle_tracker_payload(
    context: &ExternalMarketFeedContext,
    payload: &Value,
) -> anyhow::Result<()> {
    if payload
        .get("type")
        .and_then(Value::as_str)
        .is_some_and(|message_type| message_type != "message")
    {
        return Ok(());
    }
    let room = payload
        .get("room")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();

    if room.starts_with("transaction:") {
        handle_transaction_message(context, &payload).await?;
    } else if room.ends_with(":primary") {
        handle_primary_message(context, &payload).await?;
    }

    Ok(())
}

async fn handle_transaction_message(
    context: &ExternalMarketFeedContext,
    payload: &Value,
) -> anyhow::Result<()> {
    let room = payload
        .get("room")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let token_mint = room
        .strip_prefix("transaction:")
        .unwrap_or_default()
        .to_string();
    let Some(items) = payload.get("data").and_then(Value::as_array) else {
        return Ok(());
    };

    for item in items {
        let tx_hash = item
            .get("tx")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        if tx_hash.is_empty() {
            continue;
        }
        let side = item
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("buy")
            .to_string();
        let timestamp_ms =
            read_i64(item, &["time"]).unwrap_or_else(|| chrono::Utc::now().timestamp_millis());
        let amount_token = read_decimal_str(item, &["amount"]).unwrap_or_else(|| "0".to_string());
        let amount_sol = read_decimal_str(item, &["solVolume"]).unwrap_or_else(|| "0".to_string());
        let price_sol =
            derive_price_sol(&amount_sol, &amount_token).unwrap_or_else(|| "0".to_string());
        let user_address = item
            .get("wallet")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();

        let trade = CachedTrade {
            order_id: None,
            transaction_hash: tx_hash,
            transaction_type: side,
            status: "confirmed".to_string(),
            price_sol: price_sol.clone(),
            amount_sol: amount_sol.clone(),
            amount_token: amount_token.clone(),
            user_address,
            timestamp_ms,
        };

        let trading_cache = context
            .trading_cache
            .as_ref()
            .expect("feed message handling requires trading cache");
        trading_cache.trades.push_trade(&token_mint, &trade).await?;
        trading_cache
            .trades
            .publish_trade(&token_mint, &trade)
            .await?;
    }

    Ok(())
}

fn next_live_current_candle(
    current: Option<CachedOhlcCandle>,
    interval_ms: i64,
    timestamp_ms: i64,
    price: Decimal,
) -> CachedOhlcCandle {
    let bucket_ts = timestamp_ms - timestamp_ms.rem_euclid(interval_ms.max(1));

    match current {
        Some(mut candle) if candle.bucket_ts == bucket_ts => {
            let open = candle.open.parse::<Decimal>().unwrap_or(price);
            let high = candle.high.parse::<Decimal>().unwrap_or(price).max(price);
            let low = candle.low.parse::<Decimal>().unwrap_or(price).min(price);
            candle.open = open.normalize().to_string();
            candle.high = high.normalize().to_string();
            candle.low = low.normalize().to_string();
            candle.close = price.normalize().to_string();
            candle.vwap = price.normalize().to_string();
            candle
        }
        _ => CachedOhlcCandle {
            bucket_ts,
            open: price.normalize().to_string(),
            high: price.normalize().to_string(),
            low: price.normalize().to_string(),
            close: price.normalize().to_string(),
            volume: "0".to_string(),
            vwap: price.normalize().to_string(),
            trade_count: 0,
            pending_volume: String::new(),
            pending_trade_count: 0,
        },
    }
}

async fn publish_live_ohlc_price(
    context: &ExternalMarketFeedContext,
    token_mint: &str,
    timestamp_ms: i64,
    price: Decimal,
) -> anyhow::Result<()> {
    for interval_ms in OHLC_INTERVALS_MS {
        let trading_cache = context
            .trading_cache
            .as_ref()
            .expect("feed message handling requires trading cache");
        let current = trading_cache
            .external_live_current_ohlc
            .get_current_candle(token_mint, interval_ms)
            .await?;
        let next = next_live_current_candle(current, interval_ms, timestamp_ms, price);
        trading_cache
            .external_live_current_ohlc
            .set_current_candle(token_mint, interval_ms, &next)
            .await?;
    }

    Ok(())
}

async fn handle_primary_message(
    context: &ExternalMarketFeedContext,
    payload: &Value,
) -> anyhow::Result<()> {
    let data = payload.get("data").unwrap_or(payload);
    let token_mint = data
        .get("tokenAddress")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    if token_mint.is_empty() {
        return Ok(());
    }

    let price_usd = read_decimal_str(data, &["price", "usd"]).unwrap_or_else(|| "0".to_string());
    let market_cap_usd =
        read_decimal_str(data, &["marketCap", "usd"]).unwrap_or_else(|| "0".to_string());
    let quote_token = data
        .get("quoteToken")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let price_sol = if quote_token == WSOL_MINT {
        read_decimal_str(data, &["price", "quote"])
    } else {
        None
    };
    let updated_at_ms =
        read_i64(data, &["lastUpdated"]).unwrap_or_else(|| chrono::Utc::now().timestamp_millis());

    if let Ok(price) = Decimal::from_str(&price_usd) {
        if price > Decimal::ZERO {
            publish_live_ohlc_price(context, &token_mint, updated_at_ms, price).await?;
        }
    }

    publish_token_details(
        context,
        &token_mint,
        price_sol,
        price_usd,
        Some(market_cap_usd),
        read_decimal_str(data, &["events", "24h", "priceChangePercentage"])
            .or_else(|| read_decimal_str(data, &["events", "24h", "price_change_percentage"]))
            .or_else(|| read_decimal_str(data, &["priceChanges", "24h"]))
            .or_else(|| read_decimal_str(data, &["priceChange", "24h"]))
            .or_else(|| read_decimal_str(data, &["priceChange24h"]))
            .or_else(|| read_decimal_str(data, &["price_change_24h"])),
        updated_at_ms,
    )
    .await
}

async fn publish_token_details(
    context: &ExternalMarketFeedContext,
    token_mint: &str,
    price_sol: Option<String>,
    price_usd: String,
    market_cap_usd: Option<String>,
    price_change_pct_24h: Option<String>,
    updated_at_ms: i64,
) -> anyhow::Result<()> {
    let trading_cache = context
        .trading_cache
        .as_ref()
        .expect("feed message handling requires trading cache");
    let prior = trading_cache
        .get_token_details(token_mint)
        .await
        .ok()
        .flatten();
    let sol_usd_price =
        get_sol_price_usd(context.cache_client.as_deref(), "external_live_token").await;
    let derived_price_sol = price_sol.or_else(|| {
        if sol_usd_price.is_finite() && sol_usd_price > 0.0 {
            let price_usd = Decimal::from_str(&price_usd).ok()?;
            let sol_usd = Decimal::from_str(&sol_usd_price.to_string()).ok()?;
            if sol_usd <= Decimal::ZERO {
                return None;
            }
            Some((price_usd / sol_usd).normalize().to_string())
        } else {
            None
        }
    });

    let details = CachedTokenDetails {
        token_mint: token_mint.to_string(),
        price_usd,
        price_sol: derived_price_sol
            .or_else(|| {
                prior
                    .as_ref()
                    .and_then(|details| Some(details.price_sol.clone()))
            })
            .unwrap_or_default(),
        market_cap_usd: market_cap_usd
            .or_else(|| prior.as_ref().map(|details| details.market_cap_usd.clone()))
            .unwrap_or_else(|| "0".to_string()),
        ath_usd: prior.as_ref().and_then(|details| details.ath_usd.clone()),
        price_change_pct_24h: price_change_pct_24h
            .or_else(|| {
                prior
                    .as_ref()
                    .map(|details| details.price_change_pct_24h.clone())
            })
            .unwrap_or_else(|| "0".to_string()),
        updated_at: updated_at_ms,
    };
    trading_cache
        .token_details
        .set_and_publish(&details)
        .await?;
    Ok(())
}

fn room_tx(token_mint: &str) -> String {
    format!("transaction:{token_mint}")
}

fn room_primary(token_mint: &str) -> String {
    format!("token:{token_mint}:primary")
}

fn read_i64(value: &Value, path: &[&str]) -> Option<i64> {
    let mut current = value;
    for key in path {
        current = current.get(*key)?;
    }
    current
        .as_i64()
        .or_else(|| current.as_u64().map(|value| value as i64))
        .or_else(|| current.as_f64().map(|value| value as i64))
}

fn read_decimal_str(value: &Value, path: &[&str]) -> Option<String> {
    let mut current = value;
    for key in path {
        current = current.get(*key)?;
    }
    if let Some(text) = current.as_str() {
        return Some(text.to_string());
    }
    if let Some(int) = current.as_i64() {
        return Some(int.to_string());
    }
    if let Some(uint) = current.as_u64() {
        return Some(uint.to_string());
    }
    current.as_f64().map(|value| value.to_string())
}

fn derive_price_sol(amount_sol: &str, amount_token: &str) -> Option<String> {
    let sol = Decimal::from_str(amount_sol).ok()?;
    let token = Decimal::from_str(amount_token).ok()?;
    if token.is_zero() {
        return None;
    }
    Some((sol / token).to_string())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{
        datastream_credentials_configured, derive_price_sol, external_live_mode,
        next_live_current_candle, reconnect_delay_for_streak,
        redact_solana_tracker_datastream_ws_url, resolve_solana_tracker_datastream_ws_url,
        room_primary, run_external_feed_session, DesiredFeeds, ExternalLiveMode,
        ExternalMarketFeedContext,
    };
    use crate::chart_metrics::ChartMetrics;
    use cache::modules::ohlc_cache::CachedOhlcCandle;
    use futures::StreamExt;
    use rust_decimal::Decimal;
    use std::sync::Arc;
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, connect_async, tungstenite::Message};

    #[test]
    fn derive_price_sol_divides_volume_by_amount() {
        assert_eq!(derive_price_sol("10", "2").as_deref(), Some("5"));
    }

    #[test]
    fn room_primary_uses_token_primary_room() {
        assert_eq!(room_primary("mint"), "token:mint:primary");
    }

    #[test]
    fn datastream_ws_url_prefers_dedicated_key_over_legacy_http_key() {
        unsafe {
            std::env::remove_var("SOLANA_TRACKER_DATASTREAM_WS_URL");
            std::env::set_var("SOLANA_TRACKER_DATASTREAM_KEY", "stream-key");
            std::env::set_var("SOLANA_TRACKER_WS_URL", "wss://legacy.example/ws");
            std::env::set_var("SOLANA_TRACKER_API_KEY", "http-key");
        }

        assert_eq!(
            resolve_solana_tracker_datastream_ws_url(),
            "wss://datastream.solanatracker.io/stream-key"
        );

        unsafe {
            std::env::remove_var("SOLANA_TRACKER_DATASTREAM_KEY");
            std::env::remove_var("SOLANA_TRACKER_WS_URL");
            std::env::remove_var("SOLANA_TRACKER_API_KEY");
        }
    }

    #[test]
    fn datastream_ws_url_redacts_embedded_key_in_logs() {
        assert_eq!(
            redact_solana_tracker_datastream_ws_url("wss://datastream.solanatracker.io/secret"),
            "wss://datastream.solanatracker.io/<redacted>"
        );
    }

    #[test]
    fn external_live_mode_defaults_to_rest_poll_without_dedicated_datastream_config() {
        unsafe {
            std::env::remove_var("EXTERNAL_LIVE_MODE");
            std::env::remove_var("SOLANA_TRACKER_DATASTREAM_KEY");
            std::env::remove_var("SOLANA_TRACKER_DATASTREAM_WS_URL");
        }

        assert!(!datastream_credentials_configured());
        assert_eq!(external_live_mode(), ExternalLiveMode::RestPoll);
    }

    #[test]
    fn external_live_mode_auto_uses_datastream_when_dedicated_key_exists() {
        unsafe {
            std::env::remove_var("EXTERNAL_LIVE_MODE");
            std::env::set_var("SOLANA_TRACKER_DATASTREAM_KEY", "stream-key");
            std::env::remove_var("SOLANA_TRACKER_DATASTREAM_WS_URL");
        }

        assert!(datastream_credentials_configured());
        assert_eq!(external_live_mode(), ExternalLiveMode::Datastream);

        unsafe {
            std::env::remove_var("SOLANA_TRACKER_DATASTREAM_KEY");
        }
    }

    #[test]
    fn reconnect_delay_grows_for_repeated_immediate_closes() {
        assert_eq!(reconnect_delay_for_streak(0), Duration::from_secs(3));
        assert_eq!(reconnect_delay_for_streak(2), Duration::from_secs(10));
        assert_eq!(reconnect_delay_for_streak(5), Duration::from_secs(30));
    }

    #[test]
    fn next_live_current_candle_rolls_forward_and_preserves_zero_volume_shape() {
        let seed = CachedOhlcCandle {
            bucket_ts: 120_000,
            open: "123.45".to_string(),
            high: "123.45".to_string(),
            low: "123.45".to_string(),
            close: "123.45".to_string(),
            volume: "0".to_string(),
            vwap: "123.45".to_string(),
            trade_count: 0,
            pending_volume: String::new(),
            pending_trade_count: 0,
        };

        let updated = next_live_current_candle(
            Some(seed),
            60_000,
            121_000,
            Decimal::from_str_exact("130").expect("decimal"),
        );

        assert_eq!(updated.bucket_ts, 120_000);
        assert_eq!(updated.open, "123.45");
        assert_eq!(updated.high, "130");
        assert_eq!(updated.low, "123.45");
        assert_eq!(updated.close, "130");
        assert_eq!(updated.volume, "0");
    }

    #[tokio::test]
    async fn feed_session_joins_transaction_and_primary_rooms_immediately() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind listener");
        let addr = listener.local_addr().expect("listener addr");

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept stream");
            let mut ws = accept_async(stream).await.expect("accept websocket");
            let mut messages = Vec::new();
            for _ in 0..2 {
                match ws
                    .next()
                    .await
                    .expect("next frame")
                    .expect("websocket frame")
                {
                    Message::Text(text) => messages.push(text.to_string()),
                    other => panic!("unexpected frame: {other:?}"),
                }
            }
            ws.close(None).await.expect("close websocket");
            messages
        });

        let (client, _) = connect_async(format!("ws://{addr}"))
            .await
            .expect("connect websocket");
        let context = ExternalMarketFeedContext {
            trading_cache: None,
            chart_metrics: Arc::new(ChartMetrics::new()),
            cache_client: None,
            ws_url: format!("ws://{addr}"),
            enabled: true,
            cleanup_interval_secs: 1,
            leader_lease_ttl_secs: 15,
            worker_id: "test-worker".to_string(),
        };
        let outcome = run_external_feed_session(
            &context,
            client,
            DesiredFeeds {
                tx_tokens: std::iter::once("mint".to_string()).collect(),
                token_tokens: std::iter::once("mint".to_string()).collect(),
            },
        )
        .await
        .expect("feed session outcome");

        let messages = server.await.expect("server task");
        assert!(messages
            .iter()
            .any(|message| message.contains(r#""room":"transaction:mint""#)));
        assert!(messages
            .iter()
            .any(|message| message.contains(r#""room":"token:mint:primary""#)));
        assert!(outcome.immediate_close());
    }
}
