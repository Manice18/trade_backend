use crate::constants::{
    PENDING_TRADE_PAYLOAD_PREFIX, PENDING_TRADE_SIGNATURES, PREFIX_CANONICAL_PUBLIC_FAST_PATH,
    PREFIX_EXTERNAL_FEED_INDEX, PREFIX_EXTERNAL_FEED_INTEREST, PREFIX_PROCESSED,
    PREFIX_RAW_TRADE_EMITTED, PREFIX_TRADE_LATENCY, PREFIX_TRADE_RAIL_SCORE,
    PREFIX_TRADE_SUBMIT_CLAIM, QUEUED_TRADE_ORDERS, TRADE_CONFIRMATION_QUEUE, TTL_PROCESSED_TX,
};
use crate::modules::aggregation_cache::{
    AggregationCache, CachedTokenMetrics, CachedTradeStats, CachedTrader, CachedTrendingToken,
    CachedUserPnl,
};
use crate::modules::external_live_current_ohlc_cache::ExternalLiveCurrentOhlcCache;
use crate::modules::external_ohlc_cache::ExternalOhlcCache;
use crate::modules::ohlc_cache::{CachedOhlcCandle, OhlcCache};
use crate::modules::optimistic_trade_overlay_cache::OptimisticTradeOverlayCache;
use crate::modules::private_optimistic_graph_cache::PrivateOptimisticGraphCache;
use crate::modules::pubsub_dispatcher::{PubSubDispatcher, PubSubDispatcherConfig, Subscription};
use crate::modules::token_details_cache::{
    CachedTokenDetails, TokenDetailsCache, TokenPriceReference,
};
use crate::modules::trade_feed_cache::{CachedTrade, TradeFeedCache};
use crate::RedisHandle;
use anyhow::Result;
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, warn};
use uuid::Uuid;

const DEFAULT_PENDING_SIGNATURE_RETENTION_SECS: u64 = 3600;
const DEFAULT_QUEUED_ORDER_RETENTION_SECS: u64 = 1800;
const DEFAULT_TRADE_LATENCY_TRACE_TTL_SECS: u64 = 6 * 3600;
const DEFAULT_TRADE_RAIL_SCORE_TTL_SECS: u64 = 7 * 24 * 3600;
const DEFAULT_TRADE_RAIL_SCORE_WINDOW: usize = 200;
const PENDING_SIGNATURE_REGISTRY_INDEX: &str = "trade:pending:registries";
const PENDING_SIGNATURE_REGISTRY_PREFIX: &str = "trade:pending";
const CONFIRMATION_SHARD_LEASE_PREFIX: &str = "trade:confirmation:lease";
const HOT_TRADING_SESSION_PREFIX: &str = "trading:hot_session";
const HOT_TRADING_ACTIVE_SESSION_PREFIX: &str = "trading:hot_session_active";
const PREPARED_TRADING_INTENT_PREFIX: &str = "trading:prepared_intent";

fn retention_cutoff_ms(retention_secs: u64) -> i64 {
    let now_ms = chrono::Utc::now().timestamp_millis();
    let retention_ms = (retention_secs.max(1) as i64).saturating_mul(1000);
    now_ms.saturating_sub(retention_ms)
}

fn pending_signature_registry_key(flow_family: &str, shard: u16) -> String {
    format!("{PENDING_SIGNATURE_REGISTRY_PREFIX}:{flow_family}:{shard}")
}

fn confirmation_shard_lease_key(shard: u16) -> String {
    format!("{CONFIRMATION_SHARD_LEASE_PREFIX}:{shard}")
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TradeLatencyTrace {
    pub pipeline: String,
    pub cluster: Option<String>,
    pub token_mint: Option<String>,
    pub quote_id: Option<String>,
    pub route_fingerprint: Option<String>,
    pub expected_out: Option<String>,
    pub provider_quote: Option<Value>,
    pub order_id: Option<String>,
    pub signature: Option<String>,
    pub submit_source: Option<String>,
    pub pending_source: Option<String>,
    pub confirmed_source: Option<String>,
    pub confirmation_source: Option<String>,
    pub confirmation_source_used: Option<String>,
    pub confirmation_registration_source: Option<String>,
    pub confirmation_fallback_delay_ms: Option<u64>,
    pub confirmation_batch_rpc_latency_ms: Option<u64>,
    pub confirmation_signature_age_ms: Option<u64>,
    pub confirmation_registered_before_rpc_send: Option<bool>,
    pub yellowstone_stream_healthy: Option<bool>,
    pub yellowstone_missed_while_healthy: Option<bool>,
    pub build_queue_wait_ms: Option<u64>,
    pub broadcast_queue_wait_ms: Option<u64>,
    pub requested_rail: Option<String>,
    pub broadcast_accepted_rail: Option<String>,
    pub api_received_at_ms: Option<i64>,
    pub quote_completed_at_ms: Option<i64>,
    pub ack_returned_at_ms: Option<i64>,
    pub submit_relayed_at_ms: Option<i64>,
    pub submit_started_at_ms: Option<i64>,
    pub build_completed_at_ms: Option<i64>,
    pub sign_completed_at_ms: Option<i64>,
    pub confirmation_registered_at_ms: Option<i64>,
    pub rpc_sent_at_ms: Option<i64>,
    pub pending_recorded_at_ms: Option<i64>,
    pub shred_first_seen_at_ms: Option<i64>,
    pub yellowstone_first_seen_at_ms: Option<i64>,
    pub rpc_fallback_first_seen_at_ms: Option<i64>,
    pub confirmation_detected_at_ms: Option<i64>,
    pub order_confirmed_at_ms: Option<i64>,
    pub user_confirmed_published_at_ms: Option<i64>,
    pub terminal_publish_attempted_at_ms: Option<i64>,
    pub completed_event_published_at_ms: Option<i64>,
    pub terminal_publish_deferred_at_ms: Option<i64>,
    pub completed_projection_applied_at_ms: Option<i64>,
    pub jito_accepted_at_ms: Option<i64>,
    pub optimistic_applied_at_ms: Option<i64>,
    pub optimistic_reverted_at_ms: Option<i64>,
    pub final_truth_at_ms: Option<i64>,
    pub signature_payload_stale_while_order_pending_visible: Option<bool>,
    pub sla_rejected_at_ms: Option<i64>,
    pub hot_stage_reject_reason: Option<String>,
    pub raw_trade_emitted_at_ms: Option<i64>,
    pub public_trade_published_at_ms: Option<i64>,
    pub public_ohlc_published_at_ms: Option<i64>,
    pub public_token_published_at_ms: Option<i64>,
    pub snapshot_cached_at_ms: Option<i64>,
    pub effective_signer_mode: Option<String>,
    pub signer_fallback_to_privy: Option<bool>,
    pub signer_fallback_reason: Option<String>,
    pub fee_policy_label: Option<String>,
    pub compute_priority_fee_micro_lamports: Option<u64>,
    pub jito_tip_lamports: Option<u64>,
    pub optimistic_state: Option<String>,
    pub jito_bundle_id: Option<String>,
    pub jito_retry_count: Option<u32>,
    #[serde(default)]
    pub jito_retry_reasons: Vec<String>,
    pub jupiter_execute_attempt_count: Option<u32>,
    pub jupiter_execute_final_outcome: Option<String>,
    pub writable_account_set_hash: Option<String>,
    pub final_truth_source: Option<String>,
    pub final_status: Option<String>,
    pub error_message: Option<String>,
    pub updated_at_ms: Option<i64>,
}

impl TradeLatencyTrace {
    pub fn with_pipeline(pipeline: &str) -> Self {
        Self {
            pipeline: pipeline.to_string(),
            cluster: None,
            ..Self::default()
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TradeRailOutcomeSample {
    pub success: bool,
    pub terminal_at_ms: i64,
    pub source: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TradeRailScoreSummary {
    pub rail: String,
    pub sample_count: usize,
    pub success_bps: u16,
    pub last_terminal_at_ms: Option<i64>,
}

pub fn trade_rail_score_key(cluster: &str, rail: &str) -> String {
    format!("{PREFIX_TRADE_RAIL_SCORE}:{cluster}:{rail}")
}

pub fn summarize_trade_rail_outcomes(
    rail: &str,
    samples: &[TradeRailOutcomeSample],
) -> Option<TradeRailScoreSummary> {
    if samples.is_empty() {
        return None;
    }

    let successes = samples.iter().filter(|sample| sample.success).count() as u64;
    let sample_count = samples.len() as u64;
    let success_bps = ((successes * 10_000) / sample_count).min(10_000) as u16;
    let last_terminal_at_ms = samples.iter().map(|sample| sample.terminal_at_ms).max();

    Some(TradeRailScoreSummary {
        rail: rail.to_string(),
        sample_count: samples.len(),
        success_bps,
        last_terminal_at_ms,
    })
}

/// Unified facade for all trading-related cache operations
pub struct TradingCache {
    handle: RedisHandle,
    pub ohlc: OhlcCache,
    pub external_ohlc: ExternalOhlcCache,
    pub external_live_current_ohlc: ExternalLiveCurrentOhlcCache,
    pub trades: TradeFeedCache,
    pub optimistic: OptimisticTradeOverlayCache,
    pub private_optimistic: PrivateOptimisticGraphCache,
    pub aggregations: AggregationCache,
    pub token_details: TokenDetailsCache,
    /// Optional PubSub dispatcher for efficient WebSocket scaling
    dispatcher: Option<Arc<PubSubDispatcher>>,
}

impl TradingCache {
    pub fn pending_signature_registry_key_for_family(flow_family: &str, shard: u16) -> String {
        pending_signature_registry_key(flow_family, shard)
    }

    pub fn confirmation_shard_lease_key(shard: u16) -> String {
        confirmation_shard_lease_key(shard)
    }

    pub fn new(handle: RedisHandle) -> Self {
        Self {
            ohlc: OhlcCache::new(handle.clone()),
            external_ohlc: ExternalOhlcCache::new(handle.clone()),
            external_live_current_ohlc: ExternalLiveCurrentOhlcCache::new(handle.clone()),
            trades: TradeFeedCache::new(handle.clone()),
            optimistic: OptimisticTradeOverlayCache::new(handle.clone()),
            private_optimistic: PrivateOptimisticGraphCache::new(handle.clone()),
            aggregations: AggregationCache::new(handle.clone()),
            token_details: TokenDetailsCache::new(handle.clone()),
            handle,
            dispatcher: None,
        }
    }

    /// Create TradingCache with PubSub dispatcher enabled.
    ///
    /// The dispatcher creates a shared connection for all WebSocket clients,
    /// preventing connection explosion at scale.
    pub async fn new_with_dispatcher(handle: RedisHandle, redis_url: &str) -> Result<Self> {
        let config = PubSubDispatcherConfig::from_env();

        let dispatcher = if config.enabled {
            match PubSubDispatcher::new(redis_url, config).await {
                Ok(d) => {
                    tracing::info!("PubSub dispatcher enabled for TradingCache");
                    Some(Arc::new(d))
                }
                Err(e) => {
                    warn!(error = %e, "Failed to create PubSub dispatcher, falling back to direct connections");
                    None
                }
            }
        } else {
            debug!("PubSub dispatcher disabled via configuration");
            None
        };

        Ok(Self {
            ohlc: OhlcCache::new(handle.clone()),
            external_ohlc: ExternalOhlcCache::new(handle.clone()),
            external_live_current_ohlc: ExternalLiveCurrentOhlcCache::new(handle.clone()),
            trades: TradeFeedCache::new(handle.clone()),
            optimistic: OptimisticTradeOverlayCache::new(handle.clone()),
            private_optimistic: PrivateOptimisticGraphCache::new(handle.clone()),
            aggregations: AggregationCache::new(handle.clone()),
            token_details: TokenDetailsCache::new(handle.clone()),
            handle,
            dispatcher,
        })
    }

    /// Check if PubSub dispatcher is available.
    pub fn has_dispatcher(&self) -> bool {
        self.dispatcher.is_some()
    }

    pub async fn dispatcher_stats(&self) -> Result<Option<crate::modules::DispatcherStats>> {
        let Some(dispatcher) = self.dispatcher.as_ref() else {
            return Ok(None);
        };

        dispatcher.stats().await.map(Some)
    }

    /// Get the underlying Redis handle for direct operations.
    pub fn redis_handle(&self) -> &RedisHandle {
        &self.handle
    }

    pub fn external_feed_interest_key(feed_kind: &str, token_mint: &str) -> String {
        format!("{PREFIX_EXTERNAL_FEED_INTEREST}:{feed_kind}:{token_mint}")
    }

    fn external_feed_index_key(feed_kind: &str) -> String {
        format!("{PREFIX_EXTERNAL_FEED_INDEX}:{feed_kind}")
    }

    pub async fn register_external_feed_lease(
        &self,
        feed_kind: &str,
        token_mint: &str,
        lease_id: &str,
        expires_at_ms: i64,
        lease_ttl_secs: u64,
    ) -> Result<()> {
        let key = Self::external_feed_interest_key(feed_kind, token_mint);
        let index_key = Self::external_feed_index_key(feed_kind);
        let mut conn = self.handle.get_connection().await?;
        let _: () = redis::pipe()
            .zadd(&key, lease_id, expires_at_ms as f64)
            .expire(&key, (lease_ttl_secs.max(1) * 2) as i64)
            .zadd(&index_key, token_mint, expires_at_ms as f64)
            .expire(&index_key, (lease_ttl_secs.max(1) * 4) as i64)
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    pub async fn remove_external_feed_lease(
        &self,
        feed_kind: &str,
        token_mint: &str,
        lease_id: &str,
    ) -> Result<()> {
        let key = Self::external_feed_interest_key(feed_kind, token_mint);
        let mut conn = self.handle.get_connection().await?;
        let _: () = conn.zrem(key, lease_id).await?;
        Ok(())
    }

    pub async fn list_external_feed_tokens(
        &self,
        feed_kind: &str,
        now_ms: i64,
    ) -> Result<Vec<String>> {
        let index_key = Self::external_feed_index_key(feed_kind);
        let mut conn = self.handle.get_connection().await?;
        let tokens: Vec<String> = redis::cmd("ZRANGEBYSCORE")
            .arg(&index_key)
            .arg(now_ms as f64)
            .arg("+inf")
            .query_async(&mut conn)
            .await
            .unwrap_or_default();
        Ok(tokens)
    }

    pub async fn prune_external_feed_token(
        &self,
        feed_kind: &str,
        token_mint: &str,
        now_ms: i64,
    ) -> Result<usize> {
        let key = Self::external_feed_interest_key(feed_kind, token_mint);
        let index_key = Self::external_feed_index_key(feed_kind);
        let mut conn = self.handle.get_connection().await?;
        let _: () = redis::cmd("ZREMRANGEBYSCORE")
            .arg(&key)
            .arg("-inf")
            .arg(now_ms as f64)
            .query_async(&mut conn)
            .await?;
        let count: isize = conn.zcard(&key).await.unwrap_or(0);
        if count <= 0 {
            let _: () = redis::pipe()
                .del(&key)
                .zrem(&index_key, token_mint)
                .query_async(&mut conn)
                .await?;
        }
        Ok(count.max(0) as usize)
    }

    pub fn trade_latency_key(namespace: &str, identifier: &str) -> String {
        format!("{PREFIX_TRADE_LATENCY}:{namespace}:{identifier}")
    }

    pub async fn store_trade_latency_trace(
        &self,
        key: &str,
        trace: &TradeLatencyTrace,
        ttl_seconds: u64,
    ) -> Result<()> {
        let mut conn = self.handle.get_connection().await?;
        let serialized = serde_json::to_string(trace)?;
        let _: () = conn.set_ex(key, serialized, ttl_seconds.max(1)).await?;
        Ok(())
    }

    pub async fn get_trade_latency_trace(&self, key: &str) -> Result<Option<TradeLatencyTrace>> {
        let mut conn = self.handle.get_connection().await?;
        let value: Option<String> = conn.get(key).await?;
        match value {
            Some(json) => Ok(serde_json::from_str(&json).ok()),
            None => Ok(None),
        }
    }

    pub async fn update_trade_latency_trace<F>(
        &self,
        key: &str,
        update: F,
    ) -> Result<TradeLatencyTrace>
    where
        F: FnOnce(&mut TradeLatencyTrace),
    {
        let ttl_seconds = DEFAULT_TRADE_LATENCY_TRACE_TTL_SECS;
        let mut trace = self.get_trade_latency_trace(key).await?.unwrap_or_default();
        update(&mut trace);
        trace.updated_at_ms = Some(chrono::Utc::now().timestamp_millis());
        self.store_trade_latency_trace(key, &trace, ttl_seconds)
            .await?;
        Ok(trace)
    }

    pub async fn append_trade_rail_outcome(
        &self,
        cluster: &str,
        rail: &str,
        sample: &TradeRailOutcomeSample,
    ) -> Result<()> {
        let key = trade_rail_score_key(cluster, rail);
        let serialized = serde_json::to_string(sample)?;
        let mut conn = self.handle.get_connection().await?;
        let _: () = redis::pipe()
            .lpush(&key, &serialized)
            .ltrim(&key, 0, (DEFAULT_TRADE_RAIL_SCORE_WINDOW as isize) - 1)
            .expire(&key, DEFAULT_TRADE_RAIL_SCORE_TTL_SECS as i64)
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    pub async fn get_trade_rail_outcomes(
        &self,
        cluster: &str,
        rail: &str,
        limit: usize,
    ) -> Result<Vec<TradeRailOutcomeSample>> {
        let key = trade_rail_score_key(cluster, rail);
        let mut conn = self.handle.get_connection().await?;
        let raw: Vec<String> = conn
            .lrange(&key, 0, (limit.max(1) as isize) - 1)
            .await
            .unwrap_or_default();
        Ok(raw
            .into_iter()
            .filter_map(|entry| serde_json::from_str::<TradeRailOutcomeSample>(&entry).ok())
            .collect())
    }

    pub async fn get_trade_rail_score_summary(
        &self,
        cluster: &str,
        rail: &str,
    ) -> Result<Option<TradeRailScoreSummary>> {
        let samples = self
            .get_trade_rail_outcomes(cluster, rail, DEFAULT_TRADE_RAIL_SCORE_WINDOW)
            .await?;
        Ok(summarize_trade_rail_outcomes(rail, &samples))
    }

    /// Subscribe to OHLC updates using the most efficient method available.
    ///
    /// If dispatcher is enabled, uses shared connection. Otherwise falls back
    /// to direct Redis PubSub connection (legacy behavior).
    pub async fn subscribe_ohlc(
        &self,
        token_mint: &str,
        interval_ms: i64,
    ) -> Result<OhlcSubscription> {
        let channel = OhlcCache::channel_name(token_mint, interval_ms);

        if let Some(ref dispatcher) = self.dispatcher {
            // Use efficient dispatcher (shared connection)
            let subscription = dispatcher.subscribe(&channel).await?;
            Ok(OhlcSubscription::Dispatcher(subscription))
        } else {
            // Fall back to direct connection (legacy)
            let pubsub = self.ohlc.subscribe(token_mint, interval_ms).await?;
            Ok(OhlcSubscription::Direct(pubsub))
        }
    }

    pub async fn subscribe_external_live_current_ohlc(
        &self,
        token_mint: &str,
        interval_ms: i64,
    ) -> Result<OhlcSubscription> {
        let channel = ExternalLiveCurrentOhlcCache::channel_name(token_mint, interval_ms);

        if let Some(ref dispatcher) = self.dispatcher {
            let subscription = dispatcher.subscribe(&channel).await?;
            Ok(OhlcSubscription::Dispatcher(subscription))
        } else {
            let mut pubsub = self.handle.get_pubsub().await?;
            pubsub.subscribe(&channel).await?;
            Ok(OhlcSubscription::Direct(pubsub))
        }
    }

    /// Subscribe to token details updates using the most efficient method available.
    ///
    /// If dispatcher is enabled, uses shared connection. Otherwise falls back
    /// to direct Redis PubSub connection (legacy behavior).
    pub async fn subscribe_token_details(
        &self,
        token_mint: &str,
    ) -> Result<TokenDetailsSubscription> {
        let channel = TokenDetailsCache::channel_name(token_mint);

        if let Some(ref dispatcher) = self.dispatcher {
            // Use efficient dispatcher (shared connection)
            let subscription = dispatcher.subscribe(&channel).await?;
            Ok(TokenDetailsSubscription::Dispatcher(subscription))
        } else {
            // Fall back to direct connection (legacy)
            let pubsub = self.token_details.subscribe(token_mint).await?;
            Ok(TokenDetailsSubscription::Direct(pubsub))
        }
    }

    /// Get cached token details for a token
    pub async fn get_token_details(&self, token_mint: &str) -> Result<Option<CachedTokenDetails>> {
        self.token_details.get(token_mint).await
    }

    /// Get 24h reference price for a token
    pub async fn get_price_reference(
        &self,
        token_mint: &str,
    ) -> Result<Option<TokenPriceReference>> {
        self.token_details.get_price_reference(token_mint).await
    }

    /// Set 24h reference price for a token
    pub async fn set_price_reference(&self, token_mint: &str, price_sol: &str) -> Result<()> {
        self.token_details
            .set_price_reference(token_mint, price_sol)
            .await
    }

    /// Check if transaction was already processed (idempotency)
    pub async fn is_processed(&self, transaction_hash: &str) -> Result<bool> {
        let key = format!("{PREFIX_PROCESSED}:{transaction_hash}");
        let mut conn = self.handle.get_connection().await?;
        let exists: bool = conn.exists(&key).await?;
        Ok(exists)
    }

    /// Mark transaction as processed (SETNX with TTL)
    pub async fn mark_processed(&self, transaction_hash: &str) -> Result<bool> {
        let key = format!("{PREFIX_PROCESSED}:{transaction_hash}");
        let mut conn = self.handle.get_connection().await?;

        // SETNX returns true if key was set (not already exists)
        let was_set: bool = conn.set_nx(&key, "1").await?;
        if was_set {
            let _: () = conn.expire(&key, TTL_PROCESSED_TX as i64).await?;
        }

        Ok(was_set)
    }

    /// Mark transaction as processed with custom TTL
    pub async fn mark_processed_with_ttl(
        &self,
        transaction_hash: &str,
        ttl_seconds: u64,
    ) -> Result<bool> {
        let key = format!("{PREFIX_PROCESSED}:{transaction_hash}");
        let mut conn = self.handle.get_connection().await?;

        // SETNX returns true if key was set (not already exists)
        let was_set: bool = conn.set_nx(&key, "1").await?;
        if was_set {
            let _: () = conn.expire(&key, ttl_seconds as i64).await?;
        }

        Ok(was_set)
    }

    /// Mark a confirmed raw trade event as emitted.
    /// Uses a dedicated prefix so it does not interfere with downstream idempotency keys.
    pub async fn mark_raw_trade_emitted(
        &self,
        transaction_hash: &str,
        ttl_seconds: u64,
    ) -> Result<bool> {
        let key = format!("{PREFIX_RAW_TRADE_EMITTED}:{transaction_hash}");
        let mut conn = self.handle.get_connection().await?;
        let was_set: bool = conn.set_nx(&key, "1").await?;
        if was_set {
            let _: () = conn.expire(&key, ttl_seconds as i64).await?;
        }
        Ok(was_set)
    }

    pub async fn is_raw_trade_emitted(&self, transaction_hash: &str) -> Result<bool> {
        let key = format!("{PREFIX_RAW_TRADE_EMITTED}:{transaction_hash}");
        let mut conn = self.handle.get_connection().await?;
        let exists: bool = conn.exists(&key).await?;
        Ok(exists)
    }

    pub async fn mark_canonical_public_fast_path(
        &self,
        transaction_hash: &str,
        ttl_seconds: u64,
    ) -> Result<bool> {
        let key = format!("{PREFIX_CANONICAL_PUBLIC_FAST_PATH}:{transaction_hash}");
        let mut conn = self.handle.get_connection().await?;
        let was_set: bool = conn.set_nx(&key, "1").await?;
        if was_set {
            let _: () = conn.expire(&key, ttl_seconds.max(1) as i64).await?;
        }
        Ok(was_set)
    }

    pub async fn is_canonical_public_fast_path(&self, transaction_hash: &str) -> Result<bool> {
        let key = format!("{PREFIX_CANONICAL_PUBLIC_FAST_PATH}:{transaction_hash}");
        let mut conn = self.handle.get_connection().await?;
        let exists: bool = conn.exists(&key).await?;
        Ok(exists)
    }

    // ========== Idempotency Methods ==========

    /// Store idempotent result for a trade request.
    /// Key format: "idem:{user_id}:{idempotency_key}"
    /// This caches the response so duplicate requests return the same result.
    pub async fn set_idempotent_result(
        &self,
        key: &str,
        response: &serde_json::Value,
        ttl: std::time::Duration,
    ) -> Result<()> {
        let mut conn = self.handle.get_connection().await?;
        let serialized = serde_json::to_string(response)?;
        // Atomic set with expiry to avoid keys without TTL if the process crashes mid-pipeline.
        let ttl_secs: u64 = ttl.as_secs();
        if ttl_secs == 0 {
            warn!(key = %key, "set_idempotent_result called with ttl=0s; storing without expiry");
            let _: () = conn.set(key, serialized).await?;
        } else {
            let _: () = conn.set_ex(key, serialized, ttl_secs).await?;
        }
        debug!(key = %key, ttl_secs = %ttl.as_secs(), "Cached idempotent result");
        Ok(())
    }

    /// Get cached idempotent result for a trade request.
    /// Returns Some(response) if a cached result exists, None otherwise.
    pub async fn get_idempotent_result(&self, key: &str) -> Result<Option<serde_json::Value>> {
        let mut conn = self.handle.get_connection().await?;
        let result: Option<String> = conn.get(key).await?;
        match result {
            Some(json) => {
                debug!(key = %key, "Found cached idempotent result");
                Ok(serde_json::from_str(&json).ok())
            }
            None => Ok(None),
        }
    }

    /// Try to acquire an idempotency lock (to prevent concurrent duplicate executions).
    ///
    /// Returns `true` if the lock was acquired, `false` if it's already held.
    pub async fn try_acquire_idempotency_lock(
        &self,
        lock_key: &str,
        ttl: std::time::Duration,
    ) -> Result<bool> {
        let mut conn = self.handle.get_connection().await?;
        let ttl_secs: u64 = ttl.as_secs().max(1);

        // Use Redis SET with NX + EX for atomic lock acquisition and expiry.
        // Equivalent to: SET lock_key "1" NX EX ttl_secs
        let resp: Option<String> = redis::cmd("SET")
            .arg(lock_key)
            .arg("1")
            .arg("NX")
            .arg("EX")
            .arg(ttl_secs)
            .query_async(&mut conn)
            .await?;

        Ok(resp.is_some())
    }

    /// Release an idempotency lock (best-effort).
    pub async fn release_idempotency_lock(&self, lock_key: &str) -> Result<()> {
        let mut conn = self.handle.get_connection().await?;
        let _: () = conn.del(lock_key).await?;
        Ok(())
    }

    pub fn trade_submit_claim_key(order_id: &str) -> String {
        format!("{PREFIX_TRADE_SUBMIT_CLAIM}:{order_id}")
    }

    pub async fn try_acquire_trade_submit_claim(
        &self,
        order_id: &str,
        ttl: std::time::Duration,
    ) -> Result<bool> {
        self.try_acquire_idempotency_lock(&Self::trade_submit_claim_key(order_id), ttl)
            .await
    }

    pub async fn release_trade_submit_claim(&self, order_id: &str) -> Result<()> {
        self.release_idempotency_lock(&Self::trade_submit_claim_key(order_id))
            .await
    }

    // ========== Hot trading sessions / prepared intents ==========

    fn hot_trading_session_key(session_id: &str) -> String {
        format!("{HOT_TRADING_SESSION_PREFIX}:{session_id}")
    }

    fn active_hot_trading_session_key(user_id: Uuid) -> String {
        format!("{HOT_TRADING_ACTIVE_SESSION_PREFIX}:{user_id}")
    }

    fn prepared_trading_intent_key(intent_id: &str) -> String {
        format!("{PREPARED_TRADING_INTENT_PREFIX}:{intent_id}")
    }

    pub async fn store_hot_trading_session(
        &self,
        session_id: &str,
        payload: &serde_json::Value,
        ttl_seconds: u64,
    ) -> Result<()> {
        let key = Self::hot_trading_session_key(session_id);
        let mut conn = self.handle.get_connection().await?;
        let json = serde_json::to_string(payload)?;
        let _: () = redis::cmd("SET")
            .arg(&key)
            .arg(json)
            .arg("EX")
            .arg(ttl_seconds.max(1) as i64)
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    pub async fn get_hot_trading_session(
        &self,
        session_id: &str,
    ) -> Result<Option<serde_json::Value>> {
        let key = Self::hot_trading_session_key(session_id);
        let mut conn = self.handle.get_connection().await?;
        let value: Option<String> = conn.get(&key).await?;
        Ok(value.and_then(|json| serde_json::from_str(&json).ok()))
    }

    pub async fn remove_hot_trading_session(&self, session_id: &str) -> Result<()> {
        let key = Self::hot_trading_session_key(session_id);
        let mut conn = self.handle.get_connection().await?;
        let _: () = conn.del(&key).await?;
        Ok(())
    }

    pub async fn set_active_hot_trading_session(
        &self,
        user_id: Uuid,
        session_id: &str,
        ttl_seconds: u64,
    ) -> Result<()> {
        let key = Self::active_hot_trading_session_key(user_id);
        let mut conn = self.handle.get_connection().await?;
        let _: () = redis::cmd("SET")
            .arg(&key)
            .arg(session_id)
            .arg("EX")
            .arg(ttl_seconds.max(1) as i64)
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    pub async fn get_active_hot_trading_session(&self, user_id: Uuid) -> Result<Option<String>> {
        let key = Self::active_hot_trading_session_key(user_id);
        let mut conn = self.handle.get_connection().await?;
        let value: Option<String> = conn.get(&key).await?;
        Ok(value)
    }

    pub async fn clear_active_hot_trading_session(&self, user_id: Uuid) -> Result<()> {
        let key = Self::active_hot_trading_session_key(user_id);
        let mut conn = self.handle.get_connection().await?;
        let _: () = conn.del(&key).await?;
        Ok(())
    }

    pub async fn store_prepared_trading_intent(
        &self,
        intent_id: &str,
        payload: &serde_json::Value,
        ttl_seconds: u64,
    ) -> Result<()> {
        let key = Self::prepared_trading_intent_key(intent_id);
        let mut conn = self.handle.get_connection().await?;
        let json = serde_json::to_string(payload)?;
        let _: () = redis::cmd("SET")
            .arg(&key)
            .arg(json)
            .arg("EX")
            .arg(ttl_seconds.max(1) as i64)
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    pub async fn get_prepared_trading_intent(
        &self,
        intent_id: &str,
    ) -> Result<Option<serde_json::Value>> {
        let key = Self::prepared_trading_intent_key(intent_id);
        let mut conn = self.handle.get_connection().await?;
        let value: Option<String> = conn.get(&key).await?;
        Ok(value.and_then(|json| serde_json::from_str(&json).ok()))
    }

    pub async fn remove_prepared_trading_intent(&self, intent_id: &str) -> Result<()> {
        let key = Self::prepared_trading_intent_key(intent_id);
        let mut conn = self.handle.get_connection().await?;
        let _: () = conn.del(&key).await?;
        Ok(())
    }

    // ========== Convenience methods that delegate to sub-caches ==========

    /// Get candles from Redis ZSET (legacy, for backward compatibility)
    pub async fn get_ohlc_candles(
        &self,
        token_mint: &str,
        interval_ms: i64,
        limit: isize,
    ) -> Result<Vec<CachedOhlcCandle>> {
        self.ohlc.get_candles(token_mint, interval_ms, limit).await
    }

    /// Get the current (in-progress) candle from Redis
    /// This returns a single candle that is being actively updated
    pub async fn get_current_ohlc_candle(
        &self,
        token_mint: &str,
        interval_ms: i64,
    ) -> Result<Option<CachedOhlcCandle>> {
        self.ohlc.get_current_candle(token_mint, interval_ms).await
    }

    pub async fn get_recent_trades(
        &self,
        token_mint: &str,
        limit: isize,
    ) -> Result<Vec<CachedTrade>> {
        self.trades.get_recent_trades(token_mint, limit).await
    }

    pub async fn get_token_metrics(&self, token_mint: &str) -> Result<Option<CachedTokenMetrics>> {
        self.aggregations.get_token_metrics(token_mint).await
    }

    pub async fn get_trending(
        &self,
        timeframe: &str,
        limit: isize,
    ) -> Result<Vec<CachedTrendingToken>> {
        self.aggregations.get_trending(timeframe, limit).await
    }

    pub async fn get_top_traders(&self, limit: isize) -> Result<Vec<CachedTrader>> {
        self.aggregations.get_top_traders(limit).await
    }

    pub async fn get_trade_stats(&self, timeframe: &str) -> Result<Option<CachedTradeStats>> {
        self.aggregations.get_trade_stats(timeframe).await
    }

    pub async fn get_user_pnl(&self, user_address: &str) -> Result<Option<CachedUserPnl>> {
        self.aggregations.get_user_pnl(user_address).await
    }

    // ========== Order Correlation (Phase 2 Prep) ==========

    /// Store pending order for later correlation
    /// This maps order_id -> transaction metadata so we can correlate when confirmed
    /// Phase 2: Used when backend submits trades to track pending orders
    pub async fn store_pending_order(
        &self,
        order_id: &str,
        user_address: &str,
        token_mint: &str,
        ttl_seconds: u64,
    ) -> Result<()> {
        let key = format!("pending_order:{order_id}");
        let mut conn = self.handle.get_connection().await?;

        let value = serde_json::json!({
            "user_address": user_address,
            "token_mint": token_mint,
            "created_at": chrono::Utc::now().timestamp_millis(),
        });

        let _: () = redis::pipe()
            .set(&key, serde_json::to_string(&value)?)
            .expire(&key, ttl_seconds as i64)
            .query_async(&mut conn)
            .await?;

        Ok(())
    }

    // ========== Per-user in-flight trade tracking ==========

    /// Add an in-flight trade marker for a user.
    ///
    /// Uses a sorted set with timestamp scores so stale markers can be pruned.
    pub async fn add_user_inflight(
        &self,
        user_id: Uuid,
        inflight_id: &str,
        ttl_seconds: u64,
    ) -> Result<()> {
        self.add_user_inflight_for_family(user_id, inflight_id, ttl_seconds, None)
            .await
    }

    pub async fn add_user_inflight_for_family(
        &self,
        user_id: Uuid,
        inflight_id: &str,
        ttl_seconds: u64,
        flow_family: Option<&str>,
    ) -> Result<()> {
        let mut keys = vec![format!("trading:user_inflight:{user_id}")];
        if let Some(flow_family) = flow_family.filter(|value| !value.is_empty()) {
            keys.push(format!("trading:user_inflight:{user_id}:{flow_family}"));
        }
        let now_ms = chrono::Utc::now().timestamp_millis();
        let min_valid_score = now_ms - (ttl_seconds as i64 * 1000);
        let mut conn = self.handle.get_connection().await?;
        let mut pipe = redis::pipe();
        for key in keys {
            pipe.cmd("ZADD")
                .arg(&key)
                .arg(now_ms)
                .arg(inflight_id)
                .ignore()
                .cmd("ZREMRANGEBYSCORE")
                .arg(&key)
                .arg("-inf")
                .arg(min_valid_score)
                .ignore()
                .cmd("EXPIRE")
                .arg(&key)
                .arg(ttl_seconds.max(1) as i64)
                .ignore();
        }
        let _: () = pipe.query_async(&mut conn).await?;

        Ok(())
    }

    /// Remove an in-flight trade marker for a user.
    pub async fn remove_user_inflight(&self, user_id: Uuid, inflight_id: &str) -> Result<()> {
        let keys = [
            format!("trading:user_inflight:{user_id}"),
            format!("trading:user_inflight:{user_id}:stm_hot"),
            format!("trading:user_inflight:{user_id}:stm_cold"),
            format!("trading:user_inflight:{user_id}:jupiter_managed"),
        ];
        let mut conn = self.handle.get_connection().await?;
        let mut pipe = redis::pipe();
        for key in keys {
            pipe.cmd("ZREM").arg(&key).arg(inflight_id).ignore();
        }
        let _: () = pipe.query_async(&mut conn).await?;
        Ok(())
    }

    /// Get current in-flight trade count for a user after pruning stale markers.
    pub async fn get_user_inflight_count(&self, user_id: Uuid, ttl_seconds: u64) -> Result<u64> {
        self.get_user_inflight_count_for_family(user_id, ttl_seconds, None)
            .await
    }

    pub async fn get_user_inflight_count_for_family(
        &self,
        user_id: Uuid,
        ttl_seconds: u64,
        flow_family: Option<&str>,
    ) -> Result<u64> {
        let key = match flow_family.filter(|value| !value.is_empty()) {
            Some(flow_family) => format!("trading:user_inflight:{user_id}:{flow_family}"),
            None => format!("trading:user_inflight:{user_id}"),
        };
        let now_ms = chrono::Utc::now().timestamp_millis();
        let min_valid_score = now_ms - (ttl_seconds as i64 * 1000);
        let mut conn = self.handle.get_connection().await?;

        let _: () = redis::cmd("ZREMRANGEBYSCORE")
            .arg(&key)
            .arg("-inf")
            .arg(min_valid_score)
            .query_async(&mut conn)
            .await?;

        let count: u64 = redis::cmd("ZCARD").arg(&key).query_async(&mut conn).await?;
        Ok(count)
    }

    /// Store mapping from expected transaction hash to order_id
    /// Phase 2: After signing, frontend tells us the tx hash so we can correlate
    pub async fn map_tx_to_order(
        &self,
        transaction_hash: &str,
        order_id: &str,
        ttl_seconds: u64,
    ) -> Result<()> {
        let key = format!("tx_order:{transaction_hash}");
        let mut conn = self.handle.get_connection().await?;

        let _: () = redis::pipe()
            .set(&key, order_id)
            .expire(&key, ttl_seconds as i64)
            .query_async(&mut conn)
            .await?;

        Ok(())
    }

    /// Lookup order_id by transaction hash
    /// Phase 2: Transformer uses this to get the original order_id for confirmed trades
    pub async fn lookup_order_by_tx(&self, transaction_hash: &str) -> Result<Option<String>> {
        let key = format!("tx_order:{transaction_hash}");
        let mut conn = self.handle.get_connection().await?;

        let order_id: Option<String> = conn.get(&key).await?;
        Ok(order_id)
    }

    /// Get pending order details by order_id
    pub async fn get_pending_order(&self, order_id: &str) -> Result<Option<serde_json::Value>> {
        let key = format!("pending_order:{order_id}");
        let mut conn = self.handle.get_connection().await?;

        let value: Option<String> = conn.get(&key).await?;
        match value {
            Some(json) => Ok(serde_json::from_str(&json).ok()),
            None => Ok(None),
        }
    }

    /// Remove pending order after confirmation or failure
    pub async fn remove_pending_order(&self, order_id: &str) -> Result<()> {
        let key = format!("pending_order:{order_id}");
        let mut conn = self.handle.get_connection().await?;
        let _: () = conn.del(&key).await?;
        Ok(())
    }

    // ========== User Channel Pub/Sub ==========

    /// Subscribe to a user-specific channel (balance or transactions).
    ///
    /// Returns a Redis PubSub connection subscribed to the given channel.
    /// Used by WebSocket handlers to receive real-time updates for user data.
    pub async fn subscribe_user_channel(&self, channel: &str) -> Result<redis::aio::PubSub> {
        let mut pubsub = self.handle.get_pubsub().await?;
        pubsub.subscribe(channel).await?;
        debug!(channel = %channel, "Subscribed to user channel");
        Ok(pubsub)
    }

    /// Publish a message to a user-specific channel.
    ///
    /// Used after trades complete to notify WebSocket subscribers of balance/transaction updates.
    pub async fn publish_user_channel(&self, channel: &str, payload: &str) -> Result<()> {
        let mut conn = self.handle.get_connection().await?;
        let _: () = redis::cmd("PUBLISH")
            .arg(channel)
            .arg(payload)
            .query_async(&mut conn)
            .await?;
        debug!(channel = %channel, "Published to user channel");
        Ok(())
    }

    // ========== Pending Trade Signature Registry ==========

    /// Add a pending trade signature to the Redis registry.
    ///
    /// This supports batched confirmation sweeps without scanning Postgres.
    pub async fn add_pending_signature(&self, signature: &str, created_at_ms: i64) -> Result<()> {
        self.add_pending_signature_with_retention(
            signature,
            created_at_ms,
            DEFAULT_PENDING_SIGNATURE_RETENTION_SECS,
        )
        .await
    }

    /// Add a pending trade signature and prune old signatures using retention window.
    pub async fn add_pending_signature_with_retention(
        &self,
        signature: &str,
        created_at_ms: i64,
        retention_secs: u64,
    ) -> Result<()> {
        self.add_pending_signature_with_retention_for_registry(
            PENDING_TRADE_SIGNATURES,
            signature,
            created_at_ms,
            retention_secs,
        )
        .await
    }

    pub async fn add_pending_signature_with_retention_for_family(
        &self,
        signature: &str,
        created_at_ms: i64,
        retention_secs: u64,
        flow_family: &str,
        shard: u16,
    ) -> Result<()> {
        let registry_key = pending_signature_registry_key(flow_family, shard);
        let mut conn = self.handle.get_connection().await?;
        let _: () = redis::cmd("SADD")
            .arg(PENDING_SIGNATURE_REGISTRY_INDEX)
            .arg(&registry_key)
            .query_async(&mut conn)
            .await?;
        self.add_pending_signature_with_retention_for_registry(
            &registry_key,
            signature,
            created_at_ms,
            retention_secs,
        )
        .await
    }

    async fn add_pending_signature_with_retention_for_registry(
        &self,
        registry_key: &str,
        signature: &str,
        created_at_ms: i64,
        retention_secs: u64,
    ) -> Result<()> {
        let prune_before_ms = retention_cutoff_ms(retention_secs);
        let mut conn = self.handle.get_connection().await?;

        let _: () = redis::pipe()
            .cmd("ZREMRANGEBYSCORE")
            .arg(registry_key)
            .arg("-inf")
            .arg(prune_before_ms)
            .ignore()
            .cmd("ZADD")
            .arg(registry_key)
            .arg(created_at_ms)
            .arg(signature)
            .ignore()
            .cmd("ZREMRANGEBYSCORE")
            .arg(registry_key)
            .arg("-inf")
            .arg(prune_before_ms)
            .ignore()
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    /// Get pending trade signatures (oldest first), up to `limit`.
    pub async fn get_pending_signatures_batch(&self, limit: usize) -> Result<Vec<String>> {
        if limit == 0 {
            return Ok(Vec::new());
        }

        let mut conn = self.handle.get_connection().await?;
        let signatures: Vec<String> = redis::cmd("ZRANGE")
            .arg(PENDING_TRADE_SIGNATURES)
            .arg(0)
            .arg((limit as i64) - 1)
            .query_async(&mut conn)
            .await?;
        Ok(signatures)
    }

    /// Get pending trade signatures (oldest first) with their created_at score.
    pub async fn get_pending_signature_entries_batch(
        &self,
        limit: usize,
    ) -> Result<Vec<(String, i64)>> {
        self.get_pending_signature_entries_batch_for_registries(
            &self.pending_signature_registry_keys().await?,
            limit,
        )
        .await
    }

    pub async fn get_pending_signature_entries_batch_for_registries(
        &self,
        registry_keys: &[String],
        limit: usize,
    ) -> Result<Vec<(String, i64)>> {
        if limit == 0 {
            return Ok(Vec::new());
        }

        let mut conn = self.handle.get_connection().await?;
        let mut entries = HashMap::<String, i64>::new();
        let per_registry_limit = ((limit as f64) / (registry_keys.len().max(1) as f64))
            .ceil()
            .max(1.0) as i64;

        for registry_key in registry_keys {
            let registry_entries: Vec<(String, i64)> = redis::cmd("ZRANGE")
                .arg(registry_key)
                .arg(0)
                .arg(per_registry_limit - 1)
                .arg("WITHSCORES")
                .query_async(&mut conn)
                .await?;
            for (signature, created_at_ms) in registry_entries {
                entries
                    .entry(signature)
                    .and_modify(|current| *current = (*current).min(created_at_ms))
                    .or_insert(created_at_ms);
            }
        }

        let mut ordered = entries.into_iter().collect::<Vec<_>>();
        ordered.sort_by_key(|(_, created_at_ms)| *created_at_ms);
        ordered.truncate(limit);
        Ok(ordered)
    }

    /// Get pending trade signatures created before the provided timestamp.
    pub async fn get_pending_signatures(
        &self,
        older_than_ms: i64,
        limit: isize,
    ) -> Result<Vec<String>> {
        let mut conn = self.handle.get_connection().await?;
        let signatures: Vec<String> = redis::cmd("ZRANGEBYSCORE")
            .arg(PENDING_TRADE_SIGNATURES)
            .arg("-inf")
            .arg(older_than_ms)
            .arg("LIMIT")
            .arg(0)
            .arg(limit)
            .query_async(&mut conn)
            .await?;
        Ok(signatures)
    }

    /// Number of pending trade signatures in registry.
    pub async fn count_pending_signatures(&self) -> Result<u64> {
        let mut conn = self.handle.get_connection().await?;
        let mut count = 0_u64;
        for registry_key in self.pending_signature_registry_keys().await? {
            let registry_count: u64 = redis::cmd("ZCARD")
                .arg(registry_key)
                .query_async(&mut conn)
                .await?;
            count = count.saturating_add(registry_count);
        }
        Ok(count)
    }

    /// Remove a pending trade signature once confirmed or failed.
    pub async fn remove_pending_signature(&self, signature: &str) -> Result<()> {
        let mut conn = self.handle.get_connection().await?;
        let registry_keys = self.pending_signature_registry_keys().await?;
        let mut pipe = redis::pipe();
        for registry_key in registry_keys {
            pipe.cmd("ZREM").arg(registry_key).arg(signature).ignore();
        }
        let _: () = pipe.query_async(&mut conn).await?;
        Ok(())
    }

    /// Prune very old pending trade signatures.
    pub async fn prune_pending_signatures(&self, older_than_ms: i64) -> Result<u64> {
        let mut conn = self.handle.get_connection().await?;
        let removed: u64 = redis::cmd("ZREMRANGEBYSCORE")
            .arg(PENDING_TRADE_SIGNATURES)
            .arg("-inf")
            .arg(older_than_ms)
            .query_async(&mut conn)
            .await?;
        Ok(removed)
    }

    /// Try to acquire a short-lived confirmation lock for signature.
    pub async fn try_acquire_confirmation_lock(
        &self,
        signature: &str,
        ttl_seconds: u64,
    ) -> Result<bool> {
        let lock_key = format!("trade_confirm_lock:{signature}");
        let mut conn = self.handle.get_connection().await?;
        let resp: Option<String> = redis::cmd("SET")
            .arg(&lock_key)
            .arg("1")
            .arg("NX")
            .arg("EX")
            .arg(ttl_seconds.max(1) as i64)
            .query_async(&mut conn)
            .await?;
        Ok(resp.is_some())
    }

    /// Release confirmation lock for signature.
    pub async fn release_confirmation_lock(&self, signature: &str) -> Result<()> {
        let lock_key = format!("trade_confirm_lock:{signature}");
        let mut conn = self.handle.get_connection().await?;
        let _: () = conn.del(lock_key).await?;
        Ok(())
    }

    pub async fn try_acquire_confirmation_shard_lease(
        &self,
        shard: u16,
        worker_id: &str,
        ttl_seconds: u64,
    ) -> Result<bool> {
        let key = confirmation_shard_lease_key(shard);
        let mut conn = self.handle.get_connection().await?;
        let resp: Option<String> = redis::cmd("SET")
            .arg(&key)
            .arg(worker_id)
            .arg("NX")
            .arg("EX")
            .arg(ttl_seconds.max(1) as i64)
            .query_async(&mut conn)
            .await?;
        Ok(resp.is_some())
    }

    pub async fn renew_confirmation_shard_lease(
        &self,
        shard: u16,
        worker_id: &str,
        ttl_seconds: u64,
    ) -> Result<bool> {
        let key = confirmation_shard_lease_key(shard);
        let mut conn = self.handle.get_connection().await?;
        let renewed: i32 = redis::cmd("EVAL")
            .arg(
                r#"
                if redis.call('GET', KEYS[1]) == ARGV[1] then
                    redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
                    return 1
                end
                return 0
                "#,
            )
            .arg(1)
            .arg(&key)
            .arg(worker_id)
            .arg(ttl_seconds.max(1) as i64)
            .query_async(&mut conn)
            .await?;
        Ok(renewed == 1)
    }

    pub async fn release_confirmation_shard_lease_if_owner(
        &self,
        shard: u16,
        worker_id: &str,
    ) -> Result<bool> {
        let key = confirmation_shard_lease_key(shard);
        let mut conn = self.handle.get_connection().await?;
        let released: i32 = redis::cmd("EVAL")
            .arg(
                r#"
                if redis.call('GET', KEYS[1]) == ARGV[1] then
                    redis.call('DEL', KEYS[1])
                    return 1
                end
                return 0
                "#,
            )
            .arg(1)
            .arg(&key)
            .arg(worker_id)
            .query_async(&mut conn)
            .await?;
        Ok(released == 1)
    }

    pub async fn get_confirmation_shard_lease_owner(&self, shard: u16) -> Result<Option<String>> {
        let key = confirmation_shard_lease_key(shard);
        let mut conn = self.handle.get_connection().await?;
        let owner: Option<String> = conn.get(key).await?;
        Ok(owner)
    }

    /// Get age (in seconds) of the oldest pending signature, if any.
    pub async fn get_oldest_pending_signature_age_seconds(&self) -> Result<Option<u64>> {
        let mut conn = self.handle.get_connection().await?;
        let mut oldest_created_at_ms: Option<i64> = None;
        for registry_key in self.pending_signature_registry_keys().await? {
            let entries: Vec<(String, i64)> = redis::cmd("ZRANGE")
                .arg(registry_key)
                .arg(0)
                .arg(0)
                .arg("WITHSCORES")
                .query_async(&mut conn)
                .await?;

            if let Some((_, created_at_ms)) = entries.into_iter().next() {
                oldest_created_at_ms = Some(match oldest_created_at_ms {
                    Some(current) => current.min(created_at_ms),
                    None => created_at_ms,
                });
            }
        }

        if let Some(created_at_ms) = oldest_created_at_ms {
            let now_ms = chrono::Utc::now().timestamp_millis();
            let age_ms = (now_ms - created_at_ms).max(0);
            return Ok(Some((age_ms / 1000) as u64));
        }

        Ok(None)
    }

    pub async fn pending_signature_registry_keys(&self) -> Result<Vec<String>> {
        let mut conn = self.handle.get_connection().await?;
        let mut registry_keys: Vec<String> = redis::cmd("SMEMBERS")
            .arg(PENDING_SIGNATURE_REGISTRY_INDEX)
            .query_async(&mut conn)
            .await
            .unwrap_or_default();
        if !registry_keys
            .iter()
            .any(|key| key == PENDING_TRADE_SIGNATURES)
        {
            registry_keys.push(PENDING_TRADE_SIGNATURES.to_string());
        }
        registry_keys.sort();
        registry_keys.dedup();
        Ok(registry_keys)
    }

    // ========== Queued Trade Order Registry ==========

    /// Add queued trade order marker.
    pub async fn add_queued_order(&self, order_id: &str, created_at_ms: i64) -> Result<()> {
        self.add_queued_order_with_retention(
            order_id,
            created_at_ms,
            DEFAULT_QUEUED_ORDER_RETENTION_SECS,
        )
        .await
    }

    /// Add queued trade order marker and prune old queued orders using retention window.
    pub async fn add_queued_order_with_retention(
        &self,
        order_id: &str,
        created_at_ms: i64,
        retention_secs: u64,
    ) -> Result<()> {
        let prune_before_ms = retention_cutoff_ms(retention_secs);
        let mut conn = self.handle.get_connection().await?;
        let _: () = redis::pipe()
            .cmd("ZREMRANGEBYSCORE")
            .arg(QUEUED_TRADE_ORDERS)
            .arg("-inf")
            .arg(prune_before_ms)
            .ignore()
            .cmd("ZADD")
            .arg(QUEUED_TRADE_ORDERS)
            .arg(created_at_ms)
            .arg(order_id)
            .ignore()
            .cmd("ZREMRANGEBYSCORE")
            .arg(QUEUED_TRADE_ORDERS)
            .arg("-inf")
            .arg(prune_before_ms)
            .ignore()
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    /// Remove queued trade order marker.
    pub async fn remove_queued_order(&self, order_id: &str) -> Result<()> {
        let mut conn = self.handle.get_connection().await?;
        let _: () = redis::cmd("ZREM")
            .arg(QUEUED_TRADE_ORDERS)
            .arg(order_id)
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    /// Get queued order IDs older than timestamp, capped by limit.
    pub async fn get_queued_order_ids(
        &self,
        older_than_ms: i64,
        limit: usize,
    ) -> Result<Vec<String>> {
        if limit == 0 {
            return Ok(Vec::new());
        }

        let mut conn = self.handle.get_connection().await?;
        let order_ids: Vec<String> = redis::cmd("ZRANGEBYSCORE")
            .arg(QUEUED_TRADE_ORDERS)
            .arg("-inf")
            .arg(older_than_ms)
            .arg("LIMIT")
            .arg(0)
            .arg(limit as i64)
            .query_async(&mut conn)
            .await?;
        Ok(order_ids)
    }

    /// Number of queued trade orders in registry.
    pub async fn count_queued_orders(&self) -> Result<u64> {
        let mut conn = self.handle.get_connection().await?;
        let count: u64 = redis::cmd("ZCARD")
            .arg(QUEUED_TRADE_ORDERS)
            .query_async(&mut conn)
            .await?;
        Ok(count)
    }

    /// Scan pending trade payload keys and return order IDs (UUID keys only).
    pub async fn scan_pending_trade_order_ids(&self, limit: usize) -> Result<Vec<String>> {
        if limit == 0 {
            return Ok(Vec::new());
        }

        let mut conn = self.handle.get_connection().await?;
        let mut cursor: u64 = 0;
        let mut order_ids = Vec::with_capacity(limit);

        loop {
            let (next_cursor, keys): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(format!("{PENDING_TRADE_PAYLOAD_PREFIX}:*"))
                .arg("COUNT")
                .arg(200)
                .query_async(&mut conn)
                .await?;

            for key in keys {
                if let Some(id) = key.strip_prefix(&format!("{PENDING_TRADE_PAYLOAD_PREFIX}:")) {
                    if uuid::Uuid::parse_str(id).is_ok() {
                        order_ids.push(id.to_string());
                        if order_ids.len() >= limit {
                            return Ok(order_ids);
                        }
                    }
                }
            }

            if next_cursor == 0 {
                break;
            }
            cursor = next_cursor;
        }

        Ok(order_ids)
    }

    /// Store pending trade payload by signature for async confirmation.
    pub async fn store_pending_trade_payload(
        &self,
        signature: &str,
        payload: &serde_json::Value,
        ttl_seconds: u64,
    ) -> Result<()> {
        self.store_pending_trade_payload_by_id(signature, payload, ttl_seconds)
            .await
    }

    /// Fetch pending trade payload by signature.
    pub async fn get_pending_trade_payload(
        &self,
        signature: &str,
    ) -> Result<Option<serde_json::Value>> {
        self.get_pending_trade_payload_by_id(signature).await
    }

    /// Remove pending trade payload once processed.
    pub async fn remove_pending_trade_payload(&self, signature: &str) -> Result<()> {
        self.remove_pending_trade_payload_by_id(signature).await
    }

    /// Store pending trade payload by arbitrary id (signature or order_id).
    pub async fn store_pending_trade_payload_by_id(
        &self,
        id: &str,
        payload: &serde_json::Value,
        ttl_seconds: u64,
    ) -> Result<()> {
        let key = format!("{PENDING_TRADE_PAYLOAD_PREFIX}:{id}");
        let mut conn = self.handle.get_connection().await?;
        let json = serde_json::to_string(payload)?;
        let _: () = redis::cmd("SET")
            .arg(&key)
            .arg(json)
            .arg("EX")
            .arg(ttl_seconds as i64)
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    /// Fetch pending trade payload by arbitrary id (signature or order_id).
    pub async fn get_pending_trade_payload_by_id(
        &self,
        id: &str,
    ) -> Result<Option<serde_json::Value>> {
        let key = format!("{PENDING_TRADE_PAYLOAD_PREFIX}:{id}");
        let mut conn = self.handle.get_connection().await?;
        let value: Option<String> = conn.get(&key).await?;
        Ok(value.and_then(|json| serde_json::from_str(&json).ok()))
    }

    /// Fetch pending trade payloads by arbitrary ids (signature or order_id).
    pub async fn get_pending_trade_payloads_by_ids(
        &self,
        ids: &[String],
    ) -> Result<HashMap<String, serde_json::Value>> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }

        let keys = ids
            .iter()
            .map(|id| format!("{PENDING_TRADE_PAYLOAD_PREFIX}:{id}"))
            .collect::<Vec<_>>();
        let mut conn = self.handle.get_connection().await?;
        let values: Vec<Option<String>> =
            redis::cmd("MGET").arg(&keys).query_async(&mut conn).await?;

        let mut payloads = HashMap::new();
        for (id, value) in ids.iter().zip(values.into_iter()) {
            let Some(json) = value else {
                continue;
            };
            if let Ok(payload) = serde_json::from_str(&json) {
                payloads.insert(id.clone(), payload);
            }
        }

        Ok(payloads)
    }

    /// Remove pending trade payload by arbitrary id (signature or order_id).
    pub async fn remove_pending_trade_payload_by_id(&self, id: &str) -> Result<()> {
        let key = format!("{PENDING_TRADE_PAYLOAD_PREFIX}:{id}");
        let mut conn = self.handle.get_connection().await?;
        let _: () = conn.del(&key).await?;
        Ok(())
    }

    // ========== Trade Confirmation Queue ==========

    /// Enqueue a trade confirmation payload for batch DB writes.
    pub async fn enqueue_trade_confirmation(&self, payload: &str) -> Result<()> {
        let mut conn = self.handle.get_connection().await?;
        let _: () = redis::cmd("LPUSH")
            .arg(TRADE_CONFIRMATION_QUEUE)
            .arg(payload)
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    /// Enqueue multiple trade confirmation payloads.
    pub async fn enqueue_trade_confirmations(&self, payloads: &[String]) -> Result<()> {
        if payloads.is_empty() {
            return Ok(());
        }
        let mut conn = self.handle.get_connection().await?;
        let mut cmd = redis::cmd("LPUSH");
        cmd.arg(TRADE_CONFIRMATION_QUEUE);
        for payload in payloads {
            cmd.arg(payload);
        }
        let _: () = cmd.query_async(&mut conn).await?;
        Ok(())
    }

    /// Dequeue up to `max` trade confirmation payloads.
    pub async fn dequeue_trade_confirmations(&self, max: usize) -> Result<Vec<String>> {
        if max == 0 {
            return Ok(Vec::new());
        }

        let mut conn = self.handle.get_connection().await?;
        let script = redis::Script::new(
            r#"
            local items = redis.call('LRANGE', KEYS[1], 0, ARGV[1]-1)
            if #items > 0 then
                redis.call('LTRIM', KEYS[1], ARGV[1], -1)
            end
            return items
            "#,
        );

        let result: Vec<String> = script
            .key(TRADE_CONFIRMATION_QUEUE)
            .arg(max as i64)
            .invoke_async(&mut conn)
            .await?;
        Ok(result)
    }
}

/// Subscription handle for OHLC updates that abstracts over dispatcher vs direct connection.
pub enum OhlcSubscription {
    /// Using shared dispatcher connection (efficient at scale)
    Dispatcher(Subscription),
    /// Using direct PubSub connection (legacy, one connection per client)
    Direct(redis::aio::PubSub),
}

impl OhlcSubscription {
    /// Receive the next message from this subscription.
    ///
    /// Returns `Some(payload)` if a message was received, `None` if the channel closed.
    pub async fn recv(&mut self) -> Option<String> {
        match self {
            OhlcSubscription::Dispatcher(sub) => sub.recv().await,
            OhlcSubscription::Direct(pubsub) => {
                use futures::StreamExt;
                let mut stream = pubsub.on_message();
                match stream.next().await {
                    Some(msg) => msg.get_payload().ok(),
                    None => None,
                }
            }
        }
    }
}

/// Subscription handle for token details updates that abstracts over dispatcher vs direct connection.
pub enum TokenDetailsSubscription {
    /// Using shared dispatcher connection (efficient at scale)
    Dispatcher(Subscription),
    /// Using direct PubSub connection (legacy, one connection per client)
    Direct(redis::aio::PubSub),
}

impl TokenDetailsSubscription {
    /// Receive the next message from this subscription.
    ///
    /// Returns `Some(payload)` if a message was received, `None` if the channel closed.
    pub async fn recv(&mut self) -> Option<String> {
        match self {
            TokenDetailsSubscription::Dispatcher(sub) => sub.recv().await,
            TokenDetailsSubscription::Direct(pubsub) => {
                use futures::StreamExt;
                let mut stream = pubsub.on_message();
                match stream.next().await {
                    Some(msg) => msg.get_payload().ok(),
                    None => None,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        retention_cutoff_ms, summarize_trade_rail_outcomes, trade_rail_score_key,
        TradeRailOutcomeSample, TradingCache, PENDING_TRADE_SIGNATURES, QUEUED_TRADE_ORDERS,
    };
    use crate::RedisManager;
    use shared::config::RedisConfig;

    fn redis_test_url() -> String {
        std::env::var("REDIS_TEST_URL")
            .or_else(|_| std::env::var("REDIS_URL"))
            .unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string())
    }

    async fn build_test_cache() -> Option<TradingCache> {
        let config = RedisConfig {
            url: redis_test_url(),
            pool_max_size: Some(4),
            pool_min_idle: None,
            command_timeout_ms: Some(1500),
            enable_tls: false,
            cluster_mode: false,
        };

        RedisManager::new(config)
            .await
            .ok()
            .map(|manager| TradingCache::new(manager.handle()))
    }

    #[test]
    fn retention_cutoff_never_advances_past_now() {
        let before = chrono::Utc::now().timestamp_millis();
        let cutoff = retention_cutoff_ms(0);
        let after = chrono::Utc::now().timestamp_millis();

        assert!(cutoff <= after);
        assert!(cutoff <= before);
    }

    #[tokio::test]
    #[ignore] // Requires Redis instance
    async fn test_pending_signature_prune_on_add() {
        let Some(cache) = build_test_cache().await else {
            return;
        };

        let mut conn = cache.redis_handle().get_connection().await.unwrap();
        let _: () = redis::cmd("DEL")
            .arg(PENDING_TRADE_SIGNATURES)
            .query_async(&mut conn)
            .await
            .unwrap();

        let now_ms = chrono::Utc::now().timestamp_millis();
        cache
            .add_pending_signature_with_retention("old_sig", now_ms - 10_000, 3600)
            .await
            .unwrap();
        cache
            .add_pending_signature_with_retention("new_sig", now_ms, 1)
            .await
            .unwrap();

        let signatures = cache.get_pending_signatures_batch(10).await.unwrap();
        assert_eq!(signatures, vec!["new_sig".to_string()]);

        let _: () = redis::cmd("DEL")
            .arg(PENDING_TRADE_SIGNATURES)
            .query_async(&mut conn)
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore] // Requires Redis instance
    async fn test_queued_order_prune_on_add() {
        let Some(cache) = build_test_cache().await else {
            return;
        };

        let mut conn = cache.redis_handle().get_connection().await.unwrap();
        let _: () = redis::cmd("DEL")
            .arg(QUEUED_TRADE_ORDERS)
            .query_async(&mut conn)
            .await
            .unwrap();

        let now_ms = chrono::Utc::now().timestamp_millis();
        cache
            .add_queued_order_with_retention("old_order", now_ms - 10_000, 3600)
            .await
            .unwrap();
        cache
            .add_queued_order_with_retention("new_order", now_ms, 1)
            .await
            .unwrap();

        let orders = cache
            .get_queued_order_ids(now_ms + 1_000, 10)
            .await
            .unwrap();
        assert_eq!(orders, vec!["new_order".to_string()]);

        let _: () = redis::cmd("DEL")
            .arg(QUEUED_TRADE_ORDERS)
            .query_async(&mut conn)
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore] // Requires Redis instance
    async fn test_canonical_public_fast_path_mark_is_idempotent() {
        let Some(cache) = build_test_cache().await else {
            return;
        };

        let transaction_hash = format!("tx-{}", uuid::Uuid::new_v4());

        assert!(cache
            .mark_canonical_public_fast_path(&transaction_hash, 60)
            .await
            .unwrap());
        assert!(cache
            .is_canonical_public_fast_path(&transaction_hash)
            .await
            .unwrap());
        assert!(!cache
            .mark_canonical_public_fast_path(&transaction_hash, 60)
            .await
            .unwrap());
    }

    #[tokio::test]
    #[ignore] // Requires Redis instance
    async fn test_confirmation_shard_lease_claim_and_renew() {
        let Some(cache) = build_test_cache().await else {
            return;
        };

        let lease_key = TradingCache::confirmation_shard_lease_key(3);
        let mut conn = cache.redis_handle().get_connection().await.unwrap();
        let _: () = redis::cmd("DEL")
            .arg(&lease_key)
            .query_async(&mut conn)
            .await
            .unwrap();

        assert!(cache
            .try_acquire_confirmation_shard_lease(3, "worker-a", 30)
            .await
            .unwrap());
        assert!(!cache
            .try_acquire_confirmation_shard_lease(3, "worker-b", 30)
            .await
            .unwrap());
        assert!(cache
            .renew_confirmation_shard_lease(3, "worker-a", 30)
            .await
            .unwrap());
        assert_eq!(
            cache.get_confirmation_shard_lease_owner(3).await.unwrap(),
            Some("worker-a".to_string())
        );
        assert!(cache
            .release_confirmation_shard_lease_if_owner(3, "worker-a")
            .await
            .unwrap());
    }

    #[test]
    fn summarize_trade_rail_outcomes_computes_success_bps() {
        let summary = summarize_trade_rail_outcomes(
            "jito_bundle",
            &[
                TradeRailOutcomeSample {
                    success: true,
                    terminal_at_ms: 100,
                    source: "yellowstone".to_string(),
                },
                TradeRailOutcomeSample {
                    success: false,
                    terminal_at_ms: 200,
                    source: "rpc_fallback".to_string(),
                },
                TradeRailOutcomeSample {
                    success: true,
                    terminal_at_ms: 150,
                    source: "yellowstone".to_string(),
                },
            ],
        )
        .expect("summary should exist");

        assert_eq!(summary.rail, "jito_bundle");
        assert_eq!(summary.sample_count, 3);
        assert_eq!(summary.success_bps, 6_666);
        assert_eq!(summary.last_terminal_at_ms, Some(200));
    }

    #[test]
    fn trade_rail_score_key_is_cluster_scoped() {
        assert_eq!(
            trade_rail_score_key("mainnet", "rpc_primary"),
            "trade_rail_score:mainnet:rpc_primary"
        );
    }
}
