use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;
use std::str::FromStr;
use utoipa::ToSchema;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct User {
    pub id: Uuid,
    pub username: String,
    pub email: Option<String>,
    pub wallet_address: Option<String>,
    pub wallet_provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wallet_type: Option<String>,
    /// Privy user ID (e.g., "did:privy:abc123")
    #[serde(skip_serializing_if = "Option::is_none")]
    pub privy_user_id: Option<String>,
    /// Delegation status: none, pending, active, revoked
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delegation_status: Option<String>,
    /// Server wallet ID for trading (app-owned, no delegation needed)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub server_wallet_id: Option<String>,
    /// Server wallet address (Solana base58)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub server_wallet_address: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct UserProfile {
    pub user_id: Uuid,
    pub bio: Option<String>,
    pub location: Option<String>,
    pub twitter: Option<String>,
    pub instagram: Option<String>,
    pub follower_count: i32,
    /// Profile picture URL (S3/CloudFront)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avatar_url: Option<String>,
    /// Profile cover/banner image URL (S3/CloudFront)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cover_image_url: Option<String>,
    /// Solana mint address of user's featured token
    #[serde(skip_serializing_if = "Option::is_none")]
    pub featured_token_mint: Option<String>,
    /// Notification preference: "always_on", "go_live_only", or "off"
    pub notification_preference: String,
    /// Whether creator content should be shown in home feed sections.
    pub show_in_home_feed: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WebSocketMessage {
    NewFollower { user_id: Uuid, follower: User },
    Error { message: String },
    Ping,
    Pong,
    OhlcCandleUpdate {
        pair: String, interval_ms: i64, bucket_ts: i64,
        open: String, high: String, low: String, close: String, volume: String, vwap: String,
    },
    OhlcCandlesSnapshot { pair: String, interval_ms: i64, candles: Vec<OhlcCandleData> },
    #[serde(rename = "trade")]
    Trade {
        order_id: String, token_mint: String, side: String, status: TradeStatus,
        amount_sol: String, amount_token: String, price: String, user_address: String,
        timestamp: i64, transaction_signature: Option<String>, slot: Option<u64>,
        failure_reason: Option<String>, failure_message: Option<String>,
    },
    TradesSnapshot { token_mint: String, trades: Vec<TradeData> },
    UserNotification { notification_type: String, payload: serde_json::Value },
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct OhlcCandleData {
    pub bucket_ts: i64,
    pub open: String,
    pub high: String,
    pub low: String,
    pub close: String,
    pub volume: String,
    pub vwap: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub optimistic: Option<OptimisticOhlcData>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct OptimisticOhlcData {
    pub display_close: String,
    pub display_high: String,
    pub display_low: String,
    pub display_volume: String,
    pub display_vwap: String,
    pub display_trade_count: u32,
    pub pending_trade_count: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct RollingChangeData {
    pub basis: String,
    pub start_bucket_ts: i64,
    pub end_bucket_ts: i64,
    pub reference_price: String,
    pub current_price: String,
    pub absolute_change: String,
    pub percent_change: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ChartHistoryCandleV2 {
    pub time: i64,
    pub open: String,
    pub high: String,
    pub low: String,
    pub close: String,
    pub volume: String,
}

/// WS response payload for trade.quote command
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TradeRouteType {
    Direct,
    Composite,
    CompositeAtomic,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TradeExecutionStrategy {
    Direct,
    SequentialHybrid,
    AtomicSingleTransaction,
    InventoryAccelerated,
    InventoryFallbackSequential,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TradeRouteLegData {
    pub leg_index: u8,
    pub adapter: String,
    pub provider: String,
    pub input_mint: String,
    pub output_mint: String,
    pub input_amount: String,
    pub output_amount: String,
    pub minimum_out: String,
    pub input_amount_ui: String,
    pub expected_output_ui: String,
    pub minimum_output_ui: String,
    pub input_decimals: u8,
    pub output_decimals: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quote_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub route_fingerprint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price_impact_bps: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TradeQuoteResponseData {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quote_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub route_fingerprint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub adapter: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    pub input_mint: String,
    pub output_mint: String,
    pub input_decimals: u8,
    pub output_decimals: u8,
    pub route_type: TradeRouteType,
    pub execution_strategy: TradeExecutionStrategy,
    #[serde(default)]
    pub legs: Vec<TradeRouteLegData>,
    pub input_amount: String,
    pub output_amount: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_amount_ui: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_output_ui: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub minimum_output_ui: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_decimals: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quote_asset_decimals: Option<u8>,
    pub price: String,
    pub price_impact_bps: u32,
    pub minimum_output: String,
    pub valid_until: i64,
}

/// WS response payload for trade submit commands
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TradeSubmittedResponseData {
    pub order_id: String,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
    pub trade_type: String,
    pub token_mint: String,
    pub input_mint: String,
    pub output_mint: String,
    pub input_decimals: u8,
    pub output_decimals: u8,
    pub route_type: TradeRouteType,
    pub execution_strategy: TradeExecutionStrategy,
    #[serde(default)]
    pub legs: Vec<TradeRouteLegData>,
    pub amount_in: String,
    pub amount_out: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub minimum_out: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_out: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actual_out: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_amount_ui: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub minimum_output_ui: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_output_ui: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actual_output_ui: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_decimals: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quote_asset_decimals: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price_impact_bps: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recipient: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub adapter: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quote_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub route_fingerprint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_class: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unsupported_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_rail: Option<String>,
    /// Execution rail that first accepted the signed transaction or bundle.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub accepted_rail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fee_policy_label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compute_priority_fee_micro_lamports: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jito_tip_lamports: Option<u64>,
    /// Provisional execution state such as `jito_accepted`; not canonical confirmation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub optimistic_state: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jito_bundle_id: Option<String>,
    /// Millisecond timestamp for the provisional Jito acceptance signal.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jito_accepted_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jito_retry_count: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jito_retry_reasons: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partial_status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub intermediate_asset_mint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sponsored_gas_eligible: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sponsored_gas_used: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fee_payer_mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inventory_requested: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inventory_eligible: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inventory_used: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inventory_reason: Option<String>,
}

/// WS response payload for trade.status command
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TradeStatusResponseData {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub order_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
    pub status: String,
    pub trade_type: String,
    pub token_mint: String,
    pub input_mint: String,
    pub output_mint: String,
    pub input_decimals: u8,
    pub output_decimals: u8,
    pub route_type: TradeRouteType,
    pub execution_strategy: TradeExecutionStrategy,
    #[serde(default)]
    pub legs: Vec<TradeRouteLegData>,
    pub amount_in: String,
    pub amount_out: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub minimum_out: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_out: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actual_out: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_amount_ui: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub minimum_output_ui: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_output_ui: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actual_output_ui: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_decimals: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quote_asset_decimals: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price_impact_bps: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recipient: Option<String>,
    pub created_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub confirmed_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    /// Monotonic lifecycle sequence for client ordering hints
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lifecycle_seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub adapter: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quote_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub route_fingerprint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_rail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub accepted_rail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fee_policy_label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compute_priority_fee_micro_lamports: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jito_tip_lamports: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub optimistic_state: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jito_bundle_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jito_accepted_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jito_retry_count: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jito_retry_reasons: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub final_truth_source: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub final_truth_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_class: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unsupported_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partial_status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub intermediate_asset_mint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sponsored_gas_eligible: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sponsored_gas_used: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fee_payer_mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inventory_requested: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inventory_eligible: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inventory_used: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inventory_reason: Option<String>,
}

/// WS response payload for trade.prepare.snapshot command
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TradePreparedResponseData {
    pub prepared_intent_id: String,
    pub overlay_id: String,
    pub normalized_amount: String,
    pub adapter: String,
    pub provider: String,
    pub input_mint: String,
    pub output_mint: String,
    pub input_decimals: u8,
    pub output_decimals: u8,
    pub route_type: TradeRouteType,
    pub execution_strategy: TradeExecutionStrategy,
    #[serde(default)]
    pub legs: Vec<TradeRouteLegData>,
    pub signer_mode: String,
    pub submit_rail: String,
    pub quote_id: String,
    pub route_fingerprint: String,
    pub input_amount: String,
    pub output_amount: String,
    pub minimum_output: String,
    pub input_amount_ui: String,
    pub expected_output_ui: String,
    pub minimum_output_ui: String,
    pub token_decimals: u8,
    pub quote_asset_decimals: u8,
    pub price: String,
    pub price_impact_bps: i32,
    pub valid_until: i64,
    pub expires_at_ms: i64,
    pub client_sequence: u64,
    pub route_metadata: serde_json::Value,
    pub readiness_flags: serde_json::Value,
    pub graph_preview: TradeGraphPreviewData,
}

/// WS response payload for delegated trading session lifecycle commands
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TradeSessionResponseData {
    pub session_id: String,
    pub user_id: Uuid,
    pub wallet_address: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub server_wallet_id: Option<String>,
    pub cluster: String,
    pub signer_mode: String,
    pub fallback_to_privy: bool,
    pub created_at_ms: i64,
    pub last_used_at_ms: i64,
    pub idle_timeout_ms: u64,
    pub expires_at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revoked_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TradeGraphPreviewData {
    pub overlay_id: String,
    pub token_mint: String,
    pub side: String,
    pub expected_out: String,
    pub minimum_out: String,
    pub derived_price: String,
    pub amount_sol: String,
    pub amount_token: String,
    pub supported_intervals: Vec<i64>,
    pub expires_at_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum OptimisticOverlayState {
    Prepared,
    Sending,
    Submitted,
    Pending,
    Confirmed,
    RolledBack,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum OptimisticOverlayEventKind {
    Overlay,
    Rollback,
    Cleared,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct OptimisticOverlayEventData {
    pub channel: String,
    pub kind: OptimisticOverlayEventKind,
    pub overlay_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub order_id: Option<String>,
    pub token_mint: String,
    pub state: OptimisticOverlayState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trade: Option<UnifiedTradeData>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ohlc: Option<OhlcCandleData>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub interval_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at_ms: Option<i64>,
}

// =============================================================================
// Unified WebSocket Message Types (for /ws/v1 endpoint)
// =============================================================================

/// Client → Server messages for unified WebSocket
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(tag = "method", rename_all = "lowercase")]
pub enum UnifiedClientMessage {
    /// Subscribe to one or more channels
    Subscribe {
        /// Channel names, e.g. ["ohlc:TOKEN:60000", "trades:TOKEN"]
        channels: Vec<String>,
        /// Optional per-channel resume cursors keyed by channel name.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        resume_after: Option<HashMap<String, u64>>,
        /// Optional request ID for matching responses
        #[serde(default)]
        id: Option<i64>,
    },
    /// Unsubscribe from one or more channels
    Unsubscribe {
        /// Channel names to unsubscribe from
        channels: Vec<String>,
        /// Optional request ID for matching responses
        #[serde(default)]
        id: Option<i64>,
    },
    /// Authenticate for private channels
    Auth {
        /// JWT token for authentication
        token: String,
        /// Optional request ID for matching responses
        #[serde(default)]
        id: Option<i64>,
    },
    /// Client ping (keepalive)
    Ping {
        /// Optional request ID for matching responses
        #[serde(default)]
        id: Option<i64>,
    },
    /// Force a fresh wallet balance snapshot for the authenticated user.
    #[serde(rename = "balance.refresh")]
    BalanceRefresh {
        /// Optional request ID for matching responses
        #[serde(default)]
        id: Option<i64>,
    },
    /// One-shot chart history request that mirrors `/api/v2/chart/history`.
    #[serde(rename = "chart.history.v2")]
    ChartHistoryV2 {
        token_mint: String,
        interval: String,
        #[serde(default)]
        from: Option<i64>,
        #[serde(default)]
        to: Option<i64>,
        #[serde(default)]
        limit: Option<i64>,
        #[serde(default)]
        id: Option<i64>,
    },
    /// Generalized trade quote command (v2 engine).
    #[serde(rename = "trade.quote")]
    TradeQuote {
        input_mint: String,
        output_mint: String,
        amount: String,
        #[serde(default)]
        slippage_bps: Option<u32>,
        #[serde(default)]
        id: Option<i64>,
    },
    /// Canonical trade swap command (strict quote/swap compatible).
    #[serde(rename = "trade.swap")]
    TradeSwap {
        input_mint: String,
        output_mint: String,
        amount_in: String,
        minimum_out: String,
        #[serde(default)]
        slippage_bps: Option<u32>,
        #[serde(default)]
        priority_fee: Option<u64>,
        #[serde(default)]
        idempotency_key: Option<String>,
        #[serde(default)]
        quote_id: Option<String>,
        #[serde(default)]
        route_fingerprint: Option<String>,
        #[serde(default)]
        quote_valid_until: Option<i64>,
        #[serde(default)]
        allow_server_reroute: bool,
        #[serde(default)]
        prepared_intent_id: Option<String>,
        #[serde(default)]
        delegated_session_id: Option<String>,
        #[serde(default)]
        id: Option<i64>,
    },
    /// Generalized trade status command (v2 engine).
    #[serde(rename = "trade.status")]
    TradeStatus {
        order_id: String,
        #[serde(default)]
        id: Option<i64>,
    },
    /// Prepare a strict hot-path trade snapshot while the user is typing.
    #[serde(rename = "trade.prepare.update")]
    TradePrepareUpdate {
        input_mint: String,
        output_mint: String,
        raw_input: String,
        #[serde(default)]
        slippage_bps: Option<u32>,
        #[serde(default)]
        priority_fee: Option<u64>,
        client_sequence: u64,
        #[serde(default)]
        quote_mode: Option<String>,
        #[serde(default)]
        id: Option<i64>,
    },
    /// Commit a previously prepared trade snapshot.
    #[serde(rename = "trade.prepare.commit")]
    TradePrepareCommit {
        prepared_intent_id: String,
        #[serde(default)]
        expected_client_sequence: Option<u64>,
        #[serde(default)]
        idempotency_key: Option<String>,
        #[serde(default)]
        delegated_session_id: Option<String>,
        #[serde(default)]
        id: Option<i64>,
    },
    /// Create or replace the active delegated trading session.
    #[serde(rename = "trade.session.create")]
    TradeSessionCreate {
        #[serde(default)]
        id: Option<i64>,
    },
    /// Fetch the current active delegated trading session.
    #[serde(rename = "trade.session.get")]
    TradeSessionGet {
        #[serde(default)]
        id: Option<i64>,
    },
    /// Refresh the current or specified delegated trading session.
    #[serde(rename = "trade.session.refresh")]
    TradeSessionRefresh {
        #[serde(default)]
        session_id: Option<String>,
        #[serde(default)]
        id: Option<i64>,
    },
    /// Revoke the current or specified delegated trading session.
    #[serde(rename = "trade.session.revoke")]
    TradeSessionRevoke {
        #[serde(default)]
        session_id: Option<String>,
        #[serde(default)]
        id: Option<i64>,
    },
}

/// Server → Client messages for unified WebSocket
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum UnifiedServerMessage {
    /// Subscription confirmation
    Subscribed {
        /// Channels successfully subscribed to
        channels: Vec<String>,
        /// Request ID from client (if provided)
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<i64>,
    },
    /// Unsubscription confirmation
    Unsubscribed {
        /// Channels unsubscribed from
        channels: Vec<String>,
        /// Request ID from client (if provided)
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<i64>,
    },
    /// Authentication successful
    Authenticated {
        /// User ID if authenticated
        user_id: Uuid,
        /// Request ID from client (if provided)
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<i64>,
    },
    /// OHLC candle data (for ohlc channels)
    Ohlc {
        /// Full channel name (e.g., "ohlc:TOKEN:60000")
        channel: String,
        /// Candle data
        data: OhlcCandleData,
        /// Rolling change across the retained subscription window
        rolling_change: Option<RollingChangeData>,
    },
    /// OHLC snapshot on subscription
    OhlcSnapshot {
        /// Full channel name
        channel: String,
        /// Array of candles (oldest first)
        candles: Vec<OhlcCandleData>,
        /// Rolling change across the retained subscription window
        rolling_change: Option<RollingChangeData>,
    },
    /// One-shot chart history response that mirrors `/api/v2/chart/history`.
    #[serde(rename = "chart.history.v2")]
    ChartHistoryV2 {
        token_mint: String,
        interval: String,
        interval_ms: i64,
        candles: Vec<ChartHistoryCandleV2>,
        #[serde(skip_serializing_if = "Option::is_none")]
        market_cap_usd: Option<String>,
        volume: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        volume_24h: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        ath_usd: Option<String>,
        rolling_change: Option<RollingChangeData>,
        source: String,
        updated_at_ms: i64,
        as_of_ts: i64,
        freshness_age_ms: i64,
        freshness_ms: i64,
        stale: bool,
        quality: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<i64>,
    },
    /// Trade data (for trades channels)
    Trade {
        /// Full channel name (e.g., "trades:TOKEN")
        channel: String,
        /// Trade data
        data: UnifiedTradeData,
    },
    /// Trades snapshot on subscription
    TradesSnapshot {
        /// Full channel name
        channel: String,
        /// Array of trades
        trades: Vec<UnifiedTradeData>,
    },
    /// Stream viewer count update (for stream channels)
    /// Stream status update
    /// Stream details update (for stream channels)
    /// Stream details snapshot on subscription
    /// Home feed update (for home channel)
    /// Home feed snapshot on subscription
    /// User notification (for authenticated users)
    Notification {
        /// Notification type
        notification_type: String,
        /// Notification payload
        payload: serde_json::Value,
    },
    /// Token details update (for token channels)
    TokenDetails {
        /// Full channel name (e.g., "token:MINT_ADDRESS")
        channel: String,
        /// Token details data
        data: TokenDetailsData,
    },
    /// Token details snapshot on subscription
    TokenDetailsSnapshot {
        /// Full channel name
        channel: String,
        /// Token details data
        data: TokenDetailsData,
    },
    /// SOL/USD price feed update (for sol.usd.price channel)
    #[serde(rename = "sol_usd_price")]
    SolUsdPrice {
        /// Full channel name (always "sol.usd.price")
        channel: String,
        /// SOL price in USD (Pyth Core Hermes primary, Hyperliquid fallback -> Redis cache)
        price_usd: f64,
        /// USD price in SOL (1 USD -> SOL), derived from price_usd.
        /// If price_usd is 0 or non-finite, this will be 0.
        price_sol: f64,
        /// Milliseconds since Unix epoch when this payload was sent
        ts: i64,
    },
    /// Gift event (for stream channels)
    /// Leaderboard update (for stream channels)
    /// User balance update (for user:USER_ID:balance channels)
    UserBalance {
        /// Full channel name (e.g., "user:UUID:balance")
        channel: String,
        /// Balance data
        data: UserBalanceData,
    },
    /// User balance refresh hint (for user:USER_ID:balance channels)
    UserBalanceInvalidate {
        /// Full channel name (e.g., "user:UUID:balance")
        channel: String,
        /// Invalidation reason (for client telemetry/debug)
        reason: String,
        /// Suggested client delay before refetching /balance
        refresh_after_ms: u64,
    },
    /// User balance snapshot on subscription
    UserBalanceSnapshot {
        /// Full channel name
        channel: String,
        /// Balance data
        data: UserBalanceData,
    },
    /// Response to balance.refresh WS command.
    #[serde(rename = "balance.refresh")]
    BalanceRefresh {
        /// Full channel name (e.g. "user:UUID:balance")
        channel: String,
        /// Fresh balance data
        data: UserBalanceData,
        /// Request ID from client (if provided)
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<i64>,
    },
    /// Wallet portfolio totals snapshot on subscription (wallet.portfolio:{user_id})
    WalletPortfolioSnapshot {
        /// Full channel name
        channel: String,
        /// Portfolio totals data
        data: WalletPortfolioData,
        /// Request ID from client (if provided)
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<i64>,
    },
    /// Wallet portfolio OHLC snapshot on subscription (wallet.ohlc:{user_id}:{window})
    WalletOhlcSnapshot {
        /// Full channel name
        channel: String,
        /// Wallet portfolio chart data
        data: WalletPortfolioChartData,
        /// Request ID from client (if provided)
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<i64>,
    },
    /// User transaction update (for user:USER_ID:transactions channels)
    UserTransaction {
        /// Full channel name (e.g., "user:UUID:transactions")
        channel: String,
        /// Transaction data
        data: UserTransactionData,
    },
    /// User transaction snapshot on subscription or replay gap recovery.
    UserTransactionsSnapshot {
        /// Full channel name (e.g., "user:UUID:transactions")
        channel: String,
        /// Latest transaction state items, newest first.
        items: Vec<UserTransactionData>,
        /// Latest durable delivery cursor included in the snapshot source.
        last_delivery_seq: u64,
    },
    /// Response to trade.quote WS command.
    #[serde(rename = "trade.quote")]
    TradeQuote {
        data: TradeQuoteResponseData,
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<i64>,
    },
    /// Response to trade.swap and trade.prepare.commit execution submissions.
    #[serde(rename = "trade.submitted")]
    TradeSubmitted {
        data: TradeSubmittedResponseData,
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<i64>,
    },
    /// Response to trade.status WS command.
    #[serde(rename = "trade.status")]
    TradeStatus {
        data: TradeStatusResponseData,
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<i64>,
    },
    /// Response to trade.prepare.update WS command.
    #[serde(rename = "trade.prepare.snapshot")]
    TradePrepared {
        data: TradePreparedResponseData,
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<i64>,
    },
    /// Response to trade.session.create/get/refresh WS commands.
    #[serde(rename = "trade.session")]
    TradeSession {
        data: Option<TradeSessionResponseData>,
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<i64>,
    },
    /// Response to trade.session.revoke WS command.
    #[serde(rename = "trade.session.revoked")]
    TradeSessionRevoked {
        session_id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<i64>,
    },
    /// Trader-only optimistic graph/trade overlay event.
    #[serde(rename = "trade.optimistic.overlay")]
    TradeOptimisticOverlay { data: OptimisticOverlayEventData },
    /// Trader-only optimistic overlay rollback event.
    #[serde(rename = "trade.optimistic.rollback")]
    TradeOptimisticRollback { data: OptimisticOverlayEventData },
    /// Trader-only optimistic overlay clear event.
    #[serde(rename = "trade.optimistic.cleared")]
    TradeOptimisticCleared { data: OptimisticOverlayEventData },
    /// Error message
    Error {
        /// Error description
        message: String,
        /// Stable error code (if available)
        #[serde(skip_serializing_if = "Option::is_none")]
        code: Option<String>,
        /// Retry-after in seconds (if available)
        #[serde(skip_serializing_if = "Option::is_none")]
        retry_after: Option<u64>,
        /// Request ID from client (if provided)
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<i64>,
    },
    /// Server pong (response to client ping)
    Pong {
        /// Request ID from client (if provided)
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<i64>,
    },
}

/// Trade data for unified WebSocket
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct UnifiedTradeData {
    pub order_id: String,
    pub transaction_hash: String,
    pub side: String,
    pub status: TradeStatus,
    pub amount_sol: String,
    pub amount_token: String,
    pub price: String,
    pub user_address: String,
    pub timestamp: i64,
}

/// User balance data for WebSocket updates
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct UserBalanceData {
    /// Wallet address used for the balance snapshot/update
    pub wallet_address: String,
    /// SOL balance (human-readable)
    pub sol_balance: String,
    /// SOL balance in USD
    pub sol_balance_usd: String,
    /// Canonical USDC balance for the active cluster (human-readable)
    pub usdc_balance: String,
    /// Token holdings with PnL
    pub token_holdings: Vec<UserTokenHoldingData>,
    /// Total portfolio value in USD
    pub total_value_usd: String,
}

/// Token holding data for user balance WebSocket updates
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct UserTokenHoldingData {
    /// Token mint address
    pub token_mint: String,
    /// Token symbol
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    /// Token name
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Current token balance
    pub balance: String,
    /// Current price in SOL
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_price_sol: Option<String>,
    /// Current value in SOL
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value_sol: Option<String>,
    /// Current value in USD
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value_usd: Option<String>,
    /// Cost basis in SOL
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_basis_sol: Option<String>,
    /// PnL in SOL
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pnl_sol: Option<String>,
    /// PnL in USD
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pnl_usd: Option<String>,
    /// PnL percentage
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pnl_pct: Option<String>,
}

/// Wallet portfolio totals derived from ClickHouse hourly snapshots.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct WalletPortfolioData {
    /// Portfolio total value in USD
    pub portfolio_value_usd: String,
    /// SOL holding value in USD
    pub sol_holding_usd: String,
    /// Token holdings value in USD (sum across token balances)
    pub token_holding_usd: String,
    /// Canonical USDC balance for the active cluster (human-readable)
    pub usdc_balance: String,
    /// Snapshot timestamp (ms) the above numbers were computed from
    pub as_of_bucket_ts_ms: i64,
}

/// One hourly chart candle for total wallet portfolio value (USD).
/// Open is the previous bucket's close (first candle: open = high = low = close).
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct WalletPortfolioChartCandle {
    /// Bucket timestamp (ms), same as ClickHouse `bucket_ts`
    pub bucket_ts: i64,
    pub open: String,
    pub high: String,
    pub low: String,
    pub close: String,
}

/// Wallet portfolio chart series for `wallet.ohlc:{user_id}:{window}`.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct WalletPortfolioChartData {
    /// One of: "24h", "1W", "1M", "6M", "ALL"
    pub window: String,
    /// Canonical USDC balance for the active cluster at `as_of_bucket_ts`
    pub usdc_balance: String,
    /// End of the series: latest hourly bucket included (newest candle); same as the last
    /// `candles[].bucket_ts` when non-empty. This is not "only data at this timestamp"—for
    /// `ALL`, every stored hour **up to and including** this bucket is in `candles`.
    pub as_of_bucket_ts: i64,
    /// Start of the returned series: oldest hourly bucket (first candle). Helps clients see the
    /// span at a glance; omitted when `candles` is empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub series_start_bucket_ts: Option<i64>,
    /// Rolling hourly candles ending at `as_of_bucket_ts`: e.g. `24h` is 24 buckets,
    /// `1W` is 168 buckets (7×24), `1M` is 720 (30×24), `6M` is 4320 (180×24), `ALL` is **every**
    /// hourly snapshot stored in ClickHouse for this user up to as-of (often only as many hours as
    /// the portfolio job has run). Oldest first; one row per `bucket_ts` after merge.
    pub candles: Vec<WalletPortfolioChartCandle>,
}

/// User transaction data for WebSocket updates
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct UserTransactionData {
    /// Transaction ID
    pub id: Uuid,
    /// Internal trade order ID when available
    #[serde(skip_serializing_if = "Option::is_none")]
    pub order_id: Option<String>,
    /// Solana transaction signature
    pub signature: String,
    /// Token mint address
    pub token_mint: String,
    /// Token symbol
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_symbol: Option<String>,
    /// Trade type: "buy", "sell", "create", "send"
    pub trade_type: String,
    /// Amount in
    pub amount_in: String,
    /// Amount out
    pub amount_out: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub minimum_out: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_out: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actual_out: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_amount_ui: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub minimum_output_ui: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_output_ui: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actual_output_ui: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_decimals: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quote_asset_decimals: Option<u8>,
    /// Price at time of trade when this lifecycle stage has authoritative pricing.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price: Option<String>,
    /// Price impact in basis points
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price_impact_bps: Option<i32>,
    /// Execution rail that first accepted the transaction
    #[serde(skip_serializing_if = "Option::is_none")]
    pub accepted_rail: Option<String>,
    /// Provisional execution signal such as `jito_accepted`
    #[serde(skip_serializing_if = "Option::is_none")]
    pub optimistic_state: Option<String>,
    /// Timestamp for the provisional Jito acceptance signal
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jito_accepted_at_ms: Option<i64>,
    /// Transaction status
    pub status: String,
    /// Recipient address for "send" operations
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recipient_address: Option<String>,
    /// Transaction creation time (Unix ms)
    pub created_at: i64,
    /// Transaction confirmation time (Unix ms)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub confirmed_at: Option<i64>,
    /// Monotonic lifecycle sequence for client ordering hints
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lifecycle_seq: Option<u64>,
    /// Durable user-channel delivery cursor for replay/resume.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivery_seq: Option<u64>,
}

/// Token details data for WebSocket updates
///
/// All numeric fields use String type to preserve precision,
/// consistent with OHLC and trade payloads.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TokenDetailsData {
    pub token_mint: String,
    pub price_usd: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price_sol: Option<String>,
    pub market_cap_usd: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ath_usd: Option<String>,
    pub price_change_pct_24h: String,
    /// Server timestamp in milliseconds
    pub ts: i64,
}

/// Trade data for WebSocket trade updates
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TradeData {
    pub order_id: String,
    pub transaction_hash: String,
    pub side: String,
    pub status: TradeStatus,
    pub amount_sol: String,
    pub amount_token: String,
    pub price: String,
    pub user_address: String,
    pub timestamp: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum Environment {
    Local,
    Staging,
    #[default]
    Production,
}

impl Environment {
    pub fn from_env() -> Self {
        std::env::var("ENVIRONMENT")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(Environment::Production)
    }

    pub fn is_local(&self) -> bool {
        matches!(self, Environment::Local)
    }

    pub fn is_staging(&self) -> bool {
        matches!(self, Environment::Staging)
    }

    pub fn is_production(&self) -> bool {
        matches!(self, Environment::Production)
    }
}

impl FromStr for Environment {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "local" => Ok(Environment::Local),
            "staging" => Ok(Environment::Staging),
            "production" => Ok(Environment::Production),
            _ => Err(format!("Invalid environment: {s}")),
        }
    }
}

impl fmt::Display for Environment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Environment::Local => write!(f, "local"),
            Environment::Staging => write!(f, "staging"),
            Environment::Production => write!(f, "production"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OAuthProvider {
    Google,
    Apple,
    Facebook,
    Twitter,
    Discord,
}

impl OAuthProvider {
    pub fn as_str(&self) -> &'static str {
        match self {
            OAuthProvider::Google => "google",
            OAuthProvider::Apple => "apple",
            OAuthProvider::Facebook => "facebook",
            OAuthProvider::Twitter => "twitter",
            OAuthProvider::Discord => "discord",
        }
    }

    pub fn as_auth_method(&self) -> String {
        format!("oauth_{}", self.as_str())
    }
}

impl std::str::FromStr for OAuthProvider {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "google" => Ok(OAuthProvider::Google),
            "apple" => Ok(OAuthProvider::Apple),
            "facebook" => Ok(OAuthProvider::Facebook),
            "twitter" => Ok(OAuthProvider::Twitter),
            "discord" => Ok(OAuthProvider::Discord),
            _ => Err(format!("Unknown provider: {s}")),
        }
    }
}

/// Wallet provider for authentication
/// With Privy integration, all wallets are managed by Privy
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WalletProvider {
    /// Privy embedded/delegated wallet
    Privy,
}

impl WalletProvider {
    pub fn as_str(&self) -> &'static str {
        match self {
            WalletProvider::Privy => "privy",
        }
    }
}

/// Trade status for real-time trade tracking
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema, Default)]
#[serde(rename_all = "lowercase")]
pub enum TradeStatus {
    /// Trade is pending confirmation on-chain (Phase 2)
    Pending,
    /// Trade has been confirmed on-chain
    #[default]
    Confirmed,
    /// Trade failed (Phase 2)
    Failed,
}

impl TradeStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            TradeStatus::Pending => "pending",
            TradeStatus::Confirmed => "confirmed",
            TradeStatus::Failed => "failed",
        }
    }
}

impl fmt::Display for TradeStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::{
        ChartHistoryCandleV2, TokenDetailsData, TradeSessionResponseData, UnifiedClientMessage,
        UnifiedServerMessage, UserBalanceData,
    };
    use uuid::Uuid;

    #[test]
    fn token_details_data_omits_ath_when_none() {
        let payload = TokenDetailsData {
            token_mint: "mint".to_string(),
            price_usd: "1.25".to_string(),
            price_sol: Some("0.01".to_string()),
            market_cap_usd: "1000".to_string(),
            ath_usd: None,
            price_change_pct_24h: "0".to_string(),
            ts: 123,
        };

        let value = serde_json::to_value(payload).expect("serialize token details");
        assert!(value.get("ath_usd").is_none());
    }

    #[test]
    fn token_details_data_serializes_ath_when_present() {
        let payload = TokenDetailsData {
            token_mint: "mint".to_string(),
            price_usd: "1.25".to_string(),
            price_sol: Some("0.01".to_string()),
            market_cap_usd: "1000".to_string(),
            ath_usd: Some("1.5".to_string()),
            price_change_pct_24h: "0".to_string(),
            ts: 123,
        };

        let value = serde_json::to_value(payload).expect("serialize token details");
        assert_eq!(value.get("ath_usd").and_then(|v| v.as_str()), Some("1.5"));
    }

    #[test]
    fn unified_client_message_parses_trade_quote_with_slippage() {
        let parsed: UnifiedClientMessage = serde_json::from_str(
            r#"{
                "method":"trade.quote",
                "input_mint":"So11111111111111111111111111111111111111112",
                "output_mint":"mint",
                "amount":"1000",
                "slippage_bps":150,
                "id":2
            }"#,
        )
        .expect("parse trade.quote");

        match parsed {
            UnifiedClientMessage::TradeQuote {
                input_mint,
                output_mint,
                amount,
                slippage_bps,
                id,
            } => {
                assert_eq!(input_mint, "So11111111111111111111111111111111111111112");
                assert_eq!(output_mint, "mint");
                assert_eq!(amount, "1000");
                assert_eq!(slippage_bps, Some(150));
                assert_eq!(id, Some(2));
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn unified_client_message_parses_chart_history_v2() {
        let parsed: UnifiedClientMessage = serde_json::from_str(
            r#"{
                "method":"chart.history.v2",
                "token_mint":"mint",
                "interval":"1m",
                "from":1000,
                "to":2000,
                "limit":50,
                "id":17
            }"#,
        )
        .expect("parse chart.history.v2");

        match parsed {
            UnifiedClientMessage::ChartHistoryV2 {
                token_mint,
                interval,
                from,
                to,
                limit,
                id,
            } => {
                assert_eq!(token_mint, "mint");
                assert_eq!(interval, "1m");
                assert_eq!(from, Some(1000));
                assert_eq!(to, Some(2000));
                assert_eq!(limit, Some(50));
                assert_eq!(id, Some(17));
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn unified_client_message_parses_balance_refresh() {
        let parsed: UnifiedClientMessage =
            serde_json::from_str(r#"{"method":"balance.refresh","id":18}"#)
                .expect("parse balance.refresh");

        match parsed {
            UnifiedClientMessage::BalanceRefresh { id } => {
                assert_eq!(id, Some(18));
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn unified_client_message_parses_trade_prepare_update() {
        let parsed: UnifiedClientMessage = serde_json::from_str(
            r#"{
                "method":"trade.prepare.update",
                "input_mint":"So11111111111111111111111111111111111111112",
                "output_mint":"mint",
                "raw_input":"1000",
                "slippage_bps":125,
                "priority_fee":10000,
                "client_sequence":7,
                "quote_mode":"strict",
                "id":42
            }"#,
        )
        .expect("parse trade.prepare.update");

        match parsed {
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
                assert_eq!(input_mint, "So11111111111111111111111111111111111111112");
                assert_eq!(output_mint, "mint");
                assert_eq!(raw_input, "1000");
                assert_eq!(slippage_bps, Some(125));
                assert_eq!(priority_fee, Some(10_000));
                assert_eq!(client_sequence, 7);
                assert_eq!(quote_mode.as_deref(), Some("strict"));
                assert_eq!(id, Some(42));
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn unified_client_message_parses_trade_prepare_commit() {
        let parsed: UnifiedClientMessage = serde_json::from_str(
            r#"{
                "method":"trade.prepare.commit",
                "prepared_intent_id":"intent-1",
                "expected_client_sequence":9,
                "idempotency_key":"idem-1",
                "delegated_session_id":"session-1",
                "id":8
            }"#,
        )
        .expect("parse trade.prepare.commit");

        match parsed {
            UnifiedClientMessage::TradePrepareCommit {
                prepared_intent_id,
                expected_client_sequence,
                idempotency_key,
                delegated_session_id,
                id,
            } => {
                assert_eq!(prepared_intent_id, "intent-1");
                assert_eq!(expected_client_sequence, Some(9));
                assert_eq!(idempotency_key.as_deref(), Some("idem-1"));
                assert_eq!(delegated_session_id.as_deref(), Some("session-1"));
                assert_eq!(id, Some(8));
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn unified_client_message_parses_trade_session_commands() {
        let parsed: UnifiedClientMessage =
            serde_json::from_str(r#"{"method":"trade.session.create","id":11}"#)
                .expect("parse trade.session.create");
        match parsed {
            UnifiedClientMessage::TradeSessionCreate { id } => {
                assert_eq!(id, Some(11));
            }
            other => panic!("unexpected variant: {other:?}"),
        }

        let parsed: UnifiedClientMessage =
            serde_json::from_str(r#"{"method":"trade.session.get","id":12}"#)
                .expect("parse trade.session.get");
        match parsed {
            UnifiedClientMessage::TradeSessionGet { id } => {
                assert_eq!(id, Some(12));
            }
            other => panic!("unexpected variant: {other:?}"),
        }

        let parsed: UnifiedClientMessage = serde_json::from_str(
            r#"{"method":"trade.session.refresh","session_id":"session-1","id":13}"#,
        )
        .expect("parse trade.session.refresh");
        match parsed {
            UnifiedClientMessage::TradeSessionRefresh { session_id, id } => {
                assert_eq!(session_id.as_deref(), Some("session-1"));
                assert_eq!(id, Some(13));
            }
            other => panic!("unexpected variant: {other:?}"),
        }

        let parsed: UnifiedClientMessage = serde_json::from_str(
            r#"{"method":"trade.session.revoke","session_id":"session-2","id":14}"#,
        )
        .expect("parse trade.session.revoke");
        match parsed {
            UnifiedClientMessage::TradeSessionRevoke { session_id, id } => {
                assert_eq!(session_id.as_deref(), Some("session-2"));
                assert_eq!(id, Some(14));
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn unified_server_message_serializes_trade_session_variants() {
        let payload = UnifiedServerMessage::TradeSession {
            data: Some(TradeSessionResponseData {
                session_id: "session-1".to_string(),
                user_id: Uuid::nil(),
                wallet_address: "wallet-1".to_string(),
                server_wallet_id: Some("server-wallet-1".to_string()),
                cluster: "devnet".to_string(),
                signer_mode: "local_delegated_key".to_string(),
                fallback_to_privy: false,
                created_at_ms: 100,
                last_used_at_ms: 200,
                idle_timeout_ms: 900_000,
                expires_at_ms: 300,
                revoked_at_ms: None,
            }),
            id: Some(21),
        };
        let value = serde_json::to_value(payload).expect("serialize trade.session");
        assert_eq!(
            value.get("type").and_then(|v| v.as_str()),
            Some("trade.session")
        );
        assert_eq!(value.get("id").and_then(|v| v.as_i64()), Some(21));
        assert_eq!(
            value
                .get("data")
                .and_then(|v| v.get("signer_mode"))
                .and_then(|v| v.as_str()),
            Some("local_delegated_key")
        );

        let payload = UnifiedServerMessage::TradeSessionRevoked {
            session_id: "session-9".to_string(),
            id: Some(22),
        };
        let value = serde_json::to_value(payload).expect("serialize trade.session.revoked");
        assert_eq!(
            value.get("type").and_then(|v| v.as_str()),
            Some("trade.session.revoked")
        );
        assert_eq!(
            value.get("session_id").and_then(|v| v.as_str()),
            Some("session-9")
        );
        assert_eq!(value.get("id").and_then(|v| v.as_i64()), Some(22));
    }

    #[test]
    fn unified_server_message_serializes_balance_refresh_with_request_id() {
        let payload = UnifiedServerMessage::BalanceRefresh {
            channel: "user:00000000-0000-0000-0000-000000000000:balance".to_string(),
            data: UserBalanceData {
                wallet_address: "server-wallet".to_string(),
                sol_balance: "1.000000000".to_string(),
                sol_balance_usd: "140.00".to_string(),
                usdc_balance: "25.500000".to_string(),
                token_holdings: Vec::new(),
                total_value_usd: "140.00".to_string(),
            },
            id: Some(18),
        };

        let value = serde_json::to_value(payload).expect("serialize balance.refresh");
        assert_eq!(
            value.get("type").and_then(|v| v.as_str()),
            Some("balance.refresh")
        );
        assert_eq!(
            value.get("channel").and_then(|v| v.as_str()),
            Some("user:00000000-0000-0000-0000-000000000000:balance")
        );
        assert_eq!(value.get("id").and_then(|v| v.as_i64()), Some(18));
        assert_eq!(
            value
                .get("data")
                .and_then(|v| v.get("usdc_balance"))
                .and_then(|v| v.as_str()),
            Some("25.500000")
        );
        assert_eq!(
            value
                .get("data")
                .and_then(|v| v.get("wallet_address"))
                .and_then(|v| v.as_str()),
            Some("server-wallet")
        );
    }

    #[test]
    fn unified_server_message_serializes_user_balance_snapshot_with_wallet_address() {
        let payload = UnifiedServerMessage::UserBalanceSnapshot {
            channel: "user:00000000-0000-0000-0000-000000000000:balance".to_string(),
            data: UserBalanceData {
                wallet_address: "wallet-1".to_string(),
                sol_balance: "1.000000000".to_string(),
                sol_balance_usd: "140.00".to_string(),
                usdc_balance: "0.000000".to_string(),
                token_holdings: Vec::new(),
                total_value_usd: "140.00".to_string(),
            },
        };

        let value = serde_json::to_value(payload).expect("serialize user balance snapshot");
        assert_eq!(
            value.get("type").and_then(|v| v.as_str()),
            Some("userbalancesnapshot")
        );
        assert_eq!(
            value
                .get("data")
                .and_then(|v| v.get("usdc_balance"))
                .and_then(|v| v.as_str()),
            Some("0.000000")
        );
        assert_eq!(
            value
                .get("data")
                .and_then(|v| v.get("wallet_address"))
                .and_then(|v| v.as_str()),
            Some("wallet-1")
        );
    }

    #[test]
    fn unified_server_message_serializes_chart_history_v2_with_request_id() {
        let payload = UnifiedServerMessage::ChartHistoryV2 {
            token_mint: "mint".to_string(),
            interval: "1m".to_string(),
            interval_ms: 60_000,
            candles: vec![ChartHistoryCandleV2 {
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
            source: "internal".to_string(),
            updated_at_ms: 1000,
            as_of_ts: 1000,
            freshness_age_ms: 0,
            freshness_ms: 0,
            stale: false,
            quality: "ok".to_string(),
            id: Some(31),
        };

        let value = serde_json::to_value(payload).expect("serialize chart.history.v2");
        assert_eq!(
            value.get("type").and_then(|v| v.as_str()),
            Some("chart.history.v2")
        );
        assert_eq!(
            value.get("interval_ms").and_then(|v| v.as_i64()),
            Some(60_000)
        );
        assert_eq!(
            value.get("market_cap_usd").and_then(|v| v.as_str()),
            Some("123.45")
        );
        assert_eq!(value.get("volume").and_then(|v| v.as_str()), Some("10"));
        assert_eq!(value.get("volume_24h").and_then(|v| v.as_str()), Some("42"));
        assert_eq!(value.get("ath_usd").and_then(|v| v.as_str()), Some("200"));
        assert_eq!(value.get("id").and_then(|v| v.as_i64()), Some(31));
        assert_eq!(
            value
                .get("candles")
                .and_then(|v| v.as_array())
                .map(std::vec::Vec::len),
            Some(1)
        );
    }

    #[test]
    fn unified_client_message_parses_trade_swap_with_prepared_intent() {
        let parsed: UnifiedClientMessage = serde_json::from_str(
            r#"{
                "method":"trade.swap",
                "input_mint":"So11111111111111111111111111111111111111112",
                "output_mint":"mint",
                "amount_in":"1000",
                "minimum_out":"900",
                "slippage_bps":125,
                "prepared_intent_id":"intent-1",
                "delegated_session_id":"session-1",
                "allow_server_reroute":false,
                "id":3
            }"#,
        )
        .expect("parse trade.swap");

        match parsed {
            UnifiedClientMessage::TradeSwap {
                input_mint,
                output_mint,
                amount_in,
                minimum_out,
                slippage_bps,
                prepared_intent_id,
                delegated_session_id,
                allow_server_reroute,
                id,
                ..
            } => {
                assert_eq!(input_mint, "So11111111111111111111111111111111111111112");
                assert_eq!(output_mint, "mint");
                assert_eq!(amount_in, "1000");
                assert_eq!(minimum_out, "900");
                assert_eq!(slippage_bps, Some(125));
                assert_eq!(prepared_intent_id.as_deref(), Some("intent-1"));
                assert_eq!(delegated_session_id.as_deref(), Some("session-1"));
                assert!(!allow_server_reroute);
                assert_eq!(id, Some(3));
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }
}
