//! WebSocket API documentation handlers
//!
//! This module provides OpenAPI documentation for WebSocket endpoints.
//! Since OpenAPI doesn't natively support WebSockets, these are documented
//! as informational GET endpoints that describe the WebSocket protocol.

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

// =============================================================================
// OHLC WebSocket Types
// =============================================================================

/// OHLC candle data point
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct OhlcCandleData {
    /// Bucket timestamp in milliseconds (start of candle period)
    pub bucket_ts: i64,
    /// Opening price (decimal string, e.g., "0.00003077")
    pub open: String,
    /// Highest price during period (decimal string)
    pub high: String,
    /// Lowest price during period (decimal string)
    pub low: String,
    /// Closing price (decimal string)
    pub close: String,
    /// Trading volume during period (decimal string)
    pub volume: String,
    /// Volume-weighted average price (decimal string)
    pub vwap: String,
}

/// Rolling change metadata computed across the retained chart window
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct WebSocketRollingChangeData {
    /// Change basis: "requested_range" for REST or "subscription_window" for WS
    pub basis: String,
    /// Earliest bucket in the retained window
    pub start_bucket_ts: i64,
    /// Latest bucket in the retained window
    pub end_bucket_ts: i64,
    /// Reference price from the first candle open
    pub reference_price: String,
    /// Current price from the latest candle close
    pub current_price: String,
    /// Absolute price change over the retained window
    pub absolute_change: String,
    /// Percentage price change over the retained window
    pub percent_change: String,
}

/// Initial snapshot message sent on WebSocket connection
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct WebSocketOhlcSnapshot {
    /// Message type: "OhlcCandlesSnapshot"
    #[serde(rename = "type")]
    pub msg_type: String,
    /// Token mint address
    pub pair: String,
    /// Interval in milliseconds
    pub interval_ms: i64,
    /// Array of candles (oldest first)
    pub candles: Vec<OhlcCandleData>,
    /// Rolling change computed over the retained subscription window
    pub rolling_change: Option<WebSocketRollingChangeData>,
}

/// Real-time candle update message
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct WebSocketOhlcUpdate {
    /// Message type: "OhlcCandleUpdate"
    #[serde(rename = "type")]
    pub msg_type: String,
    /// Token mint address
    pub pair: String,
    /// Interval in milliseconds
    pub interval_ms: i64,
    /// Bucket timestamp in milliseconds
    pub bucket_ts: i64,
    /// Opening price (decimal string, e.g., "0.00003077")
    pub open: String,
    /// Highest price during period (decimal string)
    pub high: String,
    /// Lowest price during period (decimal string)
    pub low: String,
    /// Closing price (decimal string)
    pub close: String,
    /// Trading volume during period (decimal string)
    pub volume: String,
    /// Volume-weighted average price (decimal string)
    pub vwap: String,
    /// Rolling change computed over the retained subscription window
    pub rolling_change: Option<WebSocketRollingChangeData>,
}

// =============================================================================
// WebSocket Documentation Endpoints
// =============================================================================

/// WebSocket: Unified Real-time Data Stream
///
/// **This is a WebSocket endpoint, not HTTP REST.**
///
/// Connect using: `ws://host/ws/v1`, `wss://host/ws/v1`, `ws://host/ws/trader/v1`, or `wss://host/ws/trader/v1`
///
/// ## Overview
/// Single WebSocket connection supporting multiple channel subscriptions.
/// Follows industry patterns (Binance, Coinbase) for multi-channel subscriptions.
///
/// ## Authentication
/// - Preferred: `Authorization: Bearer <jwt>` on WebSocket upgrade request.
/// - Alternative: send `{ "method": "auth", "token": "JWT_TOKEN", "id": 3 }` after connection.
/// - Legacy fallback: `?token=<jwt>` query auth is deprecated and controlled by
///   `WS_ALLOW_QUERY_TOKEN` (default `true`).
///
/// ## Supported Channels
/// | Channel Pattern | Description |
/// |-----------------|-------------|
/// | `ohlc:{token}:{interval_ms}` | OHLC candle updates for a token |
/// | `trades:{token}` | Real-time trade feed for a token |
/// | `sol.usd.price` | Live SOL/USD price feed (Pyth Core Hermes primary, Hyperliquid fallback, cached in Redis) |
/// | `notifications` | User notifications (requires auth) |
/// | `wallet.portfolio:{user_id}` | Wallet portfolio totals in USD (portfolio, SOL, tokens) (requires auth) |
/// | `wallet.ohlc:{user_id}:{window}` | Wallet portfolio chart in USD (requires auth). `window` is `24h|1W|1M|6M|ALL` — rolling hourly buckets ending at the latest snapshot (e.g. `24h` = 24 hours, `1W` = 168 hours). |
/// | `user:{user_id}:optimistic_trades:{token}` | Trader-only optimistic trade overlays for the authenticated user/token |
/// | `user:{user_id}:optimistic_ohlc:{token}:{interval_ms}` | Trader-only optimistic OHLC overlays for the authenticated user/token/interval |
///
/// ## Client Messages
/// ```json
/// // Subscribe to channels
/// { "method": "subscribe", "channels": ["ohlc:TOKEN_MINT:60000", "trades:TOKEN_MINT"], "id": 1 }
///
/// // Subscribe wallet portfolio totals + OHLC windows
/// { "method": "subscribe", "channels": ["wallet.portfolio:USER_ID", "wallet.ohlc:USER_ID:24h"], "id": 2 }
///
/// // Subscribe to your private wallet balance stream (requires auth)
/// // Uses server_wallet_address when present, otherwise falls back to wallet_address
/// { "method": "subscribe", "channels": ["user:USER_ID:balance"], "id": 3 }
///
/// // Subscribe to trader-only optimistic overlays (requires auth)
/// { "method": "subscribe", "channels": ["user:USER_ID:optimistic_trades:TOKEN_MINT", "user:USER_ID:optimistic_ohlc:TOKEN_MINT:60000"], "id": 4 }
///
/// // Unsubscribe from channels
/// { "method": "unsubscribe", "channels": ["ohlc:TOKEN_MINT:60000"], "id": 5 }
///
/// // Authenticate (for private channels like notifications)
/// { "method": "auth", "token": "JWT_TOKEN", "id": 6 }
///
/// // Ping (keepalive)
/// { "method": "ping", "id": 7 }
///
/// // Force a fresh private wallet balance snapshot (requires auth)
/// { "method": "balance.refresh", "id": 8 }
///
/// // One-shot chart history request (mirrors GET /api/v2/chart/history)
/// { "method": "chart.history.v2", "token_mint": "TOKEN_MINT", "interval": "1m", "from": 1710000000000, "to": 1710003600000, "limit": 300, "id": 9 }
///
/// // Trade quote command (asset-to-asset routing)
/// { "method": "trade.quote", "input_mint": "So11111111111111111111111111111111111111112", "output_mint": "TOKEN_MINT", "amount": "1000000", "id": 10 }
///
/// // Hot-path trade prepare while user input is changing (requires auth)
/// { "method": "trade.prepare.update", "input_mint": "So11111111111111111111111111111111111111112", "output_mint": "TOKEN_MINT", "raw_input": "1000000", "slippage_bps": 100, "priority_fee": 10000, "client_sequence": 7, "quote_mode": "strict", "id": 11 }
///
/// // Commit the latest prepared trade snapshot (requires auth, preferred confirm path)
/// { "method": "trade.prepare.commit", "prepared_intent_id": "PREPARED_INTENT_UUID", "expected_client_sequence": 7, "idempotency_key": "abc", "delegated_session_id": "SESSION_UUID", "id": 12 }
///
/// // Canonical trade swap command (legacy/fallback strict quote -> swap)
/// { "method": "trade.swap", "input_mint": "So11111111111111111111111111111111111111112", "output_mint": "TOKEN_MINT", "amount_in": "1000000", "minimum_out": "326203417", "slippage_bps": 100, "quote_id": "QUOTE_UUID", "route_fingerprint": "sha256", "quote_valid_until": 1773749155362, "allow_server_reroute": false, "idempotency_key": "abc", "id": 13 }
///
/// // Trade status command (lookup by order_id)
/// { "method": "trade.status", "order_id": "ORDER_ID_UUID", "id": 14 }
///
/// // Create or replace the active delegated trading session (requires auth)
/// { "method": "trade.session.create", "id": 15 }
///
/// // Get the current delegated trading session (requires auth)
/// { "method": "trade.session.get", "id": 16 }
///
/// // Refresh the current or specified delegated trading session (requires auth)
/// { "method": "trade.session.refresh", "session_id": "SESSION_UUID", "id": 17 }
///
/// // Revoke the current or specified delegated trading session (requires auth)
/// { "method": "trade.session.revoke", "session_id": "SESSION_UUID", "id": 18 }
/// ```
///
/// ## Server Messages
/// - **subscribed**: Confirmation of subscription with list of channels
/// - **unsubscribed**: Confirmation of unsubscription
/// - **authenticated**: Authentication success with user_id
/// - **balance.refresh**: One-shot fresh private wallet balance snapshot response for the authenticated user
/// - **chart.history.v2**: One-shot historical OHLC response matching `/api/v2/chart/history`, plus top-level snapshot stats (`market_cap_usd`, chart-range `volume`, optional `volume_24h`, optional `ath_usd`)
/// - **ohlc_snapshot**: Initial OHLC candles on subscription, including `rolling_change`
/// - **ohlc**: Real-time OHLC candle update, including recomputed `rolling_change`
/// - **trades_snapshot**: Initial trades on subscription
/// - **trade**: Real-time trade update
/// - **sol_usd_price**: SOL/USD price update for `sol.usd.price` channel (`price_usd` and `price_sol` where `price_sol` is 1 USD in SOL)
/// - **trade.quote**: Quote response for `trade.quote` command, including `quote_id`, `route_fingerprint`, and `valid_until`
/// - **trade.prepare.snapshot**: Response to `trade.prepare.update`, containing `prepared_intent_id`, quote fields, route metadata, readiness flags, signer mode, submit rail, and graph preview
/// - **trade.submitted**: Immediate submit response for `trade.swap` and `trade.prepare.commit` (for async v2 submit, queued responses omit `price`/`price_impact_bps` until execution produces authoritative values, but may include provisional rail metadata such as `accepted_rail`, `optimistic_state=jito_accepted`, and `jito_accepted_at_ms`)
/// - **trade.status**: Trade status response for `trade.status`, including provisional execution metadata when available; `optimistic_state=jito_accepted` is not canonical confirmation
/// - **trade.session**: Delegated trading session response for `trade.session.create`/`trade.session.get`/`trade.session.refresh`
/// - **trade.session.revoked**: Session revoke acknowledgement for `trade.session.revoke`
/// - **usertransaction**: Authoritative async lifecycle events (`queued`/`pending`/`confirmed`/`failed`) plus provisional execution metadata like `accepted_rail`, `optimistic_state`, and `jito_accepted_at_ms` when present
/// - **walletportfoliosnapshot**: Wallet portfolio totals snapshot for `wallet.portfolio:{user_id}`, including top-level `usdc_balance`
/// - **walletohlcsnapshot**: Total portfolio USD chart for `wallet.ohlc:{user_id}:{window}` — `data.candles[]` is a rolling hourly series (oldest first): `24h`=24 buckets, `1W`=168, `1M`=720, `6M`=4320, `ALL`=every hourly row stored in ClickHouse for that user up to `as_of_bucket_ts` (often only as many hours as the portfolio job has run). `data.usdc_balance` is the latest snapshot’s top-level USDC balance, while each candle still uses only `bucket_ts`, `open`, `high`, `low`, `close`.
/// - **notification**: User notification (system alerts, token creation status, etc.) for notifications channel
/// - **userbalancesnapshot**: Initial private wallet balance snapshot for `user:{user_id}:balance`
/// - **userbalance**: Real-time private wallet balance update for `user:{user_id}:balance`
/// - **userbalanceinvalidate**: Real-time private wallet balance refetch hint for `user:{user_id}:balance`
/// - **trade.optimistic.overlay**: Trader-only optimistic overlay event for `user:{user_id}:optimistic_trades:*` or `user:{user_id}:optimistic_ohlc:*`
/// - **trade.optimistic.rollback**: Trader-only optimistic rollback event
/// - **trade.optimistic.cleared**: Trader-only optimistic clear event
/// - **pong**: Response to ping
/// - **error**: Error message (`message`, optional `code`, optional `retry_after`, optional `id`)
/// - Sending `trade.send` returns an explicit error (`code=WS_METHOD_REMOVED`)
/// - Trading commands are pair-based and use explicit `input_mint` and `output_mint`
/// - Supported STM routes are `SOL -> STM`, `STM -> SOL`, `USDC -> STM`, and `STM -> USDC`
/// - `USDC -> STM` is exposed as `route_type=composite_atomic` with `execution_strategy=atomic_single_transaction`
/// - `STM -> USDC` is exposed as `route_type=composite` with `execution_strategy=sequential_hybrid`
/// - `trade.prepare.update` and `trade.prepare.commit` are the current websocket hot path for execution. Prepare stores a strict snapshot while the user is editing; commit validates freshness, refreshes stale quotes when possible, rejects route changes, and then submits the strict swap
/// - `trade.prepare.update` and `trade.prepare.commit` require websocket auth and a server wallet
/// - Chart/trade modal confirm should call `trade.prepare.commit` with the latest `prepared_intent_id`; frontend should not confirm with direct `trade.swap` during the normal hot path
/// - `trade.swap` remains available as a legacy/fallback path. For strict swaps with `slippage_bps`, backend canonicalizes `minimum_out` from the strict quote when needed instead of trusting stale client state
/// - Frontend must not reuse `minimum_output` from an older prepare snapshot after the user changes amount or route; once a fresh prepare response arrives, treat server-returned `minimum_out` / `minimum_output` as authoritative
/// - `optimistic_state=jito_accepted` means the Jito rail accepted the signed transaction or bundle. It is a trader-UX signal only and does not replace Yellowstone/RPC confirmation.
/// - `trade.session.*` commands require websocket auth and return session fields including `idle_timeout_ms` and `expires_at_ms`
/// - `user:{user_id}:balance` requires websocket auth and always resolves the balance wallet as `server_wallet_address` first, then falls back to `wallet_address`
/// - `user:{user_id}:optimistic_trades:{token}` and `user:{user_id}:optimistic_ohlc:{token}:{interval_ms}` require websocket auth and only emit trader-private provisional updates; public `trades:*` and `ohlc:*` remain canonical-only
/// - `balance.refresh` requires websocket auth; frontend should auth, subscribe to `user:{user_id}:balance`, then send `balance.refresh` when it needs a fresh snapshot immediately
/// - `ohlcsnapshot` candles are ordered oldest-to-newest by `bucket_ts`
/// - Public live `ohlc:*` updates are a monotonic upsert stream: the same `bucket_ts` may repeat as the current candle evolves, but the server will not emit an older `bucket_ts` after a newer one has already been emitted on that subscription
/// - Frontend should upsert live `ohlc` messages by `bucket_ts` and sort by `bucket_ts`; do not treat the stream as an append-only event log
///
/// ## Supported OHLC Intervals
/// | Display | interval_ms |
/// |---------|-------------|
/// | 1 second | 1000 |
/// | 1 minute | 60000 |
/// | 5 minutes | 300000 |
/// | 15 minutes | 900000 |
/// | 1 hour | 3600000 |
/// | 4 hours | 14400000 |
/// | 1 day | 86400000 |
/// | 7 days | 604800000 |
///
/// ## Rate Limits
/// - Max 10 messages per second per connection
/// - Max 50 subscriptions per connection
///
/// ## Example Flow
/// 1. Connect to `wss://api.stream.fun/ws/trader/v1` for trader traffic, or `wss://api.stream.fun/ws/v1` for the general unified endpoint
/// 2. Subscribe: `{"method":"subscribe","channels":["ohlc:TOKEN:60000","trades:TOKEN"],"id":1}`
/// 3. Receive snapshot: `{"type":"ohlcsnapshot","channel":"ohlc:TOKEN:60000","candles":[...],"rolling_change":{"basis":"subscription_window",...}}`
/// 4. Optionally request REST-like history without subscribing: `{"method":"chart.history.v2","token_mint":"TOKEN","interval":"1m","limit":300,"id":2}`
/// 5. Receive history response: `{"type":"chart.history.v2","token_mint":"TOKEN","interval":"1m","interval_ms":60000,"candles":[...],"market_cap_usd":"12345.67","volume":"456.78","volume_24h":"789.01","ath_usd":"20000","source":"internal","quality":"ok","id":2}`
/// 6. Receive updates: `{"type":"ohlc","channel":"ohlc:TOKEN:60000","data":{...},"rolling_change":{"basis":"subscription_window",...}}`
/// 7. Receive notification: `{"type":"notification","notification_type":"system_alert","payload":{...}}`
/// 8. Receive token creation status: `{"type":"notification","notification_type":"token_create_status","payload":{"event":"token_create_status","status":"pending|confirmed|failed",...}}`
/// 9. Private balance snapshot after auth + subscribe: `{"type":"userbalancesnapshot","channel":"user:USER_ID:balance","data":{"wallet_address":"...","sol_balance":"1.000000000","sol_balance_usd":"140.00","usdc_balance":"25.500000","token_holdings":[],"total_value_usd":"140.00"}}`
/// 10. Force a fresh private balance snapshot: `{"method":"balance.refresh","id":18}`
/// 11. Receive fresh balance response: `{"type":"balance.refresh","channel":"user:USER_ID:balance","data":{"wallet_address":"...","sol_balance":"1.000000000","sol_balance_usd":"140.00","usdc_balance":"25.500000","token_holdings":[],"total_value_usd":"140.00"},"id":18}`
/// 12. Private balance invalidate hint: `{"type":"userbalanceinvalidate","channel":"user:USER_ID:balance","reason":"periodic_reconcile","refresh_after_ms":1500}`
/// 13. Wallet portfolio snapshot: `{"type":"walletportfoliosnapshot","channel":"wallet.portfolio:USER_ID","data":{"portfolio_value_usd":"154.00","sol_holding_usd":"140.00","token_holding_usd":"14.00","usdc_balance":"25.500000","as_of_bucket_ts_ms":1710000000000},"id":19}`
/// 14. Wallet portfolio chart snapshot: `{"type":"walletohlcsnapshot","channel":"wallet.ohlc:USER_ID:24h","data":{"window":"24h","usdc_balance":"25.500000","as_of_bucket_ts":1710000000000,"series_start_bucket_ts":1709913600000,"candles":[...]}}`
///
/// `subscribe` on `ohlc:{token}:{interval_ms}` still establishes a live stream with a retained
/// subscription window. `chart.history.v2` is a one-shot fetch and does not create or modify
/// subscriptions.
#[utoipa::path(
    get,
    path = "/ws/v1",
    responses(
        (status = 101, description = "WebSocket upgrade successful - see message types above"),
        (status = 503, description = "Redis cache unavailable")
    ),
    tag = "WebSocket"
)]
#[allow(dead_code)]
pub async fn unified_websocket_docs() -> &'static str {
    "WebSocket endpoint - connect using ws:// or wss:// protocol"
}

/// WebSocket: Trader Real-time Data Stream
///
/// **This is a WebSocket endpoint, not HTTP REST.**
///
/// This endpoint is additive and currently shares the same protocol and handler as `/ws/v1`,
/// but it is the preferred endpoint for trader traffic during the trade-edge split.
#[utoipa::path(
    get,
    path = "/ws/trader/v1",
    responses(
        (status = 101, description = "WebSocket upgrade successful - see message types above"),
        (status = 503, description = "Redis cache unavailable")
    ),
    tag = "WebSocket"
)]
#[allow(dead_code)]
pub async fn trader_websocket_docs() -> &'static str {
    "Trader WebSocket endpoint - connect using ws:// or wss:// protocol"
}
