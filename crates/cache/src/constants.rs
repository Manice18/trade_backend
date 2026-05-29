// Redis key prefixes
// Used to namespace different types of cached data
pub const USER_PROFILE: &str = "user_profile";
pub const SESSION: &str = "session";
pub const RATE_LIMIT: &str = "rate_limit";
pub const JOBS: &str = "jobs";
pub const USERNAME_TO_ID: &str = "username_to_id";
pub const PRIVY_SESSION: &str = "privy_session";
pub const PRIVY_OAUTH_SESSION: &str = "privy_oauth_session";

// TTL constants (in seconds)
// User data - low to moderate churn
pub const TTL_USER_PROFILE: u64 = 180; // 3 minutes
pub const TTL_USERNAME_TO_ID: u64 = 1800; // 30 minutes

// Session management
pub const TTL_SESSION: u64 = 86400; // 24 hours
pub const TTL_PRIVY_SESSION: u64 = 86400; // 24 hours
pub const TTL_PRIVY_OAUTH_SESSION: u64 = 600; // 10 minutes

// Token API caching (10 minutes)
pub const TTL_TOKEN_API: u64 = 600;

// Token API key prefixes
pub const TOKEN_NEW: &str = "token_new";
pub const TOKEN_TOP_TRADERS: &str = "token_top_traders";
pub const TOKEN_TRENDING: &str = "token_trending";

// SCAN parameters for safe key iteration (replaces blocking KEYS command)
pub const SCAN_COUNT: usize = 100; // Number of keys to fetch per SCAN iteration

// Trading hot store TTLs
pub const TTL_OHLC_CANDLE: u64 = 86400; // 24 hours
pub const TTL_RECENT_TRADES: u64 = 3600; // 1 hour
pub const TTL_TOKEN_METRICS: u64 = 30; // 30 seconds (hot data)
pub const TTL_TRENDING: u64 = 60; // 1 minute
pub const TTL_USER_PNL: u64 = 300; // 5 minutes
pub const TTL_TOP_TRADERS: u64 = 300; // 5 minutes
pub const TTL_PROCESSED_TX: u64 = 86400; // 24 hours (idempotency)

// Trading key prefixes
pub const PREFIX_OHLC: &str = "ohlc";
pub const PREFIX_EXTERNAL_OHLC_LEGACY: &str = "external_ohlc";
pub const PREFIX_EXTERNAL_CURRENT_CANDLE_LEGACY: &str = "external_current_candle";
pub const PREFIX_EXTERNAL_OHLC_V2: &str = "external_ohlc_v2";
pub const PREFIX_EXTERNAL_CURRENT_CANDLE_V2: &str = "external_current_candle_v2";
pub const PREFIX_EXTERNAL_LIVE_CURRENT_CANDLE_V1: &str = "external_live_current_candle_v1";
pub const PREFIX_EXTERNAL_LIVE_OHLC_CHANNEL: &str = "external_live_ohlc";
pub const PREFIX_TRADES: &str = "trades";
pub const PREFIX_TOKEN_METRICS: &str = "token_metrics";
pub const PREFIX_TRENDING: &str = "trending";
pub const PREFIX_USER_PNL: &str = "user_pnl";
pub const PREFIX_TOP_TRADERS: &str = "top_traders";
pub const PREFIX_PROCESSED: &str = "processed";
pub const PREFIX_RAW_TRADE_EMITTED: &str = "raw_trade_emitted";
pub const PREFIX_CANONICAL_PUBLIC_FAST_PATH: &str = "canonical_public_fast_path";
pub const PREFIX_TRADE_LATENCY: &str = "trade_latency";
pub const PREFIX_TRADE_SUBMIT_CLAIM: &str = "trade_submit_claim";
pub const PREFIX_TRADE_RAIL_SCORE: &str = "trade_rail_score";
pub const PREFIX_TRADE_STATS: &str = "trade_stats";
pub const PREFIX_OPTIMISTIC_TRADE_ORDER: &str = "optimistic_trade_order";
pub const PREFIX_OPTIMISTIC_TRADE_TOKEN: &str = "optimistic_trade_token";
pub const PREFIX_OPTIMISTIC_TRADE_TOMBSTONE: &str = "optimistic_trade_tombstone";
pub const PREFIX_OPTIMISTIC_TRADE_CHANNEL: &str = "optimistic_trade_channel";
pub const PREFIX_OPTIMISTIC_OHLC_CHANNEL: &str = "optimistic_ohlc_channel";
pub const PENDING_TRADE_SIGNATURES: &str = "pending_trade_signatures";
pub const QUEUED_TRADE_ORDERS: &str = "queued_trade_orders";
pub const PENDING_TRADE_PAYLOAD_PREFIX: &str = "pending_trade_payload";
pub const TRADE_CONFIRMATION_QUEUE: &str = "trade_confirmations";
/// Realtime token details hot-store key prefix (WebSocket `token:{mint}` channel).
pub const PREFIX_TOKEN_DETAILS: &str = "token_details";
/// REST token details response cache key prefix.
pub const PREFIX_TOKEN_API_DETAILS: &str = "token_api_details";
pub const PREFIX_TOKEN_VESTING: &str = "token_vesting";
pub const PREFIX_CREATOR_TRADING_FEES: &str = "creator_trading_fees";
pub const PREFIX_TOKEN_PRICE_REF: &str = "token_price_ref";
pub const PREFIX_EXTERNAL_FEED_INTEREST: &str = "external_feed_interest";
pub const PREFIX_EXTERNAL_FEED_INDEX: &str = "external_feed_index";
// Token details TTLs
pub const TTL_TOKEN_DETAILS: u64 = 60; // 60 seconds
pub const TTL_TOKEN_PRICE_REF: u64 = 60; // 60 seconds (24h reference price)

// Active tokens tracking (ZSET for 24h price refresh job)
pub const KEY_ACTIVE_TOKENS: &str = "active_tokens";

// User balance and transaction history
pub const PREFIX_USER_BALANCE: &str = "user_balance";
pub const PREFIX_USER_TRANSACTIONS: &str = "user_transactions";
pub const TTL_USER_BALANCE: u64 = 30; // 30 seconds (hot data, refreshed on trade)
pub const TTL_USER_TRANSACTIONS: u64 = 60; // 60 seconds (first page only)

pub fn cluster_cache_namespace() -> &'static str {
    if std::env::var("IS_DEVNET")
        .map(|value| value.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
    {
        "devnet"
    } else {
        "mainnet"
    }
}

pub fn cluster_scoped_prefix(prefix: &str) -> String {
    format!("{prefix}:{}", cluster_cache_namespace())
}
