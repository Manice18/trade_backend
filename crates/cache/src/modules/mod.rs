// Redis cache modules - focused, single-responsibility abstractions

mod job_queue;
mod jwt_blacklist_store;
mod profile_cache;
mod rate_limit_store;
mod session_store;
mod token_cache;

// Trading cache modules
pub mod aggregation_cache;
pub mod external_live_current_ohlc_cache;
pub mod external_ohlc_cache;
pub mod ohlc_cache;
pub mod optimistic_trade_overlay_cache;
pub mod private_optimistic_graph_cache;
pub mod pubsub_dispatcher;
pub mod token_details_cache;
pub mod trade_feed_cache;
pub mod trading_cache;

pub use job_queue::JobQueue;
pub use jwt_blacklist_store::JwtBlacklistStore;
pub use profile_cache::ProfileCache;
pub use rate_limit_store::{RateLimitResult, RateLimitStore};
pub use session_store::SessionStore;
pub use token_cache::TokenCache;

// Trading cache re-exports
pub use aggregation_cache::{
    AggregationCache, CachedTokenMetrics, CachedTradeStats, CachedTrader, CachedTrendingToken,
    CachedUserPnl,
};
pub use external_live_current_ohlc_cache::ExternalLiveCurrentOhlcCache;
pub use external_ohlc_cache::ExternalOhlcCache;
pub use ohlc_cache::{CachedOhlcCandle, OhlcCache};
pub use optimistic_trade_overlay_cache::{
    OptimisticTradeLifecycleState, OptimisticTradeOverlay, OptimisticTradeOverlayCache,
};
pub use private_optimistic_graph_cache::{
    PrivateOptimisticGraphCache, PrivateOptimisticGraphOverlay, PrivateOptimisticOverlayState,
};
pub use pubsub_dispatcher::{
    DispatcherStats, PubSubDispatcher, PubSubDispatcherConfig, Subscription,
};
pub use token_details_cache::{CachedTokenDetails, TokenDetailsCache, TokenPriceReference};
pub use trade_feed_cache::{CachedTrade, TradeFeedCache};
pub use trading_cache::{OhlcSubscription, TokenDetailsSubscription, TradingCache};
