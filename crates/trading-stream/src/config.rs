use std::env;

#[derive(Debug, Clone)]
pub struct RedpandaConfig {
    pub brokers: String,
    pub security_protocol: String,
    pub sasl_mechanism: Option<String>,
    pub sasl_username: Option<String>,
    pub sasl_password: Option<String>,
}

impl RedpandaConfig {
    pub fn from_env() -> Self {
        Self {
            brokers: env::var("REDPANDA_BROKERS").unwrap_or_else(|_| "localhost:19092".to_string()),
            security_protocol: env::var("REDPANDA_SECURITY_PROTOCOL")
                .unwrap_or_else(|_| "plaintext".to_string()),
            sasl_mechanism: env::var("REDPANDA_SASL_MECHANISM").ok(),
            sasl_username: env::var("REDPANDA_SASL_USERNAME").ok(),
            sasl_password: env::var("REDPANDA_SASL_PASSWORD").ok(),
        }
    }
}

// Topic names
pub mod topics {
    pub const RAW_TRADES: &str = "streamfun.raw.trades";
    pub const RAW_TOKENS: &str = "streamfun.raw.tokens";
    pub const DERIVED_OHLC: &str = "streamfun.derived.ohlc";
    pub const DERIVED_AGGREGATIONS: &str = "streamfun.derived.aggregations";
    pub const DERIVED_MARKET_SNAPSHOTS: &str = "streamfun.derived.market_snapshots";
    pub const TRADE_CONFIRMATIONS: &str = "streamfun.trade.confirmations";

    // Future trading topics
    pub const ORDERS_PENDING: &str = "streamfun.orders.pending";
    pub const ORDERS_PENDING_STM_HOT: &str = "trade.submit.requested.stm_hot";
    pub const ORDERS_PENDING_STM_COLD: &str = "trade.submit.requested.stm_cold";
    pub const ORDERS_PENDING_JUPITER: &str = "trade.submit.requested.jupiter";
    pub const ORDERS_EXECUTION: &str = "streamfun.orders.execution";
    pub const ORDERS_COMPLETED: &str = "streamfun.orders.completed";
}
