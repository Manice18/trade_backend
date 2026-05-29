use std::env;

/// Redpanda/Kafka connection configuration.
///
/// Mirrors the structure used by the trading-stream crate so that all
/// Redpanda-based services share a consistent configuration surface.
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

/// Environment-driven configuration for the notifications consumer.
#[derive(Debug, Clone)]
pub struct NotificationsConfig {
    pub redpanda: RedpandaConfig,
    pub group_id: String,
    pub enabled: bool,
}

impl NotificationsConfig {
    pub fn from_env() -> Self {
        let redpanda = RedpandaConfig::from_env();
        let group_id = env::var("NOTIFICATIONS_CONSUMER_GROUP_ID")
            .unwrap_or_else(|_| "streamfun-notifications-consumer".to_string());
        let enabled = env::var("NOTIFICATIONS_REDPANDA_ENABLED")
            .map(|v| v.to_lowercase())
            .map(|v| v == "true" || v == "1" || v == "yes")
            .unwrap_or(false);

        Self {
            redpanda,
            group_id,
            enabled,
        }
    }
}

/// Notification-related topic names.
pub mod topics {
    pub const STREAM_EVENTS: &str = "streamfun.notifications.stream_events";
    pub const WALLET_EVENTS: &str = "streamfun.notifications.wallet_events";
    pub const TOKEN_EVENTS: &str = "streamfun.notifications.token_events";
    pub const USER_EVENTS: &str = "streamfun.notifications.user_events";
}
