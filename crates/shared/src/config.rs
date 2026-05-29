use serde::Deserialize;
use std::env;

pub fn parse_bool_env(name: &str, default: bool) -> bool {
    env::var(name)
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(default)
}

pub fn trading_optimistic_overlay_enabled() -> bool {
    parse_bool_env("TRADING_OPTIMISTIC_OVERLAY_ENABLED", false)
}

#[derive(Debug, Deserialize, Clone)]
pub struct Config {
    pub database_url: String,
    pub redis_url: String,
    pub port: u16,
    pub jwt_secret: String,
}

impl Config {
    #[allow(clippy::result_large_err)]
    pub fn from_env() -> Result<Self, figment::Error> {
        figment::Figment::new()
            .merge(figment::providers::Env::prefixed("APP_"))
            .extract()
    }
}

#[derive(Debug, Clone)]
pub struct RedisConfig {
    pub url: String,
    pub pool_max_size: Option<usize>,
    pub pool_min_idle: Option<usize>,
    pub command_timeout_ms: Option<u64>,
    pub enable_tls: bool,
    pub cluster_mode: bool,
}

impl RedisConfig {
    pub fn from_env() -> Self {
        Self {
            url: env::var("REDIS_URL").unwrap_or_else(|_| "redis://localhost:6380".to_string()),
            pool_max_size: env::var("REDIS_POOL_MAX_SIZE")
                .ok()
                .and_then(|s| s.parse().ok()),
            pool_min_idle: env::var("REDIS_POOL_MIN_IDLE")
                .ok()
                .and_then(|s| s.parse().ok()),
            command_timeout_ms: env::var("REDIS_COMMAND_TIMEOUT_MS")
                .ok()
                .and_then(|s| s.parse().ok()),
            enable_tls: env::var("REDIS_TLS")
                .unwrap_or_else(|_| "false".to_string())
                .parse()
                .unwrap_or(false),
            cluster_mode: env::var("REDIS_CLUSTER")
                .unwrap_or_else(|_| "false".to_string())
                .parse()
                .unwrap_or(false),
        }
    }
}
