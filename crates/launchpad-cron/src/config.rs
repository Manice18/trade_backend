use std::env;

use anyhow::Result;
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct LaunchpadCronConfig {
    pub timer_interval_seconds: u64,
    pub redis_url: String,
    /// How often to run cleanup (in seconds), default 6 hours
    pub cleanup_interval_seconds: u64,
    /// Retention settings
    pub retention: RetentionConfig,
    /// S3 archival settings
    pub s3_archival: S3ArchivalConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct S3ArchivalConfig {
    /// Whether S3 archival is enabled
    pub enabled: bool,
    /// S3 bucket name for trade archives
    pub bucket_name: String,
    /// Key prefix for archived trades (e.g., "archives/trades/")
    pub key_prefix: String,
    /// AWS region
    pub region: String,
    /// Batch size for fetching trades to archive
    pub batch_size: i64,
}

impl Default for S3ArchivalConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bucket_name: String::new(),
            key_prefix: "archives/trades/".to_string(),
            region: "us-east-1".to_string(),
            batch_size: 10000,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct RetentionConfig {
    /// Days to keep raw trades (default: 30)
    pub trades_days: i64,
    /// Days to keep 1s candles (default: 7)
    pub ohlc_1s_days: i64,
    /// Days to keep 1m candles (default: 90)
    pub ohlc_1m_days: i64,
    /// Days to keep 5m candles (default: 180)
    pub ohlc_5m_days: i64,
    /// Days to keep 15m candles (default: 365)
    pub ohlc_15m_days: i64,
    /// Days to keep user metrics (default: 90)
    pub user_metrics_days: i64,
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            trades_days: 30,
            ohlc_1s_days: 7,
            ohlc_1m_days: 90,
            ohlc_5m_days: 180,
            ohlc_15m_days: 365,
            user_metrics_days: 90,
        }
    }
}

impl LaunchpadCronConfig {
    pub fn from_env() -> Result<Self> {
        Ok(Self {
            timer_interval_seconds: env::var("TIMER_INTERVAL_SECONDS")
                .unwrap_or_else(|_| "600".to_string())
                .parse()
                .unwrap_or(600), // 10 minutes by default
            redis_url: env::var("REDIS_URL")
                .unwrap_or_else(|_| "redis://localhost:6380".to_string()),
            cleanup_interval_seconds: env::var("CLEANUP_INTERVAL_SECONDS")
                .unwrap_or_else(|_| "21600".to_string()) // 6 hours
                .parse()
                .unwrap_or(21600),
            retention: RetentionConfig {
                trades_days: env::var("RETENTION_TRADES_DAYS")
                    .unwrap_or_else(|_| "30".to_string())
                    .parse()
                    .unwrap_or(30),
                ohlc_1s_days: env::var("RETENTION_OHLC_1S_DAYS")
                    .unwrap_or_else(|_| "7".to_string())
                    .parse()
                    .unwrap_or(7),
                ohlc_1m_days: env::var("RETENTION_OHLC_1M_DAYS")
                    .unwrap_or_else(|_| "90".to_string())
                    .parse()
                    .unwrap_or(90),
                ohlc_5m_days: env::var("RETENTION_OHLC_5M_DAYS")
                    .unwrap_or_else(|_| "180".to_string())
                    .parse()
                    .unwrap_or(180),
                ohlc_15m_days: env::var("RETENTION_OHLC_15M_DAYS")
                    .unwrap_or_else(|_| "365".to_string())
                    .parse()
                    .unwrap_or(365),
                user_metrics_days: env::var("RETENTION_USER_METRICS_DAYS")
                    .unwrap_or_else(|_| "90".to_string())
                    .parse()
                    .unwrap_or(90),
            },
            s3_archival: S3ArchivalConfig {
                enabled: env::var("S3_ARCHIVAL_ENABLED")
                    .unwrap_or_else(|_| "false".to_string())
                    .parse()
                    .unwrap_or(false),
                bucket_name: env::var("S3_ARCHIVAL_BUCKET").unwrap_or_else(|_| String::new()),
                key_prefix: env::var("S3_ARCHIVAL_KEY_PREFIX")
                    .unwrap_or_else(|_| "archives/trades/".to_string()),
                region: env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".to_string()),
                batch_size: env::var("S3_ARCHIVAL_BATCH_SIZE")
                    .unwrap_or_else(|_| "10000".to_string())
                    .parse()
                    .unwrap_or(10000),
            },
        })
    }
}
