use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use deadpool_redis::Pool;
use redis::AsyncCommands;
use rust_decimal::prelude::ToPrimitive;
use serde_json::json;
use tokio::sync::RwLock;
use tokio::time::interval;
use tracing::{error, info, warn};

use crate::archival::S3ArchivalService;
use crate::config::LaunchpadCronConfig;
use db::config::DatabaseManager;
use db::token_indexing::{RetentionQueries, TradeIndexingQueries, TradeStatistics};

pub const TRADE_STATS_CACHE_KEY_24H: &str = "launchpad:trade_stats:24h";
pub const TRADE_STATS_CACHE_KEY_ALL: &str = "launchpad:trade_stats:all";

pub struct LaunchpadCronService {
    trade_queries: TradeIndexingQueries,
    retention_queries: RetentionQueries,
    redis_pool: Pool,
    config: LaunchpadCronConfig,
    archival_service: Option<Arc<RwLock<S3ArchivalService>>>,
}

impl LaunchpadCronService {
    pub fn new(
        trade_queries: TradeIndexingQueries,
        retention_queries: RetentionQueries,
        redis_pool: Pool,
        config: LaunchpadCronConfig,
        archival_service: Option<S3ArchivalService>,
    ) -> Self {
        Self {
            trade_queries,
            retention_queries,
            redis_pool,
            config,
            archival_service: archival_service.map(|s| Arc::new(RwLock::new(s))),
        }
    }

    /// Create service from DatabaseManager (convenience constructor)
    /// Initializes S3 archival if enabled in config
    pub async fn from_db_manager(
        db_manager: DatabaseManager,
        redis_pool: Pool,
        config: LaunchpadCronConfig,
    ) -> Result<Self> {
        let retention_queries = RetentionQueries::new(db_manager.clone());

        // Initialize S3 archival service if enabled
        let archival_service = if config.s3_archival.enabled {
            match S3ArchivalService::new(config.s3_archival.clone(), retention_queries.clone())
                .await
            {
                Ok(service) => {
                    info!("S3 archival service initialized");
                    Some(service)
                }
                Err(e) => {
                    warn!(error = %e, "Failed to initialize S3 archival service, continuing without archival");
                    None
                }
            }
        } else {
            info!("S3 archival is disabled");
            None
        };

        Ok(Self {
            trade_queries: TradeIndexingQueries::new(db_manager),
            retention_queries,
            redis_pool,
            config,
            archival_service: archival_service.map(|s| Arc::new(RwLock::new(s))),
        })
    }

    pub async fn start(self) -> Result<()> {
        info!(
            interval_seconds = self.config.timer_interval_seconds,
            cleanup_interval_seconds = self.config.cleanup_interval_seconds,
            "Starting launchpad cron service"
        );

        // Run initial tasks
        self.refresh_trade_statistics().await?;

        // Create two tickers: one for stats, one for cleanup
        let mut stats_ticker = interval(Duration::from_secs(self.config.timer_interval_seconds));
        let mut cleanup_ticker =
            interval(Duration::from_secs(self.config.cleanup_interval_seconds));

        loop {
            tokio::select! {
                _ = stats_ticker.tick() => {
                    if let Err(err) = self.refresh_trade_statistics().await {
                        error!(error = %err, "Failed to refresh launchpad trade statistics");
                    }
                }
                _ = cleanup_ticker.tick() => {
                    if let Err(err) = self.run_retention_cleanup().await {
                        error!(error = %err, "Failed to run retention cleanup");
                    }
                }
            }
        }
    }

    /// Run data retention cleanup with optional S3 archival
    async fn run_retention_cleanup(&self) -> Result<()> {
        info!("Starting data retention cleanup");

        let retention = &self.config.retention;

        // Archive trades to S3 BEFORE deletion (if enabled)
        if let Some(archival_service) = &self.archival_service {
            info!("Archiving old trades to S3 before deletion");
            match archival_service
                .read()
                .await
                .archive_old_trades(retention.trades_days)
                .await
            {
                Ok(result) => {
                    info!(
                        trades_archived = result.trades_archived,
                        files_created = result.files_created,
                        bytes_uploaded = result.bytes_uploaded,
                        "Trade archival to S3 completed"
                    );
                }
                Err(e) => {
                    error!(error = %e, "Trade archival failed - aborting cleanup to prevent data loss");
                    return Err(e);
                }
            }
        }

        // Now proceed with deletion
        match self
            .retention_queries
            .run_full_cleanup(
                retention.trades_days,
                retention.ohlc_1s_days,
                retention.ohlc_1m_days,
                retention.ohlc_5m_days,
                retention.ohlc_15m_days,
                retention.user_metrics_days,
            )
            .await
        {
            Ok(result) => {
                info!(
                    trades_deleted = result.trades_deleted,
                    candles_deleted = result.candles_deleted,
                    user_metrics_deleted = result.user_metrics_deleted,
                    "Data retention cleanup completed"
                );
            }
            Err(e) => {
                warn!(error = %e, "Data retention cleanup failed");
                return Err(e);
            }
        }

        Ok(())
    }

    async fn refresh_trade_statistics(&self) -> Result<()> {
        // Read SOL/USD price from global cache (refreshed by background job every 30s)
        let sol_usd_price = {
            let mut conn = self.redis_pool.get().await?;
            let cached: Option<String> = conn.get("solana:price").await.ok();
            cached
                .as_deref()
                .and_then(|s| {
                    serde_json::from_str::<f64>(s)
                        .ok()
                        .or_else(|| s.parse().ok())
                })
                .unwrap_or(140.0)
        };

        // Refresh both 24h and all-time statistics
        let stats_24h = self
            .trade_queries
            .get_trade_statistics(sol_usd_price, "24h")
            .await?;

        let stats_all = self
            .trade_queries
            .get_trade_statistics(sol_usd_price, "all")
            .await?;

        self.write_stats_to_cache(&stats_24h, TRADE_STATS_CACHE_KEY_24H)
            .await?;
        self.write_stats_to_cache(&stats_all, TRADE_STATS_CACHE_KEY_ALL)
            .await?;

        info!("Launchpad trade statistics cache updated (24h and all-time)");
        Ok(())
    }

    async fn write_stats_to_cache(&self, stats: &TradeStatistics, cache_key: &str) -> Result<()> {
        let payload = json!({
            "total_volume_usd": stats.total_volume_usd.to_f64().unwrap_or(0.0),
            "unique_traders": stats.unique_traders,
            "total_launched_tokens": stats.total_launched_tokens,
            "updated_at": Utc::now().to_rfc3339(),
        });

        let mut conn = self.redis_pool.get().await?;
        let ttl_seconds = self.config.timer_interval_seconds;
        conn.set_ex::<_, _, ()>(cache_key, payload.to_string(), ttl_seconds)
            .await?;
        Ok(())
    }
}
