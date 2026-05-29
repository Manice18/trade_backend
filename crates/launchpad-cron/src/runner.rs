use anyhow::Result;
use cache::RedisManager;
use deadpool_redis::{Config, Runtime};
use std::sync::Arc;
use tracing::info;

use crate::{config::LaunchpadCronConfig, service::LaunchpadCronService};
use db::config::DatabaseManager;

pub async fn start_launchpad_cron(
    db_manager: DatabaseManager,
    redis_manager: Option<Arc<RedisManager>>,
) -> Result<()> {
    let config = match LaunchpadCronConfig::from_env() {
        Ok(cfg) => cfg,
        Err(e) => {
            tracing::error!("Failed to load LaunchpadCronConfig: {e}");
            return Err(anyhow::anyhow!("Failed to load LaunchpadCronConfig: {e}"));
        }
    };

    let redis_pool = if let Some(manager) = redis_manager {
        tracing::info!("Using unified RedisManager for launchpad cron");
        manager.handle().pool().clone()
    } else {
        tracing::info!("Creating separate Redis pool for launchpad cron (legacy)");
        let redis_cfg = Config::from_url(&config.redis_url);
        redis_cfg
            .create_pool(Some(Runtime::Tokio1))
            .map_err(|e| anyhow::anyhow!("Failed to create Redis pool: {e}"))?
    };

    // Use the convenience constructor that creates both query objects
    // This is async because it initializes S3 client if archival is enabled
    let launchpad_cron_service =
        LaunchpadCronService::from_db_manager(db_manager, redis_pool, config).await?;

    tokio::spawn(async move {
        if let Err(e) = launchpad_cron_service.start().await {
            tracing::error!(error = %e, "Launchpad cron service stopped");
        }
    });

    info!("Launchpad cron service initialized");
    Ok(())
}
