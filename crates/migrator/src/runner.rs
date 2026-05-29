use anyhow::Result;
use db::config::DatabaseManager;
use tokio::sync::mpsc;
use tracing::{error, info};

use crate::config::MigratorConfig;
use crate::keeper::MigratorKeeper;
use crate::service::MigratorService;
use db::token_indexing::TokenMigrationsQueries;

/// Start the migrator service and return the keeper for integration
pub async fn start_migrator_service(db_manager: DatabaseManager) -> Result<Option<MigratorKeeper>> {
    // Load migrator configuration
    let config = match MigratorConfig::from_env() {
        Ok(cfg) => cfg,
        Err(e) => {
            info!(
                "Migrator config not available or invalid: {e}. Migrator service will be disabled.",
            );
            return Ok(None);
        }
    };

    info!("Initializing migrator service...");

    // Create migration channel
    let (migration_tx, migration_rx) = mpsc::channel(100);

    // Create queries
    let migration_queries = TokenMigrationsQueries::new(db_manager.clone());

    // Create migrator service
    let mut migrator_service =
        MigratorService::new(config.clone(), migration_queries.clone(), migration_rx);

    // Start migrator service in background
    tokio::spawn(async move {
        if let Err(e) = migrator_service.start().await {
            error!("Migrator service error: {e}");
        }
    });

    // Create and return keeper
    let keeper = MigratorKeeper::new(config, migration_queries, migration_tx);

    info!("Migrator service started successfully");
    Ok(Some(keeper))
}
