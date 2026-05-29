use crate::{
    services::{CreateIndexer, SwapIndexer},
    utils::{
        config::IndexerConfig, constants::STREAM_FUN_PROGRAM, price_fetcher::spawn_price_updater,
    },
};
use anyhow::Result;
use db::config::DatabaseManager;
// use migrator;
use tracing::{error, info};

/// Start the indexer services
/// This function initializes and starts both the create and swap indexers
/// It runs in the background and will continue processing transactions until the process exits
pub async fn start_indexers(db_manager: DatabaseManager) -> Result<()> {
    info!("Initializing indexer services...");

    // Load indexer configuration
    let config = IndexerConfig::from_env()?;

    // Start migrator service and get keeper
    // let migrator_keeper = migrator::start_migrator_service(db_manager.clone())
    //     .await
    //     .unwrap_or_else(|e| {
    //         info!(
    //             "Failed to start migrator service: {}. Continuing without migrator.",
    //             e
    //         );
    //         None
    //     });

    // Create indexer instances
    let create_indexer = CreateIndexer::new(db_manager.clone());

    // Start SOL/USD price updater for recording historical prices
    let sol_usd_price = spawn_price_updater();
    info!("Started SOL/USD price updater for historical price recording");

    // Note: SwapIndexer only produces to Redpanda, Transformer handles all data writes
    let swap_indexer = SwapIndexer::new(
        config.stream_fun_config_address.clone(),
        config.default_migration_threshold,
        config.initial_total_supply,
    )
    // .with_migrator_keeper(migrator_keeper)
    .with_sol_usd_price(sol_usd_price);

    // Setup gRPC clients
    let create_client = IndexerConfig::setup_geyser_client(
        config.yellowstone_grpc_endpoint.as_str(),
        Some(config.x_token_key.clone()),
        None,
        None,
        None,
        Some(1024 * 1024 * 1024),
    )
    .await
    .map_err(|e| anyhow::anyhow!("Failed to setup create client: {e}"))?;

    let swap_client = IndexerConfig::setup_geyser_client(
        config.yellowstone_grpc_endpoint.as_str(),
        Some(config.x_token_key.clone()),
        None,
        None,
        None,
        Some(1024 * 1024 * 1024),
    )
    .await
    .map_err(|e| anyhow::anyhow!("Failed to setup swap client: {e}"))?;

    info!("Starting Create and Swap transaction subscriptions in parallel...");

    // Run both subscriptions concurrently
    let (create_result, swap_result) = tokio::join!(
        create_indexer.subscribe_create_transactions(create_client, STREAM_FUN_PROGRAM.to_string()),
        swap_indexer.subscribe_swap_transactions(swap_client, STREAM_FUN_PROGRAM.to_string())
    );

    // Handle errors from both subscriptions
    if let Err(e) = create_result {
        error!("Create transaction subscription failed: {}", e);
        return Err(e);
    }
    if let Err(e) = swap_result {
        error!("Swap transaction subscription failed: {}", e);
        return Err(e);
    }

    Ok(())
}
