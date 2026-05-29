use db::config::{DatabaseConfig, DatabaseManager};
use indexer::{
    services::{BackfillIndexer, CreateIndexer, SwapIndexer},
    utils::{
        config::{IndexerConfig, TradingStreamConfig},
        constants::STREAM_FUN_PROGRAM,
        price_fetcher::spawn_price_updater,
        retry::{with_retry, RetryConfig},
    },
};
// use migrator;
use trading_stream::{ensure_topics, RedpandaConfig};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Initialize rustls crypto provider
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    // Initialize unified observability (tracing + Sentry)
    let _observability_guard = shared::init_observability(shared::ObservabilityConfig::indexer())?;

    let config = IndexerConfig::from_env()?;

    // Select endpoints and config address based on environment
    let (rpc_endpoint, yellowstone_grpc_endpoint, stream_fun_config_address, x_token_key) =
        if config.is_devnet {
            tracing::info!("Starting indexer in DEVNET mode");
            (
                config.rpc_endpoint_devnet.clone(),
                config.yellowstone_grpc_endpoint_devnet.clone(),
                config.stream_fun_config_address_devnet.clone(),
                config.x_token_key_devnet.clone(),
            )
        } else {
            tracing::info!("Starting indexer in MAINNET mode");
            (
                config.rpc_endpoint.clone(),
                config.yellowstone_grpc_endpoint.clone(),
                config.stream_fun_config_address.clone(),
                config.x_token_key.clone(),
            )
        };

    // Log trading stream configuration
    let trading_config = TradingStreamConfig::from_env();
    tracing::info!(
        redpanda_enabled = trading_config.redpanda_enabled,
        dual_write = trading_config.dual_write,
        postgres_fallback = trading_config.postgres_fallback,
        "Trading stream configuration"
    );

    if trading_config.redpanda_enabled {
        let redpanda_config = RedpandaConfig::from_env();
        ensure_topics(&redpanda_config).await?;
        tracing::info!(
            brokers = %redpanda_config.brokers,
            security_protocol = %redpanda_config.security_protocol,
            "Redpanda connection configured"
        );
    }

    // Create database manager (single DB)
    let db_manager =
        DatabaseManager::new(DatabaseConfig::single_db(config.database_url.clone())).await?;

    // Start migrator service and get keeper
    // let migrator_keeper = migrator::start_migrator_service(db_manager.clone())
    //     .await
    //     .unwrap_or_else(|e| {
    //         tracing::warn!(
    //             "Failed to start migrator service: {}. Continuing without migrator.",
    //             e
    //         );
    //         None
    //     });

    // Create indexer instances
    let create_indexer = CreateIndexer::new(db_manager.clone());

    // Start SOL/USD price updater for recording historical prices
    let sol_usd_price = spawn_price_updater();
    tracing::info!("Started SOL/USD price updater for historical price recording");

    // Create swap indexer instance with migrator keeper and price reference
    // Note: SwapIndexer only produces to Redpanda, Transformer handles all data writes
    let swap_indexer = SwapIndexer::new(
        stream_fun_config_address,
        config.default_migration_threshold,
        config.initial_total_supply,
    )
    // .with_migrator_keeper(migrator_keeper)
    .with_sol_usd_price(sol_usd_price);

    // Load retry configuration
    let retry_config = RetryConfig::from_env();
    tracing::info!(
        enabled = retry_config.enabled,
        initial_delay_ms = retry_config.initial_delay_ms,
        max_delay_ms = retry_config.max_delay_ms,
        max_retries = retry_config.max_retries,
        "Indexer retry configuration loaded"
    );

    // Start periodic backfill task
    tracing::info!("Starting backfill task");
    let backfill = BackfillIndexer::new(
        db_manager.clone(),
        rpc_endpoint.clone(),
        config.default_migration_threshold,
        config.initial_total_supply,
    );
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(
            config.indexer_interval_seconds,
        ));
        loop {
            interval.tick().await;
            if let Err(e) = backfill.run_once().await {
                tracing::warn!("Backfill sweep failed: {:?}", e);
            }
        }
    });

    // Run both subscriptions concurrently with retry logic
    tracing::info!("Starting Create and Swap transaction subscriptions in parallel with retry...");

    // Clone values for the async closures
    let create_endpoint = yellowstone_grpc_endpoint.clone();
    let create_token = x_token_key.clone();
    let swap_endpoint = yellowstone_grpc_endpoint.clone();
    let swap_token = x_token_key.clone();
    let create_retry_config = retry_config.clone();
    let swap_retry_config = retry_config.clone();

    let create_handle = tokio::spawn(async move {
        with_retry(&create_retry_config, "create_subscription", || {
            let endpoint = create_endpoint.clone();
            let token = create_token.clone();
            let indexer = create_indexer.clone();
            async move {
                tracing::info!("Connecting to Geyser for Create transactions...");
                let client = IndexerConfig::setup_geyser_client(
                    endpoint.as_str(),
                    Some(token),
                    None,
                    None,
                    None,
                    Some(1024 * 1024 * 1024),
                )
                .await
                .map_err(|e| format!("Failed to create Geyser client: {e}"))?;

                indexer
                    .subscribe_create_transactions(client, STREAM_FUN_PROGRAM.to_string())
                    .await
                    .map_err(|e| format!("Create subscription error: {e}"))
            }
        })
        .await
    });

    let swap_handle = tokio::spawn(async move {
        with_retry(&swap_retry_config, "swap_subscription", || {
            let endpoint = swap_endpoint.clone();
            let token = swap_token.clone();
            let indexer = swap_indexer.clone();
            async move {
                tracing::info!("Connecting to Geyser for Swap transactions...");
                let client = IndexerConfig::setup_geyser_client(
                    endpoint.as_str(),
                    Some(token),
                    None,
                    None,
                    None,
                    Some(1024 * 1024 * 1024),
                )
                .await
                .map_err(|e| format!("Failed to create Geyser client: {e}"))?;

                indexer
                    .subscribe_swap_transactions(client, STREAM_FUN_PROGRAM.to_string())
                    .await
                    .map_err(|e| format!("Swap subscription error: {e}"))
            }
        })
        .await
    });

    // Wait for both handles
    let (create_result, swap_result) = tokio::join!(create_handle, swap_handle);

    // Handle task panics and subscription errors
    match create_result {
        Ok(Ok(())) => tracing::info!("Create subscription completed successfully"),
        Ok(Err(e)) => {
            tracing::error!("Create subscription failed after retries: {e}");
            return Err(e.into());
        }
        Err(e) => {
            tracing::error!("Create subscription task panicked: {e}");
            return Err(format!("Create task panic: {e}").into());
        }
    }

    match swap_result {
        Ok(Ok(())) => tracing::info!("Swap subscription completed successfully"),
        Ok(Err(e)) => {
            tracing::error!("Swap subscription failed after retries: {e}");
            return Err(e.into());
        }
        Err(e) => {
            tracing::error!("Swap subscription task panicked: {e}");
            return Err(format!("Swap task panic: {e}").into());
        }
    }

    Ok(())
}
