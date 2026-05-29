use anyhow::Result;
use db::{config::DatabaseConfig, DatabaseManager};
use shared::ObservabilityConfig;
use tokio::time::{sleep, Duration};
use tracing::{info, warn};
use wallet_indexer::{
    admin::ensure_topics,
    config::{setup_geyser_client, RedpandaConfig, WalletIndexerConfig},
    wallet_indexer::WalletIndexer,
};

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize rustls crypto provider
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    // Initialize observability
    let _observability_guard = shared::init_observability(ObservabilityConfig::indexer())?;

    let indexer_config = WalletIndexerConfig::from_env()?;

    // Select Yellowstone endpoint and token based on environment
    let (yellowstone_grpc_endpoint, x_token_key) = if indexer_config.is_devnet {
        info!("Starting wallet indexer in DEVNET mode");
        (
            indexer_config.yellowstone_grpc_endpoint_devnet.clone(),
            indexer_config.x_token_key_devnet.clone(),
        )
    } else {
        info!("Starting wallet indexer in MAINNET mode");
        (
            indexer_config.yellowstone_grpc_endpoint.clone(),
            indexer_config.x_token_key.clone(),
        )
    };

    // Initialize database manager (single DB from DATABASE_URL).
    let database_url =
        std::env::var("DATABASE_URL").expect("DATABASE_URL must be set for wallet-indexer");
    let db_manager = DatabaseManager::new(DatabaseConfig::single_db(database_url.clone())).await?;

    // Load Redpanda config specifically for wallet events (reuses core env vars).
    let redpanda_config = RedpandaConfig::from_env();
    ensure_topics(&redpanda_config).await?;

    let wallet_indexer = WalletIndexer::new(db_manager.clone(), &redpanda_config);

    let mut retry_delay = Duration::from_secs(2);
    let max_retry_delay = Duration::from_secs(60);

    loop {
        info!(
            retry_delay_secs = retry_delay.as_secs(),
            "Connecting to Geyser for wallet transactions..."
        );

        let client = match setup_geyser_client(
            yellowstone_grpc_endpoint.as_str(),
            Some(x_token_key.clone()),
            None,
            None,
            None,
            Some(1024 * 1024 * 1024),
        )
        .await
        {
            Ok(client) => client,
            Err(err) => {
                warn!(
                    ?err,
                    "Failed to connect wallet indexer to Yellowstone; retrying"
                );
                sleep(retry_delay).await;
                retry_delay = (retry_delay * 2).min(max_retry_delay);
                continue;
            }
        };

        match wallet_indexer.clone().run(client).await {
            Ok(()) => {
                warn!("Wallet indexer stream ended without an error; reconnecting");
            }
            Err(err) => {
                warn!(?err, "Wallet indexer stopped; reconnecting");
            }
        }

        sleep(retry_delay).await;
        retry_delay = (retry_delay * 2).min(max_retry_delay);
    }
}
