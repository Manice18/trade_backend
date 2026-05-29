use anyhow::Result;
use db::{config::DatabaseConfig, DatabaseManager};
use shared::ObservabilityConfig;
use tracing::info;
use wallet_indexer::{
    admin::ensure_topics,
    config::RedpandaConfig,
    consumer::{wallet_consumer::WalletConsumer, wallet_consumer::WalletConsumerConfig},
};

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize rustls crypto provider
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    // Initialize observability
    let _observability_guard = shared::init_observability(ObservabilityConfig::indexer())?;

    // Initialize database manager (single DB from DATABASE_URL).
    let database_url = std::env::var("DATABASE_URL")
        .expect("DATABASE_URL must be set for wallet-indexer-consumer");
    let db_manager = DatabaseManager::new(DatabaseConfig::single_db(database_url.clone())).await?;

    // Load Redpanda config
    let redpanda_config = RedpandaConfig::from_env();
    ensure_topics(&redpanda_config).await?;

    let consumer_config = WalletConsumerConfig::default();
    let consumer = WalletConsumer::new(&redpanda_config, &consumer_config, db_manager)?;

    info!("Starting wallet-indexer consumer loop...");
    consumer.run().await?;

    Ok(())
}
