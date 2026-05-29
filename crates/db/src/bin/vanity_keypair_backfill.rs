use anyhow::Result;
use db::{DatabaseConfig, DatabaseManager, VanityKeypairQueries};

#[tokio::main]
async fn main() -> Result<()> {
    let config = DatabaseConfig::from_env()?;
    let db_manager = DatabaseManager::new(config).await?;
    let queries = VanityKeypairQueries::new(db_manager.write_pool().clone());

    let updated = queries.backfill_encrypt_secrets().await?;

    println!("Encrypted {updated} vanity keypair secrets");
    Ok(())
}
