use std::ops::Mul;

use anyhow::Result;
use rust_decimal::{prelude::FromPrimitive, Decimal};
use tokio::sync::mpsc;

use crate::config::MigratorConfig;
use db::token_indexing::TokenMigrationsQueries;

/// Migrator Keeper Service
/// Monitors token swaps and checks if they've reached migration thresholds
/// If threshold is reached, pushes migration request to the migrator service
#[derive(Clone)]
pub struct MigratorKeeper {
    config: MigratorConfig,
    migration_queries: TokenMigrationsQueries,
    migration_tx: mpsc::Sender<MigrationRequest>,
}

#[derive(Debug, Clone)]
pub struct MigrationRequest {
    pub token_mint: String,
    pub threshold_value: Decimal,
    pub virtual_pool: String,
    pub config: String,
    pub trigger_trade_hash: String,
}

impl MigratorKeeper {
    pub fn new(
        config: MigratorConfig,
        migration_queries: TokenMigrationsQueries,
        migration_tx: mpsc::Sender<MigrationRequest>,
    ) -> Self {
        Self {
            config,
            migration_queries,
            migration_tx,
        }
    }

    /// Check if a token has reached migration threshold after a swap
    /// This is called after every swap transaction
    #[allow(clippy::too_many_arguments)]
    pub async fn check_threshold_after_swap(
        &self,
        token_mint: &str,
        transaction_hash: &str,
        _: u64,
        _: u64,
        virtual_pool: &str,
        config: &str,
        market_cap: f64,
    ) -> Result<()> {
        // Check if migration already exists for this token
        if self
            .migration_queries
            .migration_exists_for_token(token_mint)
            .await?
        {
            tracing::info!("Migration already exists for token {token_mint}");
            // Migration already queued or processing, skip
            return Ok(());
        }

        if market_cap.mul(10_f64.powi(9)) >= (self.config.default_migration_threshold as f64) {
            // MIGRATE TO DAMM V2
            let request = MigrationRequest {
                token_mint: token_mint.to_string(),
                threshold_value: Decimal::from_u64(self.config.default_migration_threshold)
                    .unwrap(),
                virtual_pool: virtual_pool.to_string(),
                config: config.to_string(),
                trigger_trade_hash: transaction_hash.to_string(),
            };
            self.migration_tx.send(request).await?;
        }

        Ok(())
    }
}
