use anyhow::{Context, Result};
use solana_client::rpc_client::RpcClient;
use solana_sdk::signature::Keypair;
use tokio::sync::mpsc;
use tracing::{error, info};

use crate::config::MigratorConfig;
use crate::keeper::MigrationRequest;
use crate::{create_meteora_metadata, migrate_dammv2};
use db::token_indexing::{TokenMigration, TokenMigrationsQueries};

/// Migrator Service
/// Receives migration requests and executes migration program instructions
pub struct MigratorService {
    #[allow(dead_code)]
    config: MigratorConfig,
    migration_queries: TokenMigrationsQueries,
    migration_rx: mpsc::Receiver<MigrationRequest>,
}

impl MigratorService {
    pub fn new(
        config: MigratorConfig,
        migration_queries: TokenMigrationsQueries,
        migration_rx: mpsc::Receiver<MigrationRequest>,
    ) -> Self {
        Self {
            config,
            migration_queries,
            migration_rx,
        }
    }

    /// Start the migrator service
    /// This will continuously process migration requests from the channel
    pub async fn start(&mut self) -> Result<()> {
        info!("Migrator service started, waiting for migration requests...");

        while let Some(request) = self.migration_rx.recv().await {
            // // Create migration record in database
            let migration = self
                .migration_queries
                .create_migration(
                    &request.token_mint,
                    request.threshold_value,
                    "pending",
                    "",
                    "",
                    &request.virtual_pool,
                    &request.config,
                )
                .await
                .map_err(|e| anyhow::anyhow!("Failed to create migration record: {e}"))?;

            // Execute migration program instruction
            match self.execute_migration_instruction(&migration).await {
                Ok((migration_metadata_signature, migration_signature)) => {
                    // Both transactions succeeded
                    self.migration_queries
                        .update_migration_status(
                            &migration.id,
                            "completed",
                            Some(&migration_metadata_signature),
                            Some(&migration_signature),
                        )
                        .await
                        .map_err(|e| anyhow::anyhow!("Failed to update migration status: {e}"))?;
                }
                Err(e) => {
                    error!("Migration failed for token {}: {}", request.token_mint, e);

                    // Check if metadata was created before the failure
                    // If so, it should already be stored in the DB from the intermediate update
                    // Just update status to failed
                    self.migration_queries
                        .update_migration_status(&migration.id, "failed", None, None)
                        .await
                        .context("Failed to update migration status")?;
                }
            }
        }

        Ok(())
    }

    /// Execute migration program instruction
    async fn execute_migration_instruction(
        &self,
        migration: &TokenMigration,
    ) -> Result<(String, String)> {
        // Initialize RPC client and keypair
        let migrator_keypair = Keypair::from_base58_string(&self.config.migrator_keypair);
        let rpc_client = RpcClient::new(self.config.effective_rpc_endpoint().to_string());

        // Execute DAMM V2 migration
        self.execute_damm_v2_migration(migration, migrator_keypair, &rpc_client)
            .await
    }

    /// Execute DAMM V2 migration
    async fn execute_damm_v2_migration(
        &self,
        migration: &TokenMigration,
        migrator_keypair: Keypair,
        rpc_client: &RpcClient,
    ) -> Result<(String, String)> {
        // Returns signature for create metadata & migrate
        // Validate required fields for DAMM V2 migration
        let virtual_pool = migration
            .virtual_pool
            .as_ref()
            .ok_or_else(|| {
                anyhow::anyhow!("virtual_pool is required for DAMM V2 migration but is missing")
            })?
            .clone();

        let config = migration
            .config
            .as_ref()
            .ok_or_else(|| {
                anyhow::anyhow!("config is required for DAMM V2 migration but is missing")
            })?
            .clone();

        let create_metadata_params = create_meteora_metadata::MigrationDammV2Params {
            virtual_pool: virtual_pool.clone(),
            config: config.clone(),
            payer_keypair: migrator_keypair,
        };

        // Build the create metadata transaction first
        let create_metadata_transaction =
            create_meteora_metadata::build_metadata_damm_v2_transaction(
                create_metadata_params,
                rpc_client,
            )
            .map_err(|e| {
                anyhow::anyhow!(
                    "Failed to build create metadata transaction for token {}: {}",
                    migration.token_mint,
                    e
                )
            })?;

        // Send and confirm the create metadata transaction
        let create_metadata_signature = create_meteora_metadata::send_migration_transaction(
            &create_metadata_transaction.transaction,
            rpc_client,
            create_meteora_metadata::TransactionType::Metadata,
        )
        .map_err(|e| {
            anyhow::anyhow!(
                "Failed to send create metadata transaction for token {}: {}",
                migration.token_mint,
                e
            )
        })?;

        // Store metadata signature in DB immediately after successful creation
        // This ensures we don't have to recreate metadata on retry
        self.migration_queries
            .update_migration_status(
                &migration.id,
                "processing",
                Some(&create_metadata_signature),
                None,
            )
            .await
            .map_err(|e| {
                anyhow::anyhow!(
                    "Failed to store metadata signature for token {}: {}",
                    migration.token_mint,
                    e
                )
            })?;

        // Now build and send the migrate transaction
        // Note: We need to recreate the keypair since it was moved in the previous transaction
        // and we need to create new NFT keypairs
        let migrator_keypair_for_migrate =
            Keypair::from_base58_string(&self.config.migrator_keypair);
        let migrate_dammv2_params = migrate_dammv2::MigrateDammV2Params {
            virtual_pool,
            damm_config: self.config.default_damm_v2_config.clone(), // NOTE: This is the default DAMM V2 config address
            payer_keypair: migrator_keypair_for_migrate,
            first_position_nft_keypair: Keypair::new(),
            second_position_nft_keypair: Keypair::new(),
        };

        let migrate_transaction =
            migrate_dammv2::build_migration_damm_v2_transaction(migrate_dammv2_params, rpc_client)
                .map_err(|e| {
                    anyhow::anyhow!(
                        "Failed to build migrate transaction for token {}: {}",
                        migration.token_mint,
                        e
                    )
                })?;

        // Send and confirm the migrate transaction
        let migrate_signature = create_meteora_metadata::send_migration_transaction(
            &migrate_transaction.transaction,
            rpc_client,
            create_meteora_metadata::TransactionType::Migrate,
        )
        .map_err(|e| {
            anyhow::anyhow!(
                "Failed to send migrate transaction for token {}: {}",
                migration.token_mint,
                e
            )
        })?;

        Ok((create_metadata_signature, migrate_signature))
    }
}
