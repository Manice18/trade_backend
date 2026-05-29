use std::collections::HashMap;

use anyhow::Result;
use bs58;
use chrono::Utc;
use futures::{sink::SinkExt, stream::StreamExt};
use solana_sdk::pubkey::Pubkey;
use std::str::FromStr;
use tracing::{error, info};
use uuid::Uuid;
use {
    yellowstone_grpc_client::{GeyserGrpcClient, Interceptor},
    yellowstone_grpc_proto::prelude::{
        subscribe_update, CommitmentLevel, SubscribeRequest, SubscribeRequestFilterTransactions,
    },
};

use crate::{
    parse::parse_create_pool::parse_create_pool_instruction, utils::config::TradingStreamConfig,
    utils::constants::CREATE_TOKEN2022_DISCRIMINATOR,
};

use db::{
    config::DatabaseManager, CreateVirtualPoolParams, TokenIndexingQueries, VirtualPoolQueries,
};
use token_trading::instructions::{derive_base_locker_pda, derive_escrow_pda};
use token_trading::{
    derive_base_vault, derive_quote_vault, DEFAULT_VIRTUAL_SOL_RESERVE,
    DEFAULT_VIRTUAL_TOKEN_RESERVE, QUOTE_MINT,
};
use trading_stream::{CreateProducer, RedpandaConfig, TokenCreationEvent};

/// Indexer for Create transactions
/// This handles new token creation events and inserts them into the Tokens table
#[derive(Clone)]
pub struct CreateIndexer {
    token_queries: TokenIndexingQueries,
    virtual_pool_queries: VirtualPoolQueries,
    // Trading stream components
    create_producer: Option<CreateProducer>,
    trading_config: TradingStreamConfig,
}

impl CreateIndexer {
    pub fn new(db_manager: DatabaseManager) -> Self {
        let trading_config = TradingStreamConfig::from_env();

        // Initialize producer if enabled
        let create_producer = if trading_config.redpanda_enabled {
            let redpanda_config = RedpandaConfig::from_env();
            match CreateProducer::new(&redpanda_config) {
                Ok(producer) => {
                    info!("CreateProducer initialized successfully");
                    Some(producer)
                }
                Err(e) => {
                    error!(?e, "Failed to initialize CreateProducer");
                    None
                }
            }
        } else {
            None
        };

        Self {
            token_queries: TokenIndexingQueries::new(db_manager.clone()),
            virtual_pool_queries: VirtualPoolQueries::new(db_manager.write_pool().clone()),
            create_producer,
            trading_config,
        }
    }

    /// Process a Create transaction with dual-write support
    #[allow(clippy::too_many_arguments)]
    pub async fn process_create_transaction(
        &self,
        transaction_hash: &str,
        mint_address: &str,
        creator_address: &str,
        token_name: &str,
        token_symbol: &str,
        token_uri: &str,
        virtual_pool_address: &str,
        config_address: &str,
    ) -> Result<()> {
        // Derive locker escrow address from the virtual pool, if available
        let escrow_address = if !virtual_pool_address.is_empty() {
            let pool_pubkey = Pubkey::from_str(virtual_pool_address).map_err(|e| {
                anyhow::anyhow!("Invalid virtual pool address {virtual_pool_address}: {e}")
            })?;
            let (base_locker, _) = derive_base_locker_pda(&pool_pubkey);
            let (escrow, _) = derive_escrow_pda(&base_locker);
            Some(escrow.to_string())
        } else {
            None
        };
        // Create event for Redpanda
        let event = TokenCreationEvent {
            event_id: Uuid::new_v4(),
            timestamp_ms: Utc::now().timestamp_millis(),
            token_mint: mint_address.to_string(),
            token_name: token_name.to_string(),
            token_symbol: token_symbol.to_string(),
            token_uri: token_uri.to_string(),
            creator_address: creator_address.to_string(),
            virtual_pool_address: virtual_pool_address.to_string(),
            config_address: config_address.to_string(),
            transaction_hash: transaction_hash.to_string(),
        };

        // Produce to Redpanda if enabled
        if self.trading_config.redpanda_enabled {
            if let Some(ref producer) = self.create_producer {
                if let Err(e) = producer.send(&event).await {
                    error!(?e, token_mint = %mint_address, "Failed to produce token creation event to Redpanda");
                    // If dual-write is disabled and Redpanda fails, bail out
                    if !self.trading_config.dual_write && !self.trading_config.postgres_fallback {
                        return Err(e);
                    }
                }
            }
        }

        // Direct Postgres write (dual-write mode or Redpanda disabled)
        if self.trading_config.dual_write || !self.trading_config.redpanda_enabled {
            self.token_queries
                .upsert_token(
                    mint_address,
                    transaction_hash,
                    creator_address,
                    token_name,
                    token_symbol,
                    token_uri,
                    Some(virtual_pool_address),
                    Some(config_address),
                    escrow_address.as_deref(),
                    None,
                )
                .await
                .map_err(|e| {
                    error!("Failed to upsert token: {:?}", e);
                    e
                })?;
        }

        if !virtual_pool_address.is_empty()
            && !mint_address.is_empty()
            && !creator_address.is_empty()
        {
            let pool_pubkey = Pubkey::from_str(virtual_pool_address).map_err(|e| {
                anyhow::anyhow!("Invalid virtual pool address {virtual_pool_address}: {e}")
            })?;
            let mint_pubkey = Pubkey::from_str(mint_address)
                .map_err(|e| anyhow::anyhow!("Invalid mint address {mint_address}: {e}"))?;

            let (base_vault, _) = derive_base_vault(&mint_pubkey, &pool_pubkey);
            let (quote_vault, _) = derive_quote_vault(&QUOTE_MINT, &pool_pubkey);

            let params = CreateVirtualPoolParams {
                pool_address: virtual_pool_address.to_string(),
                token_mint: mint_address.to_string(),
                creator_address: creator_address.to_string(),
                base_vault: base_vault.to_string(),
                quote_vault: quote_vault.to_string(),
                initial_virtual_sol_reserve: DEFAULT_VIRTUAL_SOL_RESERVE,
                initial_virtual_token_reserve: DEFAULT_VIRTUAL_TOKEN_RESERVE,
                creation_tx: transaction_hash.to_string(),
            };

            if let Err(e) = self
                .virtual_pool_queries
                .insert_pool_if_missing(params)
                .await
            {
                error!(
                    error = ?e,
                    pool = %virtual_pool_address,
                    token = %mint_address,
                    "Failed to store virtual pool record"
                );
            }
        }

        Ok(())
    }

    /// Subscribe to Stream.fun transactions using an existing Yellowstone gRPC client.
    pub async fn subscribe_create_transactions(
        self,
        mut client: GeyserGrpcClient<impl Interceptor>,
        program_id: String,
    ) -> anyhow::Result<()> {
        // --- Build subscription request ---
        let request = SubscribeRequest {
            transactions: HashMap::from([(
                "steam-fun-txs".to_string(),
                SubscribeRequestFilterTransactions {
                    // Only include transactions involving the Stream.fun program
                    account_include: vec![program_id.clone()],
                    // Skip vote & failed transactions
                    vote: Some(false),
                    failed: Some(false),
                    ..Default::default()
                },
            )]),
            // Use Processed for lowest latency (or Confirmed for reliability)
            commitment: Some(CommitmentLevel::Processed.into()),
            ..Default::default()
        };

        // --- Start subscription ---
        let (mut subscribe_tx, mut subscribe_rx) = client.subscribe().await.map_err(|e| {
            tracing::error!("Failed to subscribe to create transactions: {:?}", e);
            e
        })?;
        subscribe_tx.send(request).await.map_err(|e| {
            tracing::error!("Failed to send subscribe request: {:?}", e);
            e
        })?;
        info!("Subscribed to Create transactions.");

        // --- Listen for incoming messages ---
        while let Some(msg) = subscribe_rx.next().await {
            match msg {
                Ok(update) => {
                    if let Some(subscribe_update::UpdateOneof::Transaction(tx)) =
                        &update.update_oneof
                    {
                        if let Some(info) = &tx.transaction {
                            if let Some(transaction) = &info.transaction {
                                if let Some(message) = &transaction.message {
                                    for ix in &message.instructions {
                                        if ix.data.starts_with(&CREATE_TOKEN2022_DISCRIMINATOR) {
                                            let (name, symbol, uri) =
                                                parse_create_pool_instruction(&ix.data).unwrap();

                                            let creator_address = bs58::encode(
                                                &tx.transaction
                                                    .as_ref()
                                                    .unwrap()
                                                    .transaction
                                                    .as_ref()
                                                    .unwrap()
                                                    .message
                                                    .as_ref()
                                                    .unwrap()
                                                    .account_keys[0], // NOTE: The feepayer is the creator address
                                            )
                                            .into_string();

                                            let mint_address = if &tx
                                                .transaction
                                                .as_ref()
                                                .unwrap()
                                                .meta
                                                .as_ref()
                                                .unwrap()
                                                .post_token_balances[1]
                                                .mint
                                                == "So11111111111111111111111111111111111111112"
                                            {
                                                &tx.transaction
                                                    .as_ref()
                                                    .unwrap()
                                                    .meta
                                                    .as_ref()
                                                    .unwrap()
                                                    .post_token_balances[0]
                                                    .mint
                                            } else {
                                                &tx.transaction
                                                    .as_ref()
                                                    .unwrap()
                                                    .meta
                                                    .as_ref()
                                                    .unwrap()
                                                    .post_token_balances[1]
                                                    .mint
                                            };

                                            let transaction_hash = bs58::encode(
                                                &tx.transaction.as_ref().unwrap().signature,
                                            )
                                            .into_string();

                                            // Extract virtual pool address and config address
                                            let mut virtual_pool_address = String::new();
                                            let mut config_address = String::new();

                                            if let Some(&config_idx) = ix.accounts.first() {
                                                if let Some(config_key) =
                                                    message.account_keys.get(config_idx as usize)
                                                {
                                                    config_address =
                                                        bs58::encode(config_key).into_string();
                                                }
                                            }

                                            if let Some(&virtual_pool_idx) = ix.accounts.get(5) {
                                                if let Some(virtual_pool_key) = message
                                                    .account_keys
                                                    .get(virtual_pool_idx as usize)
                                                {
                                                    virtual_pool_address =
                                                        bs58::encode(virtual_pool_key)
                                                            .into_string();
                                                }
                                            }

                                            self.process_create_transaction(
                                                &transaction_hash,
                                                mint_address,
                                                &creator_address,
                                                &name,
                                                &symbol,
                                                &uri,
                                                &virtual_pool_address,
                                                &config_address,
                                            )
                                            .await?;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                Err(err) => {
                    error!("Stream error: {:?}", err);
                    return Err(anyhow::anyhow!("create transaction stream error: {err}"));
                }
            }
        }

        Err(anyhow::anyhow!(
            "create transaction stream ended unexpectedly"
        ))
    }
}
