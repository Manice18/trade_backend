use std::ops::Mul;
use std::str::FromStr;

use anyhow::Result;
use bs58;
use chrono::{DateTime, Utc};
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use solana_client::rpc_client::RpcClient;
use solana_client::rpc_config::RpcTransactionConfig;
use solana_sdk::pubkey::Pubkey;
use solana_sdk::signature::Signature;
use solana_transaction_status::{
    EncodedConfirmedTransactionWithStatusMeta, EncodedTransaction, UiInstruction,
    UiTransactionEncoding,
};
use tracing::{info, warn};

use db::{
    config::DatabaseManager, token_indexing::UserMetricsQueries, CreateVirtualPoolParams,
    TokenIndexingQueries, TokenMigrationsQueries, TradeIndexingQueries, VirtualPoolQueries,
};

use crate::parse::parse_create_pool::parse_create_pool_instruction;
use crate::parse::parse_virtual_pool::decode_virtual_pool;
use crate::services::trade_amounts::{
    calculate_execution_price as calculate_execution_price_exact,
    calculate_trade_amounts as calculate_trade_amounts_exact,
    determine_transaction_type as determine_transaction_type_exact,
    extract_token_mint as extract_token_mint_exact, TokenBalanceEntry,
};
use crate::utils::constants::{
    CREATE_MIGRATION_METADATA_DISCRIMINATOR, CREATE_TOKEN2022_DISCRIMINATOR,
    MIGRATION_DISCRIMINATOR, STREAM_FUN_PROGRAM, SWAP_DISCRIMINATOR,
};
use crate::utils::math::{calculate_bonding_curve_progress, get_market_cap_from_sqrt_price};
use token_trading::instructions::{derive_base_locker_pda, derive_escrow_pda};
use token_trading::{
    derive_base_vault, derive_quote_vault, DEFAULT_VIRTUAL_SOL_RESERVE,
    DEFAULT_VIRTUAL_TOKEN_RESERVE, QUOTE_MINT,
};

type TokenBalanceRow = TokenBalanceEntry;
type TokenBalances = (Vec<TokenBalanceRow>, Vec<TokenBalanceRow>);

/// Periodic backfill indexer that fetches recent transactions via RPC and processes
/// any missed Create/Swap events for the Stream.fun program.
pub struct BackfillIndexer {
    rpc: RpcClient,
    token_queries: TokenIndexingQueries,
    virtual_pool_queries: VirtualPoolQueries,
    trade_queries: TradeIndexingQueries,
    user_metrics_queries: UserMetricsQueries,
    token_migrations_queries: TokenMigrationsQueries,
    default_migration_threshold: u64,
    initial_total_supply: u64,
}

impl BackfillIndexer {
    pub fn new(
        db_manager: DatabaseManager,
        rpc_endpoint: String,
        default_migration_threshold: u64,
        initial_total_supply: u64,
    ) -> Self {
        let rpc = RpcClient::new(rpc_endpoint);
        Self {
            rpc,
            token_queries: TokenIndexingQueries::new(db_manager.clone()),
            virtual_pool_queries: VirtualPoolQueries::new(db_manager.write_pool().clone()),
            trade_queries: TradeIndexingQueries::new(db_manager.clone()),
            user_metrics_queries: UserMetricsQueries::new(db_manager.clone()),
            token_migrations_queries: TokenMigrationsQueries::new(db_manager),
            default_migration_threshold,
            initial_total_supply,
        }
    }

    /// Run one backfill sweep from the latest head until we hit already-processed signatures.
    pub async fn run_once(&self) -> Result<()> {
        let program: Pubkey = STREAM_FUN_PROGRAM;

        // Get the most recent signatures for the program address
        // We page until we reach an already-processed signature marker for either stream.
        // Fetch a recent batch of signatures
        let sigs = self.rpc.get_signatures_for_address(&program)?;
        let mut processed = 0usize;
        for sig_info in &sigs {
            let sig_str = sig_info.signature.clone();
            if sig_info.err.is_none() {
                if let Err(_e) = self.process_signature(&sig_str).await {
                    // warn!("Backfill: failed to process {}: {:?}", sig_str, e);
                } else {
                    processed += 1;
                }
            }
        }

        info!("Backfill sweep completed, processed {} txs", processed);
        Ok(())
    }

    fn extract_pre_post_token_balances_from_rpc(
        &self,
        rpc_tx: &EncodedConfirmedTransactionWithStatusMeta,
    ) -> TokenBalances {
        let meta = match rpc_tx.transaction.meta.as_ref() {
            Some(m) => m,
            None => return (vec![], vec![]),
        };

        let empty_tb: &[solana_transaction_status::UiTransactionTokenBalance] = &[];
        let pre_slice = meta
            .pre_token_balances
            .as_ref()
            .map(|v| v.as_slice())
            .unwrap_or(empty_tb);
        let post_slice = meta
            .post_token_balances
            .as_ref()
            .map(|v| v.as_slice())
            .unwrap_or(empty_tb);

        let pre = pre_slice
            .iter()
            .map(|b| {
                TokenBalanceEntry::new(
                    b.mint.clone(),
                    b.owner.as_ref().map(|s| s.clone()).unwrap_or_default(),
                    b.ui_token_amount.amount.parse::<i128>().unwrap_or(0),
                    b.ui_token_amount.decimals,
                )
            })
            .collect::<Vec<_>>();

        let post = post_slice
            .iter()
            .map(|b| {
                TokenBalanceEntry::new(
                    b.mint.clone(),
                    b.owner.as_ref().map(|s| s.clone()).unwrap_or_default(),
                    b.ui_token_amount.amount.parse::<i128>().unwrap_or(0),
                    b.ui_token_amount.decimals,
                )
            })
            .collect::<Vec<_>>();

        (pre, post)
    }

    /// Calculate the execution price of a token from balance changes
    /// Returns: Option<f64> - price in SOL per token
    pub fn calculate_execution_price(
        &self,
        pre_token_balances: &[TokenBalanceEntry],
        post_token_balances: &[TokenBalanceEntry],
        token_mint: &str,
        user_address: &str,
    ) -> Option<f64> {
        calculate_execution_price_exact(
            pre_token_balances,
            post_token_balances,
            token_mint,
            user_address,
        )
    }

    /// Calculate SOL and token amounts from pool (BC) balance changes
    /// Returns (sol_amount, token_amount) where:
    /// - For buys: sol_amount is positive (user spent), token_amount is positive (user received)
    /// - For sells: sol_amount is positive (user received), token_amount is positive (user spent)
    ///
    /// The pool is identified as any account that is NOT the user address
    /// We aggregate all pool balances (there may be multiple pool accounts like base_vault and quote_vault)
    fn calculate_amounts_from_balances(
        &self,
        pre_token_balances: &[TokenBalanceEntry],
        post_token_balances: &[TokenBalanceEntry],
        token_mint: &str,
        user_address: &str,
    ) -> (Decimal, Decimal) {
        calculate_trade_amounts_exact(
            pre_token_balances,
            post_token_balances,
            token_mint,
            user_address,
        )
    }

    pub fn determine_transaction_type(
        &self,
        pre_token_balances: &[TokenBalanceEntry],
        post_token_balances: &[TokenBalanceEntry],
        token_mint: &str,
        user_address: &str, // Pass the actual user address (from account_keys[0])
    ) -> Option<String> {
        determine_transaction_type_exact(
            pre_token_balances,
            post_token_balances,
            token_mint,
            user_address,
        )
        .or_else(|| Some("sell".to_string()))
    }

    async fn process_signature(&self, signature: &str) -> Result<()> {
        let sig = Signature::from_str(signature)?;
        let tx = self.rpc.get_transaction_with_config(
            &sig,
            RpcTransactionConfig {
                encoding: Some(UiTransactionEncoding::Json),
                commitment: None,
                max_supported_transaction_version: Some(0),
            },
        )?;

        // Convert block time to chrono::DateTime<Utc>
        // Skip transactions with missing or invalid block_time to prevent epoch 0 poisoning
        let created_at: DateTime<Utc> = match tx.block_time {
            Some(ts) => match DateTime::from_timestamp(ts, 0) {
                Some(dt) => dt,
                None => {
                    tracing::warn!(
                        tx_sig = %signature,
                        block_time = ts,
                        "Invalid block_time, skipping transaction"
                    );
                    return Ok(());
                }
            },
            None => {
                tracing::warn!(
                    tx_sig = %signature,
                    "Missing block_time, skipping transaction"
                );
                return Ok(());
            }
        };

        let txn = &tx.transaction.transaction;
        let message = match txn {
            EncodedTransaction::Json(json) => json.message.clone(),
            _ => return Ok(()),
        };

        // Walk all instructions and dispatch based on discriminators
        match message {
            solana_transaction_status::UiMessage::Parsed(msg) => {
                for ix in msg.instructions {
                    if let UiInstruction::Compiled(compiled) = ix {
                        if let Some(data_bytes) = Self::decode_instruction_data(&compiled.data) {
                            if data_bytes.starts_with(&CREATE_TOKEN2022_DISCRIMINATOR) {
                                self.handle_create(signature, &compiled, &tx, created_at)
                                    .await?;
                            } else if data_bytes.starts_with(&SWAP_DISCRIMINATOR) {
                                self.handle_swap(signature, &compiled, &tx, created_at)
                                    .await?;
                            } else if data_bytes
                                .starts_with(&CREATE_MIGRATION_METADATA_DISCRIMINATOR)
                            {
                                self.handle_create_migration_metadata(
                                    signature, &compiled, &tx, created_at,
                                )
                                .await?;
                            } else if data_bytes.starts_with(&MIGRATION_DISCRIMINATOR) {
                                self.handle_migration(signature, &compiled, &tx, created_at)
                                    .await?;
                            }
                        }
                    }
                }
            }
            solana_transaction_status::UiMessage::Raw(msg) => {
                for compiled in msg.instructions {
                    if let Some(data_bytes) = Self::decode_instruction_data(&compiled.data) {
                        if data_bytes.starts_with(&CREATE_TOKEN2022_DISCRIMINATOR) {
                            self.handle_create(signature, &compiled, &tx, created_at)
                                .await?;
                        } else if data_bytes.starts_with(&SWAP_DISCRIMINATOR) {
                            self.handle_swap(signature, &compiled, &tx, created_at)
                                .await?;
                        } else if data_bytes.starts_with(&CREATE_MIGRATION_METADATA_DISCRIMINATOR) {
                            self.handle_create_migration_metadata(
                                signature, &compiled, &tx, created_at,
                            )
                            .await?;
                        } else if data_bytes.starts_with(&MIGRATION_DISCRIMINATOR) {
                            self.handle_migration(signature, &compiled, &tx, created_at)
                                .await?;
                        }
                    }
                }
            }
        }

        Ok(())
    }

    fn decode_instruction_data(data_field: &String) -> Option<Vec<u8>> {
        // JSON RPC returns base58 string for compiled instruction data
        bs58::decode(data_field).into_vec().ok()
    }

    async fn handle_create(
        &self,
        tx_sig: &str,
        _ix: &solana_transaction_status::UiCompiledInstruction,
        rpc_tx: &EncodedConfirmedTransactionWithStatusMeta,
        created_at: DateTime<Utc>,
    ) -> Result<()> {
        // Extract fields similar to live path
        let meta = rpc_tx
            .transaction
            .meta
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("missing meta"))?;
        // pick mint from post_token_balances (non-WSOL)
        let empty_tb: &[solana_transaction_status::UiTransactionTokenBalance] = &[];
        let post = meta
            .post_token_balances
            .as_ref()
            .map(|v| v.as_slice())
            .unwrap_or(empty_tb);
        let mint_address = post
            .iter()
            .map(|b| b.mint.clone())
            .find(|m| m != "So11111111111111111111111111111111111111112")
            .unwrap_or_default();

        // Creator address = account_keys[0] // NOTE: The feepayer is the creator address
        let mut creator_address = String::new();

        // Parse name/symbol/uri from instruction data by scanning instructions again
        let mut name = String::new();
        let mut symbol = String::new();
        let mut uri = String::new();
        let mut virtual_pool_address = String::new();
        let mut config_address = String::new();
        let mut escrow_address: Option<String> = None;
        let enc_msg = match &rpc_tx.transaction.transaction {
            EncodedTransaction::Json(json) => json.message.clone(),
            _ => return Ok(()),
        };
        if let solana_transaction_status::UiMessage::Raw(msg) = enc_msg {
            for compiled in msg.instructions.iter() {
                if let Some(data_bytes) = Self::decode_instruction_data(&compiled.data) {
                    if data_bytes.starts_with(&CREATE_TOKEN2022_DISCRIMINATOR) {
                        let (n, s, u) =
                            parse_create_pool_instruction(&data_bytes).unwrap_or_default();
                        name = n;
                        symbol = s;
                        uri = u;
                        // Safely extract creator address (index 2 of this instruction's accounts)
                        if let Some(&creator_idx) = compiled.accounts.get(2) {
                            if let Some(creator_key) = msg.account_keys.get(creator_idx as usize) {
                                creator_address = creator_key.to_string();
                            }
                        }

                        // Extract config address (index 0)
                        if let Some(&config_idx) = compiled.accounts.first() {
                            if let Some(config_key) = msg.account_keys.get(config_idx as usize) {
                                config_address = config_key.to_string();
                            }
                        }

                        // Extract virtual pool address (index 5)
                        if let Some(&virtual_pool_idx) = compiled.accounts.get(5) {
                            if let Some(virtual_pool_key) =
                                msg.account_keys.get(virtual_pool_idx as usize)
                            {
                                virtual_pool_address = virtual_pool_key.to_string();
                                // Derive locker escrow PDA from virtual pool (pool) address
                                if let Ok(pool_pubkey) = Pubkey::from_str(&virtual_pool_address) {
                                    let (base_locker, _) = derive_base_locker_pda(&pool_pubkey);
                                    let (escrow, _) = derive_escrow_pda(&base_locker);
                                    escrow_address = Some(escrow.to_string());
                                }
                            }
                        }

                        break;
                    }
                }
            }

            if creator_address.is_empty() {
                if let Some(creator_key) = msg.account_keys.first() {
                    creator_address = creator_key.to_string();
                }
            }
        }

        if !mint_address.is_empty() && !name.is_empty() {
            // Skip if this create has already been recorded
            if self
                .token_queries
                .token_exists_by_create_hash(tx_sig)
                .await
                .unwrap_or(false)
            {
                return Ok(());
            }
            let _ = self
                .token_queries
                .upsert_token(
                    &mint_address,
                    tx_sig,
                    &creator_address,
                    &name,
                    &symbol,
                    &uri,
                    if !virtual_pool_address.is_empty() {
                        Some(&virtual_pool_address)
                    } else {
                        None
                    },
                    if !config_address.is_empty() {
                        Some(&config_address)
                    } else {
                        None
                    },
                    escrow_address.as_deref(),
                    Some(created_at),
                )
                .await;

            if !virtual_pool_address.is_empty()
                && !creator_address.is_empty()
                && !mint_address.is_empty()
            {
                match (
                    Pubkey::from_str(&virtual_pool_address),
                    Pubkey::from_str(&mint_address),
                ) {
                    (Ok(pool_pubkey), Ok(mint_pubkey)) => {
                        let (base_vault, _) = derive_base_vault(&mint_pubkey, &pool_pubkey);
                        let (quote_vault, _) = derive_quote_vault(&QUOTE_MINT, &pool_pubkey);

                        let params = CreateVirtualPoolParams {
                            pool_address: virtual_pool_address.clone(),
                            token_mint: mint_address.clone(),
                            creator_address: creator_address.clone(),
                            base_vault: base_vault.to_string(),
                            quote_vault: quote_vault.to_string(),
                            initial_virtual_sol_reserve: DEFAULT_VIRTUAL_SOL_RESERVE,
                            initial_virtual_token_reserve: DEFAULT_VIRTUAL_TOKEN_RESERVE,
                            creation_tx: tx_sig.to_string(),
                        };

                        if let Err(e) = self
                            .virtual_pool_queries
                            .insert_pool_if_missing(params)
                            .await
                        {
                            warn!(
                                error = ?e,
                                pool = %virtual_pool_address,
                                token = %mint_address,
                                "Backfill failed to store virtual pool record"
                            );
                        }
                    }
                    _ => {
                        warn!(
                            pool = %virtual_pool_address,
                            mint = %mint_address,
                            "Backfill skipped virtual pool insert due to invalid address"
                        );
                    }
                }
            }
        }
        Ok(())
    }

    async fn handle_swap(
        &self,
        tx_sig: &str,
        _ix: &solana_transaction_status::UiCompiledInstruction,
        rpc_tx: &EncodedConfirmedTransactionWithStatusMeta,
        created_at: DateTime<Utc>,
    ) -> Result<()> {
        // Derive token mint and user address similar to live path
        let (pre_balances, post_balances) = self.extract_pre_post_token_balances_from_rpc(rpc_tx);

        let token_mint =
            extract_token_mint_exact(&pre_balances, &post_balances).unwrap_or_default();

        let mut user_address = String::new();
        let mut virtual_pool_address = String::new();
        let mut transaction_type = String::new();
        let mut current_price_in_sol = 0.0;

        // Parse swap instruction to extract addresses and determine transaction type
        let enc_msg = match &rpc_tx.transaction.transaction {
            EncodedTransaction::Json(json) => json.message.clone(),
            _ => return Ok(()),
        };
        if let solana_transaction_status::UiMessage::Raw(msg) = enc_msg {
            for compiled in msg.instructions.iter() {
                if let Some(data_bytes) = Self::decode_instruction_data(&compiled.data) {
                    if data_bytes.starts_with(&SWAP_DISCRIMINATOR) {
                        if let Some(&virtual_pool_idx) = compiled.accounts.get(2) {
                            if let Some(virtual_pool_key) =
                                msg.account_keys.get(virtual_pool_idx as usize)
                            {
                                virtual_pool_address = virtual_pool_key.to_string();
                            }
                        }
                        if let Some(&user_address_idx) = compiled.accounts.get(9) {
                            if let Some(user_address_key) =
                                msg.account_keys.get(user_address_idx as usize)
                            {
                                user_address = user_address_key.to_string();
                            }
                        }

                        transaction_type = self
                            .determine_transaction_type(
                                &pre_balances,
                                &post_balances,
                                &token_mint,
                                &user_address,
                            )
                            .unwrap_or_default();
                        current_price_in_sol = self
                            .calculate_execution_price(
                                &pre_balances,
                                &post_balances,
                                &token_mint,
                                &user_address,
                            )
                            .unwrap_or_default();
                    }
                }
            }
        }

        if !token_mint.is_empty() {
            // Avoid duplicates if already inserted
            if self
                .trade_queries
                .trade_exists_by_hash(tx_sig)
                .await
                .unwrap_or(false)
            {
                return Ok(());
            }

            let virtual_pool_account = self
                .rpc
                .get_account(&Pubkey::from_str_const(&virtual_pool_address))
                .map_err(|e| anyhow::anyhow!("Failed to get virtual pool account: {e}"))?;

            let pool = decode_virtual_pool(&virtual_pool_account.data)
                .ok_or_else(|| anyhow::anyhow!("Failed to decode virtual pool data"))?;

            // Extract useful data from decoded pool
            let _base_reserve = pool.base_reserve;
            let quote_reserve = pool.quote_reserve;

            // // Calculate bonding curve progress
            // let bonding_curve_progress = get_pool_curve_progress(
            //     Decimal::from(quote_reserve),
            //     Decimal::from(self.default_migration_threshold),
            // );

            // Calculate market cap
            const BASE_TOKEN_DECIMALS: u8 = 6;
            const QUOTE_TOKEN_DECIMALS: u8 = 9;
            let market_cap = match get_market_cap_from_sqrt_price(
                pool.sqrt_price,
                self.initial_total_supply,
                BASE_TOKEN_DECIMALS,
                QUOTE_TOKEN_DECIMALS,
            ) {
                Ok(value) => value,
                Err(err) => {
                    warn!(
                        token_mint = %token_mint,
                        "Failed to calculate market cap from sqrt price: {err}"
                    );
                    return Ok(());
                }
            };

            let bonding_curve_progress = calculate_bonding_curve_progress(
                Decimal::from_f64(market_cap.mul(10_f64.powi(9))).unwrap_or(Decimal::ZERO),
                Decimal::from(self.default_migration_threshold),
            );

            // Calculate actual amounts from pool balance changes
            let (user_spend_sol, user_spend_token) = self.calculate_amounts_from_balances(
                &pre_balances,
                &post_balances,
                &token_mint,
                &user_address,
            );

            let quote_reserve_decimal = if quote_reserve > 0 {
                Some(Decimal::from(quote_reserve))
            } else {
                None
            };

            let _ = self
                .trade_queries
                .insert_trade(
                    &token_mint,
                    tx_sig,
                    &transaction_type,
                    Decimal::from_f64(current_price_in_sol).unwrap_or(Decimal::ZERO),
                    user_spend_sol,
                    user_spend_token,
                    &user_address,
                    &virtual_pool_address,
                    Decimal::from_f64(bonding_curve_progress).unwrap_or(Decimal::ZERO),
                    Decimal::from_f64(market_cap).unwrap_or(Decimal::ZERO),
                    quote_reserve_decimal,
                    Some(created_at),
                )
                .await;

            // Update OHLC candles for this trade
            // Convert created_at to milliseconds timestamp
            let ts_ms = created_at.timestamp_millis();
            let price = Decimal::from_f64(current_price_in_sol).unwrap_or(Decimal::ZERO);

            // Calculate volume in SOL: use user_spend_sol which is already in SOL units and positive for both buys and sells
            // For buys: user_spend_sol is the SOL spent (positive)
            // For sells: user_spend_sol is the SOL received (positive)
            // Both represent the SOL value of the trade, which is what we want for volume
            let volume_sol = user_spend_sol;

            // Calculate VWAP: price * volume / volume = price (for a single trade)
            let vwap = price;

            // Update OHLC candles for all intervals
            let intervals_ms = vec![
                1_000i64,    // 1s
                60_000,      // 1m
                300_000,     // 5m
                900_000,     // 15m
                3_600_000,   // 1h
                14_400_000,  // 4h
                86_400_000,  // 1d
                604_800_000, // 7d
            ];
            for &interval_ms in &intervals_ms {
                // Calculate bucket timestamp (floor to interval boundary)
                let bucket_ts = (ts_ms / interval_ms) * interval_ms;

                // For backfill, we upsert directly since we're processing historical data
                // The SQL will handle merging with existing candles correctly
                if let Err(e) = self
                    .trade_queries
                    .upsert_ohlc(
                        &token_mint,
                        interval_ms,
                        bucket_ts,
                        price,      // open: use current price (first trade in bucket sets open)
                        price,      // high: will be updated by SQL if higher exists
                        price,      // low: will be updated by SQL if lower exists
                        price,      // close: will be updated to latest price
                        volume_sol, // volume: will be accumulated by SQL
                        vwap,       // vwap: will be recalculated by SQL
                    )
                    .await
                {
                    tracing::warn!(
                        error = %e,
                        token_mint = %token_mint,
                        interval_ms = interval_ms,
                        "Failed to upsert OHLC candle in backfill"
                    );
                }
            }

            // Update user metrics
            // On buy: sol_amount increases, token_amount increases
            // On sell: sol_amount decreases, token_amount decreases
            let _ = self
                .user_metrics_queries
                .update_user_metrics(
                    &user_address,
                    &token_mint,
                    &transaction_type,
                    user_spend_sol,
                    user_spend_token,
                )
                .await;
        }
        Ok(())
    }

    async fn handle_create_migration_metadata(
        &self,
        tx_sig: &str,
        _ix: &solana_transaction_status::UiCompiledInstruction,
        rpc_tx: &EncodedConfirmedTransactionWithStatusMeta,
        created_at: DateTime<Utc>,
    ) -> Result<()> {
        let _meta = rpc_tx
            .transaction
            .meta
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("missing meta"))?;
        let enc_msg = match &rpc_tx.transaction.transaction {
            EncodedTransaction::Json(json) => json.message.clone(),
            _ => return Ok(()),
        };
        let mut virtual_pool_address = String::new();
        if let solana_transaction_status::UiMessage::Raw(msg) = enc_msg {
            for compiled in msg.instructions.iter() {
                if let Some(data_bytes) = Self::decode_instruction_data(&compiled.data) {
                    if data_bytes.starts_with(&CREATE_MIGRATION_METADATA_DISCRIMINATOR) {
                        if let Some(&virtual_pool_idx) = compiled.accounts.first() {
                            if let Some(virtual_pool_key) =
                                msg.account_keys.get(virtual_pool_idx as usize)
                            {
                                virtual_pool_address = virtual_pool_key.to_string();
                            }
                        }
                    }
                }
            }
        }

        // Create migration record with virtual pool address, metadata signature, and set status to 'processing'
        if !virtual_pool_address.is_empty() {
            let _ = self
                .token_migrations_queries
                .create_migration_via_virtual_pool(
                    Decimal::from_u64(self.default_migration_threshold).unwrap(),
                    &virtual_pool_address,
                    tx_sig,
                    created_at,
                )
                .await?;
        }
        Ok(())
    }

    async fn handle_migration(
        &self,
        tx_sig: &str,
        _ix: &solana_transaction_status::UiCompiledInstruction,
        rpc_tx: &EncodedConfirmedTransactionWithStatusMeta,
        _created_at: DateTime<Utc>,
    ) -> Result<()> {
        let _meta = rpc_tx
            .transaction
            .meta
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("missing meta"))?;
        let enc_msg = match &rpc_tx.transaction.transaction {
            EncodedTransaction::Json(json) => json.message.clone(),
            _ => return Ok(()),
        };
        let mut virtual_pool_address = String::new();
        let mut token_mint = String::new();
        if let solana_transaction_status::UiMessage::Raw(msg) = enc_msg {
            for compiled in msg.instructions.iter() {
                if let Some(data_bytes) = Self::decode_instruction_data(&compiled.data) {
                    if data_bytes.starts_with(&MIGRATION_DISCRIMINATOR) {
                        if let Some(&virtual_pool_idx) = compiled.accounts.first() {
                            if let Some(virtual_pool_key) =
                                msg.account_keys.get(virtual_pool_idx as usize)
                            {
                                virtual_pool_address = virtual_pool_key.to_string();
                            }
                        }
                        if let Some(&token_mint_idx) = compiled.accounts.get(13) {
                            if let Some(token_mint_key) =
                                msg.account_keys.get(token_mint_idx as usize)
                            {
                                token_mint = token_mint_key.to_string();
                            }
                        }
                    }
                }
            }
        }

        // Upsert migration record with token mint, status to 'completed' for that virtual pool
        if !virtual_pool_address.is_empty() && !token_mint.is_empty() {
            let _ = self
                .token_migrations_queries
                .update_migration_via_virtual_pool(&virtual_pool_address, &token_mint, tx_sig)
                .await?;
        }
        Ok(())
    }
}
