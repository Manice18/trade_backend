//! Trading service for building and executing trades.
//!
//! Phase 1: Returns placeholder/mock unsigned transactions
//! Phase 2: Quote endpoint with real pool data, AMM calculations, and caching
//! Phase 4: Full trading with server wallet signing

use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use cache::modules::trading_cache::{
    summarize_trade_rail_outcomes, trade_rail_score_key, TradeRailOutcomeSample,
    TradeRailScoreSummary,
};
use cache::CacheClient;
use db::{DatabaseManager, VirtualPoolQueries};
use redis::AsyncCommands;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use solana_commitment_config::CommitmentConfig;
use solana_sdk::{
    hash::Hash,
    instruction::{AccountMeta, Instruction},
    message::Message,
    pubkey::Pubkey,
    transaction::Transaction,
};
use solana_transaction_status::{
    option_serializer::OptionSerializer, EncodedConfirmedTransactionWithStatusMeta,
    EncodedTransaction, UiMessage, UiTransactionStatusMeta, UiTransactionTokenBalance,
};
use std::str::FromStr;
use std::sync::Arc;
use tracing::{debug, info, instrument, warn};

use crate::ata::{
    build_create_ata_idempotent_instruction, get_token_ata_address, get_wsol_ata_address,
};
use crate::client::{
    BroadcastRailOrdering, BroadcastResult, ConfirmationObservation, LatestBlockhashContext,
    PrioritizationFeeEstimate, SolanaClient,
};
use crate::error::TradingError;
use crate::instructions::{
    build_initialize_user_token_account_instruction, build_swap_instruction_with_derived_vaults,
    SwapParameters, TradeDirection,
};
use crate::pda::derive_pool_address;
use crate::pool::VirtualPool;
use crate::priority_fee::{
    build_send_priority_fee_instructions, build_swap_priority_fee_instructions,
    calculate_priority_fee, estimate_priority_fee_cost, split_stm_priority_fee_budget,
    CongestionMode, PriorityFeeCluster, StmPriorityFeePlan, SEND_COMPUTE_UNIT_LIMIT,
};
use crate::program::{QUOTE_MINT, SPL_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID};
use crate::types::{
    BuyRequest, QuoteRequest, QuoteResponse, SellRequest, SendTokenRequest, TradeRequest,
    TradeResponse, TradeSide, MIN_TRADE_SOL,
};

/// Configuration for the trading service
#[derive(Debug, Clone)]
pub struct TradingServiceConfig {
    /// Whether to use placeholder transactions (Phase 1)
    pub use_placeholder: bool,
    /// Default slippage in basis points
    pub default_slippage_bps: u32,
    /// Maximum slippage allowed in basis points
    pub max_slippage_bps: u32,
    /// Minimum trade amount in SOL
    pub min_trade_sol: Decimal,
    /// Maximum trade amount in SOL
    pub max_trade_sol: Decimal,
    /// Pool state cache TTL in seconds
    pub pool_cache_ttl_seconds: u64,
    /// Account-existence cache TTL in seconds
    pub account_cache_ttl_seconds: u64,
}

impl Default for TradingServiceConfig {
    fn default() -> Self {
        Self {
            use_placeholder: true,                // Phase 1: always use placeholder
            default_slippage_bps: 100,            // 1%
            max_slippage_bps: 5000,               // 50%
            min_trade_sol: Decimal::new(1, 3),    // 0.001 SOL
            max_trade_sol: Decimal::new(1000, 0), // 1000 SOL
            pool_cache_ttl_seconds: 30,           // 30 second cache TTL
            account_cache_ttl_seconds: 30,        // 30 second account-existence cache TTL
        }
    }
}

fn configured_jito_tip_account() -> Option<Pubkey> {
    let tip_account = std::env::var("TRADING_JITO_TIP_ACCOUNT").ok()?;
    Pubkey::from_str(&tip_account).ok()
}

fn configured_jito_tip_instruction(
    server_wallet: &Pubkey,
    tip_lamports: u64,
) -> Option<Instruction> {
    if tip_lamports == 0 {
        return None;
    }

    let tip_pubkey = configured_jito_tip_account()?;
    Some(TradingService::build_system_transfer(
        server_wallet,
        &tip_pubkey,
        tip_lamports,
    ))
}

impl TradingServiceConfig {
    pub fn from_env() -> Self {
        let mut config = Self::default();
        config.pool_cache_ttl_seconds = std::env::var("STREAM_POOL_CACHE_TTL_SECS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(config.pool_cache_ttl_seconds)
            .max(1);
        config.account_cache_ttl_seconds = std::env::var("STREAM_ACCOUNT_CACHE_TTL_SECS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(config.account_cache_ttl_seconds)
            .max(1);
        config
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidatedPoolSnapshot {
    pub token_mint: String,
    pub pool_address: String,
    pub config_address: String,
    pub pool_state_base64: String,
    pub generated_at_ms: i64,
    pub expires_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreparedStmBuildCache {
    pub wallet_address: String,
    pub token_mint: String,
    pub side: String,
    pub sol_balance: Option<u64>,
    pub token_balance: Option<u64>,
    pub account_addresses: Vec<String>,
    pub account_exists: Vec<bool>,
    #[serde(default)]
    pub recent_blockhash: Option<String>,
    #[serde(default)]
    pub last_valid_block_height: Option<u64>,
    #[serde(default)]
    pub blockhash_fetched_at_ms: Option<i64>,
    pub prepared_at_ms: i64,
    pub expires_at_ms: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StreamFunRailSelection {
    pub requested_rail: String,
    pub rail_order: Vec<String>,
    pub include_jito: bool,
    pub recent_landing_success_bps: Option<u16>,
}

/// Trading service for executing trades
pub struct TradingService {
    /// Solana client for RPC operations
    client: Arc<SolanaClient>,
    /// Dedicated devnet RPC client for stream-native execution.
    devnet_client: Arc<SolanaClient>,
    /// Dedicated mainnet RPC client for Jupiter/external execution.
    mainnet_client: Arc<SolanaClient>,
    /// Process-default cluster, retained for backwards compatibility.
    default_is_devnet: bool,
    /// Database manager for pool queries
    db_manager: DatabaseManager,
    /// Cache client for pool state caching
    cache_client: Option<Arc<CacheClient>>,
    /// Service configuration
    config: TradingServiceConfig,
}

impl TradingService {
    /// Create a new trading service
    pub fn new(
        client: Arc<SolanaClient>,
        db_manager: DatabaseManager,
        cache_client: Option<Arc<CacheClient>>,
        config: TradingServiceConfig,
    ) -> Self {
        let default_is_devnet = std::env::var("IS_DEVNET")
            .map(|v| v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);
        let devnet_client = if default_is_devnet {
            client.clone()
        } else {
            Arc::new(SolanaClient::new(
                crate::client::SolanaClientConfig::for_cluster(false),
            ))
        };
        let mainnet_client = if default_is_devnet {
            Arc::new(SolanaClient::new(
                crate::client::SolanaClientConfig::for_cluster(true),
            ))
        } else {
            client.clone()
        };

        Self {
            client,
            devnet_client,
            mainnet_client,
            default_is_devnet,
            db_manager,
            cache_client,
            config,
        }
    }

    /// Create with default configuration (for backward compatibility)
    ///
    /// Note: This is deprecated and will panic. Use new() with proper dependencies.
    #[deprecated(note = "Use TradingService::new() with proper dependencies")]
    pub fn with_defaults() -> Self {
        panic!("TradingService::with_defaults() is deprecated. Use TradingService::new() with proper dependencies.")
    }

    fn cluster_client(&self, use_mainnet: bool) -> &SolanaClient {
        if use_mainnet {
            self.mainnet_client.as_ref()
        } else {
            self.devnet_client.as_ref()
        }
    }

    pub fn stream_fun_use_mainnet(&self) -> bool {
        std::env::var("STREAM_FUN_USE_MAINNET")
            .map(|value| value.eq_ignore_ascii_case("true"))
            .unwrap_or(false)
    }

    fn stream_fun_client(&self) -> &SolanaClient {
        self.cluster_client(self.stream_fun_use_mainnet())
    }

    pub async fn stream_fun_latest_blockhash(
        &self,
    ) -> Result<solana_sdk::hash::Hash, TradingError> {
        self.stream_fun_client().get_latest_blockhash().await
    }

    pub async fn stream_fun_latest_blockhash_context(
        &self,
    ) -> Result<LatestBlockhashContext, TradingError> {
        self.stream_fun_client()
            .get_latest_blockhash_context()
            .await
    }

    pub async fn stream_fun_block_height(&self) -> Result<u64, TradingError> {
        self.stream_fun_client().get_block_height().await
    }

    pub fn prepared_stm_blockhash_context(
        cache: &PreparedStmBuildCache,
    ) -> Option<LatestBlockhashContext> {
        cached_blockhash_context(cache)
    }

    pub async fn stream_fun_sol_balance(&self, address: &Pubkey) -> Result<u64, TradingError> {
        self.stream_fun_client().get_sol_balance(address).await
    }

    pub async fn stream_fun_accounts_exist(
        &self,
        addresses: &[Pubkey],
    ) -> Result<Vec<bool>, TradingError> {
        self.stream_fun_client().accounts_exist(addresses).await
    }

    pub async fn stream_fun_rent_exempt_minimum(
        &self,
        data_len: usize,
    ) -> Result<u64, TradingError> {
        self.stream_fun_client()
            .get_minimum_balance_for_rent_exemption(data_len)
            .await
    }

    pub fn stream_fun_jito_tip_instruction(
        &self,
        payer: &Pubkey,
        lamports: u64,
    ) -> Option<Instruction> {
        configured_jito_tip_instruction(payer, lamports)
    }

    fn active_stream_fun_config_pubkey(&self) -> Result<Pubkey, TradingError> {
        let config_address_str =
            crate::program::resolved_stream_fun_config_address(!self.stream_fun_use_mainnet());

        Pubkey::from_str(&config_address_str)
            .map_err(|e| TradingError::Internal(format!("Invalid stream.fun config address: {e}")))
    }

    pub fn stream_fun_requested_submit_rail(&self) -> String {
        if self.stream_fun_use_mainnet() && self.stream_fun_client().jito_submit_enabled() {
            "jito_first".to_string()
        } else {
            "rpc_hedged".to_string()
        }
    }

    pub async fn stream_fun_submit_strategy(&self) -> StreamFunRailSelection {
        let mainnet = self.stream_fun_use_mainnet();
        let default_requested_rail = self.stream_fun_requested_submit_rail();
        let mut rpc_rails = std::iter::once("rpc_primary".to_string())
            .chain(
                self.stream_fun_client()
                    .config()
                    .secondary_rpc_urls
                    .iter()
                    .enumerate()
                    .map(|(index, _)| format!("rpc_secondary_{}", index + 1)),
            )
            .collect::<Vec<_>>();
        let jito_enabled = mainnet && self.stream_fun_client().jito_submit_enabled();
        let jito_rail = "jito_bundle".to_string();
        let congestion_mode = CongestionMode::from_env();

        if let Some(cache_client) = self.cache_client.as_ref() {
            let cluster = if mainnet { "mainnet" } else { "devnet" };
            let mut rails_to_load = rpc_rails.clone();
            if jito_enabled {
                rails_to_load.push(jito_rail.clone());
            }
            let summaries = self
                .load_trade_rail_score_summaries(cache_client, cluster, &rails_to_load)
                .await;

            rpc_rails = order_rpc_rails(&rpc_rails, &summaries);

            let jito_summary = summaries.get(&jito_rail);
            let include_jito = should_include_jito(jito_summary, congestion_mode);
            let jito_first = should_prefer_jito_first(jito_summary, jito_enabled, congestion_mode);
            let mut rail_order = rpc_rails.clone();
            if jito_enabled && include_jito {
                if jito_first {
                    rail_order.insert(0, jito_rail.clone());
                } else {
                    rail_order.push(jito_rail.clone());
                }
            }

            return StreamFunRailSelection {
                requested_rail: if rail_order.first().map(String::as_str) == Some("jito_bundle") {
                    "jito_first".to_string()
                } else {
                    "rpc_hedged".to_string()
                },
                rail_order,
                include_jito: jito_enabled && include_jito,
                recent_landing_success_bps: jito_summary.map(|summary| summary.success_bps),
            };
        }

        let mut rail_order = rpc_rails;
        if default_requested_rail == "jito_first" {
            rail_order.insert(0, jito_rail);
        }

        StreamFunRailSelection {
            requested_rail: default_requested_rail,
            rail_order,
            include_jito: jito_enabled,
            recent_landing_success_bps: None,
        }
    }

    pub fn stream_fun_execution_fee_plan(
        &self,
        requested_priority_fee: Option<u64>,
    ) -> StmPriorityFeePlan {
        self.stream_fun_execution_fee_plan_with_oracle(requested_priority_fee, None, None)
    }

    pub async fn stream_fun_execution_fee_plan_for_writable_accounts(
        &self,
        requested_priority_fee: Option<u64>,
        writable_accounts: &[Pubkey],
    ) -> StmPriorityFeePlan {
        let oracle_estimate = match self
            .stream_fun_client()
            .estimate_recent_prioritization_fee(writable_accounts)
            .await
        {
            Ok(value) => value,
            Err(error) => {
                warn!(
                    error = %error,
                    writable_account_count = writable_accounts.len(),
                    "Failed to sample recent prioritization fees; using fallback policy"
                );
                None
            }
        };

        let recent_landing_success_bps = self
            .stream_fun_submit_strategy()
            .await
            .recent_landing_success_bps;

        self.stream_fun_execution_fee_plan_with_oracle(
            requested_priority_fee,
            oracle_estimate,
            recent_landing_success_bps,
        )
    }

    fn stream_fun_execution_fee_plan_with_oracle(
        &self,
        requested_priority_fee: Option<u64>,
        oracle_estimate: Option<PrioritizationFeeEstimate>,
        recent_landing_success_bps: Option<u16>,
    ) -> StmPriorityFeePlan {
        let congestion_mode = CongestionMode::from_env();
        let oracle_floor = oracle_estimate.map(|estimate| {
            if congestion_mode == CongestionMode::Elevated {
                estimate.p90_micro_lamports
            } else {
                estimate.p75_micro_lamports
            }
        });
        let effective_requested_priority_fee = match (requested_priority_fee, oracle_floor) {
            (Some(requested), Some(oracle_floor)) => Some(requested.max(oracle_floor)),
            (None, Some(oracle_floor)) => Some(oracle_floor),
            (requested, None) => requested,
        };

        split_stm_priority_fee_budget(crate::priority_fee::StmPriorityFeePolicyInput {
            requested_priority_fee: effective_requested_priority_fee,
            cluster: if self.stream_fun_use_mainnet() {
                PriorityFeeCluster::Mainnet
            } else {
                PriorityFeeCluster::Devnet
            },
            jito_enabled: self.stream_fun_client().jito_submit_enabled(),
            tip_account_configured: configured_jito_tip_account().is_some(),
            recent_landing_success_bps,
            congestion_mode,
        })
    }

    pub async fn stream_fun_broadcast_rail_ordering(&self) -> BroadcastRailOrdering {
        let selection = self.stream_fun_submit_strategy().await;
        BroadcastRailOrdering {
            requested_rail: Some(selection.requested_rail),
            ordered_rails: selection.rail_order,
            include_jito: selection.include_jito,
        }
    }

    async fn load_trade_rail_score_summaries(
        &self,
        cache_client: &CacheClient,
        cluster: &str,
        rails: &[String],
    ) -> std::collections::HashMap<String, TradeRailScoreSummary> {
        let mut summaries = std::collections::HashMap::new();
        for rail in rails {
            let outcomes = load_trade_rail_outcomes(cache_client, cluster, rail).await;
            if let Some(summary) = summarize_trade_rail_outcomes(rail, &outcomes) {
                summaries.insert(rail.clone(), summary);
            }
        }
        summaries
    }

    fn account_cache_ttl(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.config.account_cache_ttl_seconds)
    }

    fn encode_pool_state_snapshot(pool_state: &VirtualPool) -> String {
        BASE64.encode(bytemuck::bytes_of(pool_state))
    }

    fn decode_pool_state_snapshot(encoded: &str) -> Result<VirtualPool, TradingError> {
        let decoded = BASE64
            .decode(encoded)
            .map_err(|e| TradingError::Internal(format!("Invalid pool snapshot encoding: {e}")))?;
        let pool_state = bytemuck::try_from_bytes::<VirtualPool>(&decoded)
            .map_err(|e| TradingError::Internal(format!("Invalid pool snapshot bytes: {e:?}")))?;
        Ok(*pool_state)
    }

    fn snapshot_from_pool_state(
        &self,
        token_mint: &str,
        pool_address: &Pubkey,
        pool_state: &VirtualPool,
    ) -> ValidatedPoolSnapshot {
        let generated_at_ms = chrono::Utc::now().timestamp_millis();
        let ttl_ms = (self.config.pool_cache_ttl_seconds.max(1) as i64).saturating_mul(1000);
        ValidatedPoolSnapshot {
            token_mint: token_mint.to_string(),
            pool_address: pool_address.to_string(),
            config_address: pool_state.config.to_string(),
            pool_state_base64: Self::encode_pool_state_snapshot(pool_state),
            generated_at_ms,
            expires_at_ms: generated_at_ms.saturating_add(ttl_ms),
        }
    }

    async fn cached_account_exists(
        &self,
        namespace: &str,
        address: &Pubkey,
    ) -> Result<bool, TradingError> {
        let Some(cache_client) = self.cache_client.as_ref() else {
            return self.stream_fun_client().account_exists(address).await;
        };

        let cache_key = format!("{namespace}:{address}");
        if let Ok(Some(cached)) = cache_client.get::<bool>(&cache_key).await {
            return Ok(cached);
        }

        let exists = self.stream_fun_client().account_exists(address).await?;
        if exists {
            let _ = cache_client
                .set(&cache_key, &exists, self.account_cache_ttl())
                .await;
        }
        Ok(exists)
    }

    fn validated_pool_state_from_snapshot(
        &self,
        token_mint: &str,
        snapshot: &ValidatedPoolSnapshot,
    ) -> Result<Option<(Pubkey, VirtualPool)>, TradingError> {
        if snapshot.token_mint != token_mint {
            return Ok(None);
        }
        if snapshot.expires_at_ms <= chrono::Utc::now().timestamp_millis() {
            return Ok(None);
        }

        let token_mint_pubkey = Pubkey::from_str(token_mint)
            .map_err(|_| TradingError::InvalidRequest("Invalid token mint".into()))?;
        let expected_config = self.active_stream_fun_config_pubkey()?;
        let pool_address = Pubkey::from_str(&snapshot.pool_address)
            .map_err(|_| TradingError::Internal("Invalid pool address in snapshot".into()))?;
        let pool_state = Self::decode_pool_state_snapshot(&snapshot.pool_state_base64)?;

        if pool_state.config != expected_config
            || snapshot.config_address != expected_config.to_string()
            || pool_state.base_mint != token_mint_pubkey
            || pool_state.is_migrated != 0
        {
            return Ok(None);
        }

        let expected_pool =
            derive_pool_address(&expected_config, &token_mint_pubkey, &QUOTE_MINT).0;
        if expected_pool != pool_address {
            return Ok(None);
        }

        Ok(Some((pool_address, pool_state)))
    }

    async fn resolve_validated_pool_state(
        &self,
        token_mint: &str,
        snapshot: Option<&ValidatedPoolSnapshot>,
    ) -> Result<(Pubkey, VirtualPool), TradingError> {
        if let Some(snapshot) = snapshot {
            if let Some((pool_address, pool_state)) =
                self.validated_pool_state_from_snapshot(token_mint, snapshot)?
            {
                return Ok((pool_address, pool_state));
            }
        }

        let (_pool_record, pool_address, pool_state) =
            self.load_validated_pool_state(token_mint, false).await?;
        Ok((pool_address, pool_state))
    }

    async fn load_validated_pool_state(
        &self,
        token_mint: &str,
        bypass_cache: bool,
    ) -> Result<(db::VirtualPoolRecord, Pubkey, VirtualPool), TradingError> {
        let db_lookup_started_at = std::time::Instant::now();
        let pool_queries = VirtualPoolQueries::new(self.db_manager.read_pool().clone());
        let pool_record = pool_queries
            .get_pool_by_token(token_mint)
            .await
            .map_err(|e| TradingError::Internal(format!("DB error: {e}")))?
            .ok_or_else(|| TradingError::PoolNotFound(token_mint.to_string()))?;
        let db_lookup_latency_ms = db_lookup_started_at.elapsed().as_millis() as u64;

        let token_mint_pubkey = Pubkey::from_str(token_mint)
            .map_err(|_| TradingError::InvalidRequest("Invalid token mint".into()))?;
        let pool_address = Pubkey::from_str(&pool_record.pool_address)
            .map_err(|_| TradingError::Internal("Invalid pool address".into()))?;
        let expected_config = self.active_stream_fun_config_pubkey()?;

        let pool_fetch_started_at = std::time::Instant::now();
        let pool_state = self.fetch_pool_state(&pool_address, bypass_cache).await?;
        let pool_fetch_latency_ms = pool_fetch_started_at.elapsed().as_millis() as u64;

        if pool_state.config != expected_config {
            return Err(TradingError::PoolUnavailable(
                "cluster_config_mismatch".to_string(),
            ));
        }

        let expected_pool =
            derive_pool_address(&expected_config, &token_mint_pubkey, &QUOTE_MINT).0;
        if expected_pool != pool_address {
            return Err(TradingError::PoolUnavailable(
                "stale_pool_address".to_string(),
            ));
        }

        if pool_state.base_mint != token_mint_pubkey {
            return Err(TradingError::PoolUnavailable(
                "base_mint_mismatch".to_string(),
            ));
        }

        if pool_state.is_migrated != 0 {
            return Err(TradingError::PoolUnavailable("pool_migrated".to_string()));
        }

        tracing::debug!(
            token_mint = %token_mint,
            pool_address = %pool_address,
            db_lookup_latency_ms,
            pool_fetch_latency_ms,
            pool_cache_ttl_secs = self.config.pool_cache_ttl_seconds,
            "Validated stream.fun pool for active cluster"
        );

        Ok((pool_record, pool_address, pool_state))
    }

    pub async fn validated_pool_state_for_token(
        &self,
        token_mint: &str,
    ) -> Result<(db::VirtualPoolRecord, Pubkey, VirtualPool), TradingError> {
        self.load_validated_pool_state(token_mint, false).await
    }

    pub async fn validated_pool_state_for_token_fresh(
        &self,
        token_mint: &str,
    ) -> Result<(db::VirtualPoolRecord, Pubkey, VirtualPool), TradingError> {
        self.load_validated_pool_state(token_mint, true).await
    }

    pub async fn validated_pool_snapshot_for_token(
        &self,
        token_mint: &str,
    ) -> Result<ValidatedPoolSnapshot, TradingError> {
        let (_pool_record, pool_address, pool_state) =
            self.load_validated_pool_state(token_mint, false).await?;
        Ok(self.snapshot_from_pool_state(token_mint, &pool_address, &pool_state))
    }

    pub async fn stream_pool_exists_on_current_cluster(
        &self,
        token_mint: &str,
    ) -> Result<bool, TradingError> {
        let token_mint_pubkey = Pubkey::from_str(token_mint)
            .map_err(|_| TradingError::InvalidRequest("Invalid token mint".into()))?;
        let expected_config = self.active_stream_fun_config_pubkey()?;
        let pool_address = derive_pool_address(&expected_config, &token_mint_pubkey, &QUOTE_MINT).0;

        let account_data = match self
            .stream_fun_client()
            .get_account_data(&pool_address)
            .await
        {
            Ok(data) => data,
            Err(TradingError::RpcError(error))
                if error.contains("AccountNotFound")
                    || error.contains("could not find account")
                    || error.contains("was not found") =>
            {
                return Ok(false);
            }
            Err(error) => return Err(error),
        };

        let pool_state = match VirtualPool::from_account_data(&account_data) {
            Ok(state) => state,
            Err(_) => return Ok(false),
        };

        Ok(pool_state.config == expected_config
            && pool_state.base_mint == token_mint_pubkey
            && pool_state.is_migrated == 0)
    }

    pub async fn validate_stream_fun_environment(&self) -> Result<(), TradingError> {
        let pool_queries = VirtualPoolQueries::new(self.db_manager.read_pool().clone());
        let pool_records = pool_queries
            .get_recent_active_pools(32)
            .await
            .map_err(|e| TradingError::Internal(format!("DB error: {e}")))?;
        if pool_records.is_empty() {
            tracing::info!(
                "No active stream.fun pools found; skipping environment sanity validation"
            );
            return Ok(());
        }

        let expected_config = self.active_stream_fun_config_pubkey()?;
        let mut saw_cluster_mismatch = false;
        let mut last_validation_error: Option<TradingError> = None;

        for pool_record in pool_records {
            let token_mint_pubkey = Pubkey::from_str(&pool_record.token_mint).map_err(|_| {
                TradingError::Internal("Invalid token mint in virtual_pools".into())
            })?;
            let pool_address = Pubkey::from_str(&pool_record.pool_address).map_err(|_| {
                TradingError::Internal("Invalid pool address in virtual_pools".into())
            })?;

            let pool_state = match self.fetch_pool_state(&pool_address, false).await {
                Ok(state) => state,
                Err(error) => {
                    last_validation_error = Some(error);
                    continue;
                }
            };

            if pool_state.config != expected_config {
                saw_cluster_mismatch = true;
                continue;
            }

            let derived_pool =
                derive_pool_address(&expected_config, &token_mint_pubkey, &QUOTE_MINT).0;
            if derived_pool != pool_address {
                last_validation_error = Some(TradingError::PoolUnavailable(
                    "stale_pool_address".to_string(),
                ));
                continue;
            }

            tracing::info!(
                token_mint = %pool_record.token_mint,
                pool_address = %pool_record.pool_address,
                config = %expected_config,
                "Validated stream.fun environment against active pool"
            );

            return Ok(());
        }

        if saw_cluster_mismatch && last_validation_error.is_none() {
            tracing::warn!(
                config = %expected_config,
                "Active stream.fun pools exist, but none matched the current cluster config; skipping strict startup validation"
            );
            return Ok(());
        }

        Err(last_validation_error.unwrap_or_else(|| {
            TradingError::PoolUnavailable("cluster_config_mismatch".to_string())
        }))
    }

    /// Build a trade transaction
    ///
    /// Phase 1: Returns a placeholder transaction
    /// Phase 2: Will build actual pump.fun/Raydium transaction
    #[instrument(skip(self), fields(order_id = %request.order_id, token_mint = %request.token_mint, side = ?request.side))]
    pub async fn build_trade_transaction(
        &self,
        request: &TradeRequest,
    ) -> Result<TradeResponse, TradingError> {
        info!("Building trade transaction");

        // Validate the request
        self.validate_request(request)?;

        if self.config.use_placeholder {
            // Phase 1: Return placeholder transaction
            return self.build_placeholder_transaction(request).await;
        }

        // Phase 2: Build actual transaction (not implemented yet)
        Err(TradingError::ServiceUnavailable(
            "Full transaction building not implemented yet".to_string(),
        ))
    }

    /// Validate a trade request
    fn validate_request(&self, request: &TradeRequest) -> Result<(), TradingError> {
        // Validate order ID
        if request.order_id.is_empty() {
            return Err(TradingError::InvalidRequest(
                "order_id is required".to_string(),
            ));
        }

        // Validate token mint
        if Pubkey::from_str(&request.token_mint).is_err() {
            return Err(TradingError::InvalidRequest(
                "Invalid token_mint address".to_string(),
            ));
        }

        // Validate user address
        if Pubkey::from_str(&request.user_address).is_err() {
            return Err(TradingError::InvalidRequest(
                "Invalid user_address".to_string(),
            ));
        }

        // Validate amounts
        match request.side {
            TradeSide::Buy => {
                let amount_str = request.amount_sol.as_ref().ok_or_else(|| {
                    TradingError::InvalidAmount("amount_sol required for buy".to_string())
                })?;

                let amount = Decimal::from_str(amount_str).map_err(|_| {
                    TradingError::InvalidAmount("Invalid amount_sol format".to_string())
                })?;

                if amount <= Decimal::ZERO {
                    return Err(TradingError::InvalidAmount(
                        "amount_sol must be positive".to_string(),
                    ));
                }

                if amount < self.config.min_trade_sol {
                    return Err(TradingError::InvalidAmount(format!(
                        "Amount below minimum: {} SOL",
                        self.config.min_trade_sol
                    )));
                }

                if amount > self.config.max_trade_sol {
                    return Err(TradingError::InvalidAmount(format!(
                        "Amount above maximum: {} SOL",
                        self.config.max_trade_sol
                    )));
                }
            }
            TradeSide::Sell => {
                let amount_str = request.amount_token.as_ref().ok_or_else(|| {
                    TradingError::InvalidAmount("amount_token required for sell".to_string())
                })?;

                let amount = Decimal::from_str(amount_str).map_err(|_| {
                    TradingError::InvalidAmount("Invalid amount_token format".to_string())
                })?;

                if amount <= Decimal::ZERO {
                    return Err(TradingError::InvalidAmount(
                        "amount_token must be positive".to_string(),
                    ));
                }
            }
        }

        // Validate slippage
        if request.slippage_bps > self.config.max_slippage_bps {
            return Err(TradingError::InvalidRequest(format!(
                "Slippage {} exceeds maximum {}",
                request.slippage_bps, self.config.max_slippage_bps
            )));
        }

        debug!("Trade request validated successfully");
        Ok(())
    }

    /// Build a placeholder transaction for Phase 1
    ///
    /// This creates a minimal valid transaction structure that the frontend
    /// can sign and submit. The actual trade logic will be added in Phase 2.
    async fn build_placeholder_transaction(
        &self,
        request: &TradeRequest,
    ) -> Result<TradeResponse, TradingError> {
        debug!("Building placeholder transaction");

        // Log warning if priority_fee is set (ignored in placeholder mode)
        if request.priority_fee.is_some() {
            tracing::warn!(
                order_id = %request.order_id,
                priority_fee = ?request.priority_fee,
                "Priority fee ignored in placeholder mode"
            );
        }

        let user_pubkey = Pubkey::from_str(&request.user_address)
            .map_err(|_| TradingError::InvalidRequest("Invalid user address".to_string()))?;

        let token_mint = Pubkey::from_str(&request.token_mint)
            .map_err(|_| TradingError::InvalidRequest("Invalid token mint".to_string()))?;

        // Get latest blockhash for the transaction
        let blockhash = self.stream_fun_client().get_latest_blockhash().await?;

        // Create a placeholder instruction
        // In Phase 2, this will be replaced with actual pump.fun/Raydium instructions
        // Using the native system program ID directly
        let system_program_id = Pubkey::from_str("11111111111111111111111111111111").unwrap();
        let placeholder_instruction = Instruction::new_with_bytes(
            system_program_id,
            &[], // Empty data
            vec![
                AccountMeta::new(user_pubkey, true),
                AccountMeta::new_readonly(token_mint, false),
            ],
        );

        // Build the transaction with recent blockhash
        let mut message = Message::new(&[placeholder_instruction], Some(&user_pubkey));
        message.recent_blockhash = blockhash;
        let transaction = Transaction::new_unsigned(message);

        // Serialize and encode the transaction
        let serialized = bincode::serialize(&transaction)
            .map_err(|e| TradingError::Internal(format!("Failed to serialize transaction: {e}")))?;
        let encoded = BASE64.encode(&serialized);

        // Calculate placeholder estimates
        let (estimated_output, price_impact_bps) = self.calculate_placeholder_estimates(request);

        info!(
            order_id = %request.order_id,
            side = %request.side,
            "Placeholder transaction built successfully"
        );

        Ok(TradeResponse {
            order_id: request.order_id.clone(),
            status: "submitted".to_string(),
            unsigned_transaction: Some(encoded),
            transaction_signature: None,
            estimated_output: Some(estimated_output),
            price_impact_bps: Some(price_impact_bps),
            price: Some("0.0001".to_string()), // Placeholder price
        })
    }

    /// Calculate placeholder estimates for the trade
    fn calculate_placeholder_estimates(&self, request: &TradeRequest) -> (String, u32) {
        // These are placeholder values
        // In Phase 2, these will be calculated from actual pool data
        match request.side {
            TradeSide::Buy => {
                let amount_sol = request
                    .amount_sol
                    .as_ref()
                    .and_then(|s| Decimal::from_str(s).ok())
                    .unwrap_or(Decimal::ZERO);
                // Placeholder: 1 SOL = 1,000,000 tokens
                let estimated_tokens = amount_sol * Decimal::new(1_000_000, 0);
                (estimated_tokens.to_string(), 50) // 0.5% impact
            }
            TradeSide::Sell => {
                let amount_token = request
                    .amount_token
                    .as_ref()
                    .and_then(|s| Decimal::from_str(s).ok())
                    .unwrap_or(Decimal::ZERO);
                // Placeholder: 1,000,000 tokens = 1 SOL
                let estimated_sol = amount_token / Decimal::new(1_000_000, 0);
                (estimated_sol.to_string(), 50) // 0.5% impact
            }
        }
    }

    /// Get a quote for a trade (without building transaction)
    /// Phase 2: Real implementation with pool data and AMM calculations
    #[instrument(skip(self), fields(token_mint = %request.token_mint, side = ?request.side))]
    pub async fn get_quote(&self, request: &QuoteRequest) -> Result<QuoteResponse, TradingError> {
        let (quote, _snapshot) = self.get_quote_with_snapshot(request).await?;
        Ok(quote)
    }

    pub async fn get_quote_with_snapshot(
        &self,
        request: &QuoteRequest,
    ) -> Result<(QuoteResponse, ValidatedPoolSnapshot), TradingError> {
        debug!("Getting trade quote");

        // Validate token mint
        if Pubkey::from_str(&request.token_mint).is_err() {
            return Err(TradingError::InvalidRequest(
                "Invalid token_mint address".to_string(),
            ));
        }

        // Parse amount
        let amount_in = request
            .amount
            .parse::<u64>()
            .map_err(|_| TradingError::InvalidAmount("Invalid amount format".to_string()))?;

        if amount_in == 0 {
            return Err(TradingError::InvalidAmount(
                "Amount must be greater than 0".to_string(),
            ));
        }

        // 1. Load and validate the pool for the active cluster
        let (_pool_record, pool_address, pool_state) = self
            .load_validated_pool_state(&request.token_mint, false)
            .await?;

        // 3. Calculate output using AMM math
        let is_buy = matches!(request.side, TradeSide::Buy);
        let amount_out = pool_state
            .calculate_output_amount(amount_in, is_buy)
            .map_err(|e| TradingError::Internal(format!("AMM calculation error: {e}")))?;

        // 4. Calculate price impact
        let price_impact_bps = pool_state.calculate_price_impact(amount_in, is_buy);

        // 5. Recommend slippage based on impact
        let recommended_slippage_bps = if price_impact_bps < 100 {
            100 // 1% if low impact
        } else if price_impact_bps < 500 {
            300 // 3% if medium impact
        } else {
            500 // 5% if high impact
        };

        // 6. Calculate minimum amount out with recommended slippage
        let minimum_output = amount_out
            .checked_mul(10000 - recommended_slippage_bps as u64)
            .and_then(|v| v.checked_div(10000))
            .ok_or(TradingError::Internal(
                "Overflow in slippage calculation".into(),
            ))?;

        // Quote/build price is a pre-trade UX estimate. Confirmed chart state uses
        // the confirmed post-trade market price from the backend read model path.
        let price = pool_state.get_ui_price();

        info!(
            token_mint = %request.token_mint,
            amount_in,
            amount_out,
            price,
            price_impact_bps,
            "Quote calculated successfully"
        );

        let quote = QuoteResponse {
            input_amount: amount_in.to_string(),
            output_amount: amount_out.to_string(),
            price: price.to_string(),
            price_impact_bps,
            minimum_output: minimum_output.to_string(),
            valid_until: chrono::Utc::now().timestamp_millis() + 30_000, // 30 seconds
        };
        let snapshot =
            self.snapshot_from_pool_state(&request.token_mint, &pool_address, &pool_state);

        Ok((quote, snapshot))
    }

    /// Fetch pool state from Solana, optionally bypassing the Redis cache.
    async fn fetch_pool_state(
        &self,
        pool_address: &Pubkey,
        bypass_cache: bool,
    ) -> Result<VirtualPool, TradingError> {
        if !bypass_cache {
            if let Some(cached) = self.get_cached_pool_state(pool_address).await? {
                return Ok(cached);
            }
        }

        // Fetch from Solana RPC
        let account_data = self
            .client
            .get_account_data(pool_address)
            .await
            .map_err(|e| TradingError::RpcError(format!("Failed to fetch pool: {e}")))?;

        let pool_state = VirtualPool::from_account_data(&account_data)
            .map_err(|e| TradingError::Internal(format!("Failed to parse pool: {e}")))?;

        // Refresh the cache even for bypassed reads so later hot-path consumers converge.
        self.set_cached_pool_state(pool_address, &pool_state)
            .await?;

        Ok(pool_state)
    }

    /// Get cached pool state from Redis
    async fn get_cached_pool_state(
        &self,
        pool_address: &Pubkey,
    ) -> Result<Option<VirtualPool>, TradingError> {
        let cache_client = match &self.cache_client {
            Some(client) => client,
            None => return Ok(None), // No cache available
        };

        let cache_key = format!("pool_state:{pool_address}");

        match cache_client.get::<Vec<u8>>(&cache_key).await {
            Ok(Some(cached_bytes)) => {
                // Cache stores raw struct bytes (without discriminator)
                match bytemuck::try_from_bytes::<VirtualPool>(&cached_bytes) {
                    Ok(pool_state) => {
                        tracing::debug!(pool = %pool_address, "Pool state cache hit");
                        Ok(Some(*pool_state))
                    }
                    Err(e) => {
                        tracing::warn!(error = ?e, "Failed to deserialize cached pool state");
                        Ok(None)
                    }
                }
            }
            Ok(None) => Ok(None),
            Err(e) => {
                tracing::warn!(error = %e, "Cache read error");
                Ok(None) // Fail open - continue without cache
            }
        }
    }

    /// Set cached pool state in Redis (5 second TTL)
    async fn set_cached_pool_state(
        &self,
        pool_address: &Pubkey,
        pool_state: &VirtualPool,
    ) -> Result<(), TradingError> {
        let cache_client = match &self.cache_client {
            Some(client) => client,
            None => return Ok(()), // No cache available
        };

        let cache_key = format!("pool_state:{pool_address}");
        // Cache stores raw struct bytes (without discriminator)
        let serialized = bytemuck::bytes_of(pool_state).to_vec();

        let ttl = std::time::Duration::from_secs(self.config.pool_cache_ttl_seconds);

        if let Err(e) = cache_client.set(&cache_key, &serialized, ttl).await {
            tracing::warn!(error = %e, "Failed to cache pool state");
            // Don't fail the request if caching fails
        }

        Ok(())
    }

    /// Create a new token with virtual pool (Phase 3)
    ///
    /// This method builds a transaction to create a Token-2022 mint and initialize
    /// a virtual pool for trading. The transaction is partially signed with mint and
    /// pool keypairs, then returned for Privy to sign and submit.
    ///
    /// # Arguments
    ///
    /// * `creator_wallet` - User's wallet address (from Privy)
    /// * `request` - Token creation parameters
    /// * `vanity_keypair` - Pre-generated vanity keypair with "stm" suffix
    ///
    /// # Returns
    ///
    /// Partially signed transaction bytes (base64) ready for Privy signing
    #[instrument(skip(self, vanity_keypair), fields(name = %request.name, symbol = %request.symbol))]
    pub async fn create_token(
        &self,
        creator_wallet: &Pubkey,
        request: &crate::types::CreateTokenRequest,
        vanity_keypair: (Vec<u8>, Vec<u8>), // (public_key, secret_key)
    ) -> Result<(Vec<u8>, String, String), TradingError> {
        info!("Creating token with virtual pool");

        // 1. Create mint keypair from vanity keypair
        // vanity_keypair.1 is the full 64-byte keypair bytes from Keypair::to_bytes()
        // Format: [32-byte secret seed | 32-byte public key]
        // We extract the first 32 bytes (secret seed) to recreate the keypair
        if vanity_keypair.1.len() != 64 {
            return Err(TradingError::Internal(format!(
                "Invalid vanity keypair length: expected 64 bytes, got {}",
                vanity_keypair.1.len()
            )));
        }

        let secret_seed: [u8; 32] = vanity_keypair.1[0..32]
            .try_into()
            .map_err(|_| TradingError::Internal("Failed to extract secret seed".to_string()))?;

        let mint_keypair = solana_sdk::signer::keypair::Keypair::new_from_array(secret_seed);

        let mint_pubkey = mint_keypair.pubkey();
        info!(mint = %mint_pubkey, "Using vanity mint keypair");

        // 2. Derive pool address as PDA (after we have config)
        // Note: This is done later after we have the config address

        // 3. Build initialization parameters
        let params = crate::instructions::InitializePoolParameters {
            name: request.name.clone(),
            symbol: request.symbol.clone(),
            uri: request.uri.clone(),
            ps_base_token_amount: request.ps_base_token_amount,
        };

        // 4. Get config address from environment (supports mainnet/devnet)
        let is_devnet = !self.stream_fun_use_mainnet();
        let config_address_str = crate::program::resolved_stream_fun_config_address(is_devnet);

        let config_pubkey = Pubkey::from_str(&config_address_str)
            .map_err(|e| TradingError::Internal(format!("Invalid config address: {e}")))?;

        info!(config = %config_pubkey, is_devnet = %is_devnet, "Using stream.fun config");

        // 5. Derive pool address as PDA
        let (pool_pubkey, _pool_bump) =
            crate::pda::derive_pool_address(&config_pubkey, &mint_pubkey, &QUOTE_MINT);
        info!(pool = %pool_pubkey, "Derived pool address as PDA");

        // 6. Build the initialize instruction
        let init_instruction = crate::instructions::initialize_virtual_pool_with_token2022(
            &config_pubkey,
            creator_wallet,
            &mint_pubkey,
            &pool_pubkey,
            creator_wallet, // payer is also creator
            params,
        )?;

        // 6a. Build priority fee instructions for token creation
        // Use HIGH priority for token creation to ensure it lands
        let priority_fee = crate::priority_fee::PRIORITY_FEE_HIGH;
        let priority_instructions =
            crate::priority_fee::build_create_token_priority_fee_instructions(priority_fee);

        info!(
            priority_fee_micro_lamports = priority_fee,
            compute_units = crate::priority_fee::CREATE_TOKEN_COMPUTE_UNIT_LIMIT,
            "Adding priority fee instructions for token creation"
        );

        // Combine instructions: priority fees first, then init instruction
        let mut instructions = priority_instructions;
        instructions.push(init_instruction);

        // 7. Get recent blockhash
        let recent_blockhash = self
            .client
            .get_latest_blockhash()
            .await
            .map_err(|e| TradingError::RpcError(format!("Failed to get blockhash: {e}")))?;

        // 8. Build transaction with all instructions
        use solana_sdk::transaction::Transaction;
        let mut transaction = Transaction::new_with_payer(&instructions, Some(creator_wallet));
        transaction.message.recent_blockhash = recent_blockhash;

        // 7. Partial sign with mint keypair only
        // Note: pool is writable but NOT a signer in the instruction, so we don't sign with pool_keypair
        // The user's wallet will sign as creator and payer via Privy
        use solana_sdk::signer::Signer;
        transaction.partial_sign(&[&mint_keypair], recent_blockhash);

        // 8. Serialize transaction
        let transaction_bytes = bincode::serialize(&transaction)
            .map_err(|e| TradingError::Internal(format!("Failed to serialize transaction: {e}")))?;

        info!(
            mint = %mint_pubkey,
            pool = %pool_pubkey,
            tx_size = transaction_bytes.len(),
            "Token creation transaction built and partially signed"
        );

        // Return transaction bytes, mint address, and pool address
        Ok((
            transaction_bytes,
            mint_pubkey.to_string(),
            pool_pubkey.to_string(),
        ))
    }

    /// Create locker for an existing pool/token.
    ///
    /// Returns transaction bytes and derived locker addresses.
    pub async fn create_locker(
        &self,
        creator_wallet: &Pubkey,
        mint_pubkey: &Pubkey,
        pool_pubkey: &Pubkey,
        priority_fee: u64,
    ) -> Result<(Vec<u8>, String, String, String), TradingError> {
        info!("Creating locker for pool {}", pool_pubkey);

        // 1. Resolve config (same logic as create_token)
        let is_devnet = !self.stream_fun_use_mainnet();
        let config_address_str = crate::program::resolved_stream_fun_config_address(is_devnet);

        let config_pubkey = Pubkey::from_str(&config_address_str)
            .map_err(|e| TradingError::Internal(format!("Invalid config address: {e}")))?;

        info!(config = %config_pubkey, is_devnet = %is_devnet, "Using stream.fun config");

        // 2. Build locker instruction
        let locker_ix = crate::instructions::create_locker_instruction(
            &config_pubkey,
            creator_wallet,
            mint_pubkey,
            pool_pubkey,
            creator_wallet, // payer
        )?;

        // Derive locker-related addresses for response
        let (base_locker, _) = crate::instructions::derive_base_locker_pda(pool_pubkey);
        let (escrow, _) = crate::instructions::derive_escrow_pda(&base_locker);
        let escrow_ata = spl_associated_token_account::get_associated_token_address_with_program_id(
            &escrow,
            mint_pubkey,
            &crate::program::TOKEN_2022_PROGRAM_ID,
        );

        // 3. Ensure escrow ATA exists (create instruction is idempotent if ATA absent)
        let create_escrow_ata_ix =
            spl_associated_token_account::instruction::create_associated_token_account(
                creator_wallet,                         // payer
                &escrow,                                // owner
                mint_pubkey,                            // mint
                &crate::program::TOKEN_2022_PROGRAM_ID, // token program
            );

        // 4. Priority fee (use send-tier CU limit)
        let priority_instructions = crate::priority_fee::build_priority_fee_instructions(
            priority_fee,
            crate::priority_fee::SEND_COMPUTE_UNIT_LIMIT,
        );

        // 5. Prepare transaction (unsigned, creator will sign via Privy)
        let mut instructions = priority_instructions;
        instructions.push(create_escrow_ata_ix);
        instructions.push(locker_ix);

        let recent_blockhash = self
            .client
            .get_latest_blockhash()
            .await
            .map_err(|e| TradingError::RpcError(format!("Failed to get blockhash: {e}")))?;

        use solana_sdk::message::Message;
        use solana_sdk::transaction::Transaction;
        let message = Message::new(&instructions, Some(creator_wallet));
        let mut transaction = Transaction::new_unsigned(message);
        transaction.message.recent_blockhash = recent_blockhash;

        let transaction_bytes = bincode::serialize(&transaction)
            .map_err(|e| TradingError::Internal(format!("Failed to serialize transaction: {e}")))?;

        Ok((
            transaction_bytes,
            base_locker.to_string(),
            escrow.to_string(),
            escrow_ata.to_string(),
        ))
    }

    /// Store pool record in database after successful creation
    ///
    /// This should be called after the transaction is confirmed on-chain.
    #[instrument(skip(self))]
    #[allow(clippy::too_many_arguments)]
    pub async fn store_pool_record(
        &self,
        pool_address: &str,
        token_mint: &str,
        creator_address: &str,
        base_vault: &str,
        quote_vault: &str,
        virtual_sol_reserve: i64,
        virtual_token_reserve: i64,
        creation_tx: &str,
    ) -> Result<(), TradingError> {
        use db::VirtualPoolQueries;

        let pool_queries = VirtualPoolQueries::new(self.db_manager.write_pool().clone());

        let params = db::CreateVirtualPoolParams {
            pool_address: pool_address.to_string(),
            token_mint: token_mint.to_string(),
            creator_address: creator_address.to_string(),
            base_vault: base_vault.to_string(),
            quote_vault: quote_vault.to_string(),
            initial_virtual_sol_reserve: virtual_sol_reserve,
            initial_virtual_token_reserve: virtual_token_reserve,
            creation_tx: creation_tx.to_string(),
        };

        match pool_queries.insert_pool_if_missing(params).await {
            Ok(Some(_)) => {
                info!(
                    pool = %pool_address,
                    token = %token_mint,
                    "Pool record stored in database"
                );
            }
            Ok(None) => {
                info!(
                    pool = %pool_address,
                    token = %token_mint,
                    "Pool record already exists in database"
                );
            }
            Err(e) => {
                return Err(TradingError::Internal(
                    format!("Failed to store pool: {e}",),
                ));
            }
        }

        Ok(())
    }

    /// Send a signed transaction (base64 encoded)
    ///
    /// This method is used to broadcast transactions that have been signed externally
    /// (e.g., by Privy server wallet).
    pub async fn send_signed_transaction(
        &self,
        signed_tx_base64: &str,
    ) -> Result<String, TradingError> {
        self.client.send_raw_transaction(signed_tx_base64).await
    }

    pub async fn send_signed_transaction_for_cluster(
        &self,
        signed_tx_base64: &str,
        use_mainnet: bool,
    ) -> Result<String, TradingError> {
        self.cluster_client(use_mainnet)
            .send_raw_transaction(signed_tx_base64)
            .await
    }

    pub async fn broadcast_signed_transaction(
        &self,
        signed_tx_base64: &str,
    ) -> Result<BroadcastResult, TradingError> {
        self.client
            .broadcast_raw_transaction(signed_tx_base64)
            .await
    }

    pub async fn broadcast_signed_transaction_for_cluster(
        &self,
        signed_tx_base64: &str,
        use_mainnet: bool,
    ) -> Result<BroadcastResult, TradingError> {
        self.broadcast_signed_transaction_for_cluster_with_rail_ordering(
            signed_tx_base64,
            use_mainnet,
            None,
        )
        .await
    }

    pub async fn broadcast_signed_transaction_for_cluster_with_rail_ordering(
        &self,
        signed_tx_base64: &str,
        use_mainnet: bool,
        rail_ordering: Option<BroadcastRailOrdering>,
    ) -> Result<BroadcastResult, TradingError> {
        self.cluster_client(use_mainnet)
            .broadcast_raw_transaction_with_ordering(signed_tx_base64, rail_ordering)
            .await
    }

    pub async fn simulate_signed_transaction(
        &self,
        signed_tx_base64: &str,
    ) -> Result<(), TradingError> {
        self.client.simulate_raw_transaction(signed_tx_base64).await
    }

    pub async fn simulate_signed_transaction_for_cluster(
        &self,
        signed_tx_base64: &str,
        use_mainnet: bool,
    ) -> Result<(), TradingError> {
        self.cluster_client(use_mainnet)
            .simulate_raw_transaction(signed_tx_base64)
            .await
    }

    /// Confirm a transaction signature with timeout
    ///
    /// Polls the RPC for transaction status until confirmed or timeout.
    /// Returns Ok(true) if confirmed, Err on failure or timeout.
    pub async fn confirm_transaction(
        &self,
        signature: &str,
        timeout_secs: u64,
    ) -> Result<bool, TradingError> {
        match self
            .client
            .confirm_transaction(signature, timeout_secs)
            .await
        {
            Ok(true) => Ok(true),
            Ok(false) => {
                let alternate_client = if self.default_is_devnet {
                    self.mainnet_client.as_ref()
                } else {
                    self.devnet_client.as_ref()
                };
                alternate_client
                    .confirm_transaction(signature, timeout_secs)
                    .await
            }
            Err(primary_error) => {
                let alternate_client = if self.default_is_devnet {
                    self.mainnet_client.as_ref()
                } else {
                    self.devnet_client.as_ref()
                };
                alternate_client
                    .confirm_transaction(signature, timeout_secs)
                    .await
                    .map_err(|alternate_error| {
                        TradingError::RpcError(format!(
                            "Failed to confirm transaction on both clusters: primary={primary_error}, alternate={alternate_error}"
                        ))
                    })
            }
        }
    }

    pub async fn confirm_transaction_observed(
        &self,
        signature: &str,
        timeout_secs: u64,
    ) -> Result<ConfirmationObservation, TradingError> {
        match self
            .client
            .confirm_transaction_observed(signature, timeout_secs)
            .await
        {
            Ok(observation) => Ok(observation),
            Err(primary_error) => {
                let alternate_client = if self.default_is_devnet {
                    self.mainnet_client.as_ref()
                } else {
                    self.devnet_client.as_ref()
                };
                alternate_client
                    .confirm_transaction_observed(signature, timeout_secs)
                    .await
                    .map_err(|alternate_error| {
                        TradingError::RpcError(format!(
                            "Failed to observe confirmation on both clusters: primary={primary_error}, alternate={alternate_error}"
                        ))
                    })
            }
        }
    }

    /// Get statuses for a batch of transaction signatures.
    pub async fn get_signature_statuses(
        &self,
        signatures: &[String],
    ) -> Result<Vec<Option<solana_transaction_status::TransactionStatus>>, TradingError> {
        let primary = self.client.get_signature_statuses(signatures).await?;
        let alternate = if self.default_is_devnet {
            self.mainnet_client
                .get_signature_statuses(signatures)
                .await?
        } else {
            self.devnet_client
                .get_signature_statuses(signatures)
                .await?
        };

        Ok(primary
            .into_iter()
            .zip(alternate.into_iter())
            .map(|(left, right)| left.or(right))
            .collect())
    }

    pub async fn get_transaction_with_config(
        &self,
        signature: &str,
    ) -> Result<solana_transaction_status::EncodedConfirmedTransactionWithStatusMeta, TradingError>
    {
        match self.client.get_transaction_with_config(signature).await {
            Ok(transaction) => Ok(transaction),
            Err(primary_error) => {
                let alternate_client = if self.default_is_devnet {
                    self.mainnet_client.as_ref()
                } else {
                    self.devnet_client.as_ref()
                };
                alternate_client
                    .get_transaction_with_config(signature)
                    .await
                    .map_err(|alternate_error| {
                        TradingError::RpcError(format!(
                            "Failed to fetch transaction on both clusters: primary={primary_error}, alternate={alternate_error}"
                        ))
                    })
            }
        }
    }

    /// Get the configured commitment level.
    pub fn commitment(&self) -> CommitmentConfig {
        self.client.commitment()
    }

    /// Fetch actual on-chain output amount from transaction meta.
    ///
    /// Returns `Ok(Some(amount_out))` if derived, `Ok(None)` if unavailable.
    #[instrument(skip(self), fields(signature = %signature, trade_type = %trade_type))]
    pub async fn get_actual_amount_out(
        &self,
        signature: &str,
        wallet_address: &str,
        token_mint: &str,
        trade_type: &str,
    ) -> Result<Option<u64>, TradingError> {
        let tx = match self.get_transaction_with_config(signature).await {
            Ok(tx) => tx,
            Err(e) => {
                warn!(error = %e, "Failed to fetch transaction for actual amount");
                return Ok(None);
            }
        };

        let meta = match tx.transaction.meta.as_ref() {
            Some(meta) => meta,
            None => return Ok(None),
        };

        let account_keys = match extract_account_keys(&tx) {
            Some(keys) => keys,
            None => return Ok(None),
        };

        let trade_type = trade_type.to_lowercase();
        if trade_type == "buy" {
            if let Some(token_delta) =
                token_balance_delta(meta, &account_keys, wallet_address, token_mint)
            {
                if token_delta > 0 {
                    return Ok(Some(token_delta as u64));
                }
            }
            tracing::debug!(
                wallet_address = %wallet_address,
                token_mint = %token_mint,
                account_key_count = account_keys.len(),
                "Unable to derive actual buy output from transaction balances"
            );
            return Ok(None);
        }

        if trade_type == "sell" {
            if let Some(sol_delta) = sol_balance_delta(meta, &account_keys, wallet_address) {
                if let Some(gross_proceeds) = gross_sol_received_with_fee(sol_delta, meta.fee) {
                    return Ok(Some(gross_proceeds));
                }
            }
            return Ok(None);
        }

        Ok(None)
    }

    // ============================================================================
    // Phase 4: Buy/Sell Trading
    // ============================================================================

    /// System program ID
    fn system_program_id() -> Pubkey {
        // "11111111111111111111111111111111"
        Pubkey::new_from_array([
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ])
    }

    /// Build a system transfer instruction
    fn build_system_transfer(from: &Pubkey, to: &Pubkey, lamports: u64) -> Instruction {
        // System program transfer instruction format:
        // - 4 bytes: instruction discriminator (2 = Transfer)
        // - 8 bytes: lamports (u64 LE)
        let mut data = vec![0u8; 4 + 8];
        data[..4].copy_from_slice(&2u32.to_le_bytes()); // Transfer discriminator
        data[4..12].copy_from_slice(&lamports.to_le_bytes());

        Instruction {
            program_id: Self::system_program_id(),
            accounts: vec![
                AccountMeta::new(*from, true), // from (signer, writable)
                AccountMeta::new(*to, false),  // to (writable)
            ],
            data,
        }
    }

    /// Build a sync_native instruction for SPL Token.
    ///
    /// This syncs the wrapped SOL balance after transferring SOL to a WSOL ATA.
    /// Instruction discriminant: 17 (SyncNative)
    fn build_sync_native(token_program: &Pubkey, account: &Pubkey) -> Instruction {
        Instruction {
            program_id: *token_program,
            accounts: vec![AccountMeta::new(*account, false)],
            data: vec![17], // SyncNative discriminant
        }
    }

    /// Build a close_account instruction for SPL Token.
    ///
    /// This closes a token account and transfers remaining lamports to the destination.
    /// Instruction discriminant: 9 (CloseAccount)
    fn build_close_account(
        token_program: &Pubkey,
        account: &Pubkey,
        destination: &Pubkey,
        owner: &Pubkey,
    ) -> Instruction {
        Instruction {
            program_id: *token_program,
            accounts: vec![
                AccountMeta::new(*account, false),       // Account to close
                AccountMeta::new(*destination, false),   // Destination for lamports
                AccountMeta::new_readonly(*owner, true), // Owner (signer)
            ],
            data: vec![9], // CloseAccount discriminant
        }
    }

    /// Build a buy transaction (SOL -> Tokens)
    ///
    /// This builds a transaction for buying tokens with SOL. The transaction
    /// includes ATA creation if needed, SOL wrapping, and the swap instruction.
    ///
    /// # Arguments
    /// * `server_wallet` - The server wallet address that will sign and pay
    /// * `request` - Buy request with token mint, amount, and slippage
    ///
    /// # Returns
    /// * Transaction bytes (base64 encoded) ready for signing
    /// * Expected output amount (tokens)
    /// * Price impact in basis points
    #[instrument(skip(self), fields(token_mint = %request.token_mint, amount_sol = request.amount_sol))]
    pub async fn build_buy_transaction(
        &self,
        server_wallet: &Pubkey,
        request: &BuyRequest,
    ) -> Result<(String, u64, u32, f64), TradingError> {
        self.build_buy_transaction_with_snapshot(server_wallet, request, None)
            .await
    }

    pub async fn build_buy_transaction_with_snapshot(
        &self,
        server_wallet: &Pubkey,
        request: &BuyRequest,
        pool_snapshot: Option<&ValidatedPoolSnapshot>,
    ) -> Result<(String, u64, u32, f64), TradingError> {
        self.build_buy_transaction_with_snapshot_and_cache(
            server_wallet,
            request,
            pool_snapshot,
            None,
        )
        .await
    }

    pub async fn build_buy_transaction_with_snapshot_and_cache(
        &self,
        server_wallet: &Pubkey,
        request: &BuyRequest,
        pool_snapshot: Option<&ValidatedPoolSnapshot>,
        prepared_cache: Option<&PreparedStmBuildCache>,
    ) -> Result<(String, u64, u32, f64), TradingError> {
        info!("Building buy transaction");

        // 1. Validate request
        request.validate().map_err(TradingError::InvalidRequest)?;

        if request.amount_sol < MIN_TRADE_SOL {
            return Err(TradingError::InvalidAmount(format!(
                "Minimum trade is {} lamports (0.001 SOL), got {}",
                MIN_TRADE_SOL, request.amount_sol
            )));
        }

        // 2. Check SOL balance before building transaction
        // This prevents waiting 30 seconds for a timeout when the wallet has insufficient funds
        let provisional_fee_plan = self.stream_fun_execution_fee_plan(request.priority_fee);
        // Base transaction fee (signature fee) is 5000 lamports
        // Add buffer for potential ATA creation (rent ~0.002 SOL = 2_039_280 lamports)
        let base_fee: u64 = 5_000;
        let ata_rent_buffer: u64 = 2_100_000; // ~0.0021 SOL for ATA creation
        let required_balance = request
            .amount_sol
            .saturating_add(provisional_fee_plan.estimated_total_lamports)
            .saturating_add(base_fee)
            .saturating_add(ata_rent_buffer);

        let (pool_address, pool_state) = self
            .resolve_validated_pool_state(&request.token_mint, pool_snapshot)
            .await?;

        let token_mint = Pubkey::from_str(&request.token_mint)
            .map_err(|_| TradingError::InvalidRequest("Invalid token mint".into()))?;
        let token_ata = get_token_ata_address(server_wallet, &token_mint);
        let wsol_ata = get_wsol_ata_address(server_wallet);
        let (user_token_account, _) =
            crate::pda::derive_user_token_account_pda(server_wallet, &token_mint);
        let accounts_to_probe = [token_ata, wsol_ata, user_token_account];
        let cached_readiness = prepared_cache.and_then(|cache| {
            validate_prepared_stm_cache(
                cache,
                server_wallet,
                &request.token_mint,
                TradeSide::Buy,
                &accounts_to_probe,
            )
        });

        let current_balance = if let Some(cache) = cached_readiness.as_ref() {
            cache.sol_balance.unwrap_or_default()
        } else {
            self.stream_fun_client()
                .get_sol_balance(server_wallet)
                .await?
        };

        if current_balance < required_balance {
            let shortfall = required_balance.saturating_sub(current_balance);
            return Err(TradingError::InsufficientBalance(format!(
                "Insufficient SOL balance. Required: {} lamports ({:.6} SOL), Available: {} lamports ({:.6} SOL). Shortfall: {} lamports ({:.6} SOL)",
                required_balance,
                required_balance as f64 / 1_000_000_000.0,
                current_balance,
                current_balance as f64 / 1_000_000_000.0,
                shortfall,
                shortfall as f64 / 1_000_000_000.0
            )));
        }

        debug!(
            current_balance,
            required_balance,
            amount_sol = request.amount_sol,
            priority_cost = provisional_fee_plan.estimated_total_lamports,
            "SOL balance check passed"
        );

        debug!(pool = %pool_address, "Found validated pool for token");

        // 4. Calculate expected output and validate slippage
        let expected_output = pool_state
            .calculate_output_amount(request.amount_sol, true) // true = buy
            .map_err(|e| TradingError::Internal(format!("AMM calculation error: {e}")))?;

        if expected_output < request.minimum_tokens_out {
            return Err(TradingError::SlippageExceeded(format!(
                "Expected {} tokens but minimum is {}",
                expected_output, request.minimum_tokens_out
            )));
        }

        let price_impact = pool_state.calculate_price_impact(request.amount_sol, true);
        // Quote/build price is a pre-trade UX estimate. Confirmed chart state uses
        // the confirmed post-trade market price from the backend read model path.
        let price = pool_state.get_ui_price();

        debug!(
            expected_output,
            price_impact, price, "Quote calculated for buy"
        );

        // 5. Probe all account prerequisites in one batched RPC round-trip.
        let (account_exists, recent_blockhash_context) =
            if let Some(cache) = cached_readiness.as_ref() {
                (
                    cache.account_exists.clone(),
                    cached_or_latest_blockhash_context(self.stream_fun_client(), cache).await?,
                )
            } else {
                tokio::try_join!(
                    self.stream_fun_client().accounts_exist(&accounts_to_probe),
                    self.stream_fun_client().get_latest_blockhash_context(),
                )?
            };
        let recent_blockhash = recent_blockhash_context.blockhash;

        let token_ata_exists = account_exists.first().copied().unwrap_or(false);
        let wsol_ata_exists = account_exists.get(1).copied().unwrap_or(false);
        let user_token_account_exists = account_exists.get(2).copied().unwrap_or(false);

        let mut core_instructions = Vec::new();

        if !token_ata_exists {
            debug!("Adding token ATA creation instruction");
            core_instructions.push(build_create_ata_idempotent_instruction(
                server_wallet,
                &token_ata,
                server_wallet,
                &token_mint,
                &TOKEN_2022_PROGRAM_ID,
            ));
        }

        // 5c. Check/create WSOL ATA if needed
        if !wsol_ata_exists {
            debug!("Adding WSOL ATA creation instruction");
            core_instructions.push(build_create_ata_idempotent_instruction(
                server_wallet,
                &wsol_ata,
                server_wallet,
                &QUOTE_MINT,
                &SPL_TOKEN_PROGRAM_ID,
            ));
        }

        // 5d. Transfer SOL to WSOL ATA and sync
        core_instructions.push(Self::build_system_transfer(
            server_wallet,
            &wsol_ata,
            request.amount_sol,
        ));
        core_instructions.push(Self::build_sync_native(&SPL_TOKEN_PROGRAM_ID, &wsol_ata));

        // 5e. Check/create user token account if needed
        if !user_token_account_exists {
            debug!("Adding user token account initialization instruction");
            let init_user_token_ix =
                build_initialize_user_token_account_instruction(server_wallet, &token_mint)?;
            core_instructions.push(init_user_token_ix);
        }

        // 5f. Build swap instruction
        // Use the config from the pool state (not a hardcoded default)
        let config_pubkey = pool_state.config;

        let swap_ix = build_swap_instruction_with_derived_vaults(
            &config_pubkey,
            &pool_address,
            server_wallet,
            &token_mint,
            &token_ata,
            &wsol_ata,
            TradeDirection::QuoteToBase, // Buy: SOL (quote) -> Token (base)
            SwapParameters {
                amount_in: request.amount_sol,
                minimum_amount_out: request.minimum_tokens_out,
            },
        )?;
        core_instructions.push(swap_ix);

        let writable_accounts = collect_writable_accounts(&core_instructions);
        let fee_plan = self
            .stream_fun_execution_fee_plan_for_writable_accounts(
                request.priority_fee,
                &writable_accounts,
            )
            .await;
        let required_balance = request
            .amount_sol
            .saturating_add(fee_plan.estimated_total_lamports)
            .saturating_add(base_fee)
            .saturating_add(ata_rent_buffer);
        if current_balance < required_balance {
            let shortfall = required_balance.saturating_sub(current_balance);
            return Err(TradingError::InsufficientBalance(format!(
                "Insufficient SOL balance. Required: {} lamports ({:.6} SOL), Available: {} lamports ({:.6} SOL). Shortfall: {} lamports ({:.6} SOL)",
                required_balance,
                required_balance as f64 / 1_000_000_000.0,
                current_balance,
                current_balance as f64 / 1_000_000_000.0,
                shortfall,
                shortfall as f64 / 1_000_000_000.0
            )));
        }

        let mut instructions =
            build_swap_priority_fee_instructions(fee_plan.compute_unit_price_micro_lamports);
        if let Some(jito_tip_ix) =
            configured_jito_tip_instruction(server_wallet, fee_plan.jito_tip_lamports)
        {
            instructions.push(jito_tip_ix);
        }
        instructions.extend(core_instructions);

        // 6. Build transaction
        let message = Message::new(&instructions, Some(server_wallet));
        let mut transaction = Transaction::new_unsigned(message);
        transaction.message.recent_blockhash = recent_blockhash;

        // 7. Serialize to base64
        let tx_bytes = bincode::serialize(&transaction)
            .map_err(|e| TradingError::Internal(format!("Failed to serialize transaction: {e}")))?;
        let tx_base64 = BASE64.encode(&tx_bytes);

        info!(
            token_mint = %request.token_mint,
            amount_sol = request.amount_sol,
            expected_output,
            price_impact,
            "Buy transaction built successfully"
        );

        Ok((tx_base64, expected_output, price_impact, price))
    }

    /// Build a sell transaction (Tokens -> SOL)
    ///
    /// This builds a transaction for selling tokens for SOL. The transaction
    /// includes ATA creation if needed and the swap instruction.
    ///
    /// # Arguments
    /// * `server_wallet` - The server wallet address that will sign and pay
    /// * `request` - Sell request with token mint, amount, and slippage
    ///
    /// # Returns
    /// * Transaction bytes (base64 encoded) ready for signing
    /// * Expected output amount (lamports)
    /// * Price impact in basis points
    #[instrument(skip(self), fields(token_mint = %request.token_mint, amount_tokens = request.amount_tokens))]
    pub async fn build_sell_transaction(
        &self,
        server_wallet: &Pubkey,
        request: &SellRequest,
    ) -> Result<(String, u64, u32, f64), TradingError> {
        self.build_sell_transaction_with_snapshot(server_wallet, request, None)
            .await
    }

    pub async fn build_sell_transaction_with_snapshot(
        &self,
        server_wallet: &Pubkey,
        request: &SellRequest,
        pool_snapshot: Option<&ValidatedPoolSnapshot>,
    ) -> Result<(String, u64, u32, f64), TradingError> {
        self.build_sell_transaction_with_snapshot_and_cache(
            server_wallet,
            request,
            pool_snapshot,
            None,
        )
        .await
    }

    pub async fn build_sell_transaction_with_snapshot_and_cache(
        &self,
        server_wallet: &Pubkey,
        request: &SellRequest,
        pool_snapshot: Option<&ValidatedPoolSnapshot>,
        prepared_cache: Option<&PreparedStmBuildCache>,
    ) -> Result<(String, u64, u32, f64), TradingError> {
        info!("Building sell transaction");

        // 1. Validate request
        request.validate().map_err(TradingError::InvalidRequest)?;

        // 2. Check token balance before building transaction
        // This prevents waiting 30 seconds for a timeout when the wallet has insufficient tokens
        let token_mint = Pubkey::from_str(&request.token_mint)
            .map_err(|_| TradingError::InvalidRequest("Invalid token mint".into()))?;
        let token_ata = get_token_ata_address(server_wallet, &token_mint);

        let (pool_address, pool_state) = self
            .resolve_validated_pool_state(&request.token_mint, pool_snapshot)
            .await?;
        let wsol_ata = get_wsol_ata_address(server_wallet);
        let (user_token_account, _) =
            crate::pda::derive_user_token_account_pda(server_wallet, &token_mint);
        let accounts_to_probe = [wsol_ata, user_token_account];
        let cached_readiness = prepared_cache.and_then(|cache| {
            validate_prepared_stm_cache(
                cache,
                server_wallet,
                &request.token_mint,
                TradeSide::Sell,
                &accounts_to_probe,
            )
        });
        let current_token_balance = if let Some(cache) = cached_readiness.as_ref() {
            cache.token_balance.unwrap_or_default()
        } else {
            match self.stream_fun_client().get_token_balance(&token_ata).await {
                Ok(balance) => balance,
                Err(TradingError::RpcError(e)) if e.contains("could not find account") => 0,
                Err(e) => return Err(e),
            }
        };

        if current_token_balance < request.amount_tokens {
            let shortfall = request.amount_tokens.saturating_sub(current_token_balance);
            return Err(TradingError::InsufficientBalance(format!(
                "Insufficient token balance. Required: {} tokens, Available: {} tokens. Shortfall: {} tokens",
                request.amount_tokens,
                current_token_balance,
                shortfall
            )));
        }

        debug!(
            current_token_balance,
            required_tokens = request.amount_tokens,
            "Token balance check passed"
        );

        debug!(pool = %pool_address, "Found validated pool for token");

        // 4. Calculate expected output and validate slippage
        let expected_output = pool_state
            .calculate_output_amount(request.amount_tokens, false) // false = sell
            .map_err(|e| TradingError::Internal(format!("AMM calculation error: {e}")))?;

        if expected_output < request.minimum_sol_out {
            return Err(TradingError::SlippageExceeded(format!(
                "Expected {} lamports but minimum is {}",
                expected_output, request.minimum_sol_out
            )));
        }

        let price_impact = pool_state.calculate_price_impact(request.amount_tokens, false);
        // Quote/build price is a pre-trade UX estimate. Confirmed chart state uses
        // the confirmed post-trade market price from the backend read model path.
        let price = pool_state.get_ui_price();

        debug!(
            expected_output,
            price_impact, price, "Quote calculated for sell"
        );

        // 5. Probe all account prerequisites in one batched RPC round-trip.
        let (account_exists, recent_blockhash_context) =
            if let Some(cache) = cached_readiness.as_ref() {
                (
                    cache.account_exists.clone(),
                    cached_or_latest_blockhash_context(self.stream_fun_client(), cache).await?,
                )
            } else {
                tokio::try_join!(
                    self.stream_fun_client().accounts_exist(&accounts_to_probe),
                    self.stream_fun_client().get_latest_blockhash_context(),
                )?
            };
        let recent_blockhash = recent_blockhash_context.blockhash;

        let wsol_ata_exists = account_exists.first().copied().unwrap_or(false);
        let user_token_account_exists = account_exists.get(1).copied().unwrap_or(false);

        let mut core_instructions = Vec::new();

        if !wsol_ata_exists {
            debug!("Adding WSOL ATA creation instruction");
            core_instructions.push(build_create_ata_idempotent_instruction(
                server_wallet,
                &wsol_ata,
                server_wallet,
                &QUOTE_MINT,
                &SPL_TOKEN_PROGRAM_ID,
            ));
        }

        // 5c. Check/create user token account if needed
        if !user_token_account_exists {
            debug!("Adding user token account initialization instruction");
            let init_user_token_ix =
                build_initialize_user_token_account_instruction(server_wallet, &token_mint)?;
            core_instructions.push(init_user_token_ix);
        }

        // 5d. Build swap instruction
        // Use the config from the pool state (not a hardcoded default)
        let config_pubkey = pool_state.config;
        // token_ata was already derived during balance check above

        let swap_ix = build_swap_instruction_with_derived_vaults(
            &config_pubkey,
            &pool_address,
            server_wallet,
            &token_mint,
            &token_ata,
            &wsol_ata,
            TradeDirection::BaseToQuote, // Sell: Token (base) -> SOL (quote)
            SwapParameters {
                amount_in: request.amount_tokens,
                minimum_amount_out: request.minimum_sol_out,
            },
        )?;
        core_instructions.push(swap_ix);

        // 5d. Close WSOL ATA to unwrap SOL back to wallet
        // Note: This converts WSOL back to native SOL
        core_instructions.push(Self::build_close_account(
            &SPL_TOKEN_PROGRAM_ID,
            &wsol_ata,
            server_wallet, // destination for rent + SOL
            server_wallet, // owner
        ));

        let writable_accounts = collect_writable_accounts(&core_instructions);
        let fee_plan = self
            .stream_fun_execution_fee_plan_for_writable_accounts(
                request.priority_fee,
                &writable_accounts,
            )
            .await;
        let mut instructions =
            build_swap_priority_fee_instructions(fee_plan.compute_unit_price_micro_lamports);
        if let Some(jito_tip_ix) =
            configured_jito_tip_instruction(server_wallet, fee_plan.jito_tip_lamports)
        {
            instructions.push(jito_tip_ix);
        }
        instructions.extend(core_instructions);

        // 6. Build transaction
        let message = Message::new(&instructions, Some(server_wallet));
        let mut transaction = Transaction::new_unsigned(message);
        transaction.message.recent_blockhash = recent_blockhash;

        // 7. Serialize to base64
        let tx_bytes = bincode::serialize(&transaction)
            .map_err(|e| TradingError::Internal(format!("Failed to serialize transaction: {e}")))?;
        let tx_base64 = BASE64.encode(&tx_bytes);

        info!(
            token_mint = %request.token_mint,
            amount_tokens = request.amount_tokens,
            expected_output,
            price_impact,
            "Sell transaction built successfully"
        );

        Ok((tx_base64, expected_output, price_impact, price))
    }

    /// Check if running on devnet
    pub fn is_devnet(&self) -> bool {
        self.default_is_devnet
    }

    pub async fn prepare_buy_execution_cache_with_snapshot(
        &self,
        server_wallet: &Pubkey,
        request: &BuyRequest,
        pool_snapshot: Option<&ValidatedPoolSnapshot>,
        max_age_ms: u64,
    ) -> Result<PreparedStmBuildCache, TradingError> {
        request.validate().map_err(TradingError::InvalidRequest)?;
        let token_mint = Pubkey::from_str(&request.token_mint)
            .map_err(|_| TradingError::InvalidRequest("Invalid token mint".into()))?;
        let token_ata = get_token_ata_address(server_wallet, &token_mint);
        let wsol_ata = get_wsol_ata_address(server_wallet);
        let (user_token_account, _) =
            crate::pda::derive_user_token_account_pda(server_wallet, &token_mint);
        let accounts_to_probe = [token_ata, wsol_ata, user_token_account];
        let _ = self
            .resolve_validated_pool_state(&request.token_mint, pool_snapshot)
            .await?;
        let (blockhash_warm, probes) = tokio::join!(
            self.stream_fun_client().get_latest_blockhash_context(),
            async {
                tokio::try_join!(
                    self.stream_fun_client().get_sol_balance(server_wallet),
                    self.stream_fun_client().accounts_exist(&accounts_to_probe),
                )
            }
        );
        let blockhash_context = blockhash_warm.ok();
        let (sol_balance, account_exists) = probes?;
        Ok(PreparedStmBuildCache {
            wallet_address: server_wallet.to_string(),
            token_mint: request.token_mint.clone(),
            side: "buy".to_string(),
            sol_balance: Some(sol_balance),
            token_balance: None,
            account_addresses: accounts_to_probe.iter().map(ToString::to_string).collect(),
            account_exists,
            recent_blockhash: blockhash_context.map(|value| value.blockhash.to_string()),
            last_valid_block_height: blockhash_context.map(|value| value.last_valid_block_height),
            blockhash_fetched_at_ms: blockhash_context.map(|value| value.fetched_at_ms),
            prepared_at_ms: chrono::Utc::now().timestamp_millis(),
            expires_at_ms: chrono::Utc::now()
                .timestamp_millis()
                .saturating_add(max_age_ms.max(250) as i64),
        })
    }

    pub async fn prepare_sell_execution_cache_with_snapshot(
        &self,
        server_wallet: &Pubkey,
        request: &SellRequest,
        pool_snapshot: Option<&ValidatedPoolSnapshot>,
        max_age_ms: u64,
    ) -> Result<PreparedStmBuildCache, TradingError> {
        request.validate().map_err(TradingError::InvalidRequest)?;
        let token_mint = Pubkey::from_str(&request.token_mint)
            .map_err(|_| TradingError::InvalidRequest("Invalid token mint".into()))?;
        let token_ata = get_token_ata_address(server_wallet, &token_mint);
        let wsol_ata = get_wsol_ata_address(server_wallet);
        let (user_token_account, _) =
            crate::pda::derive_user_token_account_pda(server_wallet, &token_mint);
        let accounts_to_probe = [wsol_ata, user_token_account];
        let _ = self
            .resolve_validated_pool_state(&request.token_mint, pool_snapshot)
            .await?;
        let (blockhash_warm, probes) = tokio::join!(
            self.stream_fun_client().get_latest_blockhash_context(),
            async {
                tokio::try_join!(
                    async {
                        match self.stream_fun_client().get_token_balance(&token_ata).await {
                            Ok(balance) => Ok(balance),
                            Err(TradingError::RpcError(e))
                                if e.contains("could not find account") =>
                            {
                                Ok(0)
                            }
                            Err(e) => Err(e),
                        }
                    },
                    self.stream_fun_client().accounts_exist(&accounts_to_probe),
                )
            }
        );
        let blockhash_context = blockhash_warm.ok();
        let (token_balance, account_exists) = probes?;
        Ok(PreparedStmBuildCache {
            wallet_address: server_wallet.to_string(),
            token_mint: request.token_mint.clone(),
            side: "sell".to_string(),
            sol_balance: None,
            token_balance: Some(token_balance),
            account_addresses: accounts_to_probe.iter().map(ToString::to_string).collect(),
            account_exists,
            recent_blockhash: blockhash_context.map(|value| value.blockhash.to_string()),
            last_valid_block_height: blockhash_context.map(|value| value.last_valid_block_height),
            blockhash_fetched_at_ms: blockhash_context.map(|value| value.fetched_at_ms),
            prepared_at_ms: chrono::Utc::now().timestamp_millis(),
            expires_at_ms: chrono::Utc::now()
                .timestamp_millis()
                .saturating_add(max_age_ms.max(250) as i64),
        })
    }

    // ============================================================================
    // Token Send Functionality
    // ============================================================================

    /// Base transaction fee in lamports (signature fee)
    const BASE_TX_FEE: u64 = 5_000;

    /// Standard SPL Token account size in bytes
    const SPL_TOKEN_ACCOUNT_SIZE: usize = 165;

    /// Token-2022 account size with common extensions (conservative estimate)
    /// This includes space for potential extensions like TransferFee, ConfidentialTransfer, etc.
    const TOKEN_2022_ACCOUNT_SIZE_ESTIMATE: usize = 400;

    /// Get the rent-exempt minimum for a token account
    ///
    /// Queries the actual rent from the RPC to handle:
    /// - Different token programs (SPL vs Token-2022)
    /// - Potential rent changes over time
    /// - Token-2022 accounts with extensions that require more space
    async fn get_ata_rent(&self, token_program: &Pubkey) -> Result<u64, TradingError> {
        let account_size = if *token_program == TOKEN_2022_PROGRAM_ID {
            // Token-2022 accounts can have extensions, use conservative estimate
            Self::TOKEN_2022_ACCOUNT_SIZE_ESTIMATE
        } else {
            // Standard SPL Token account
            Self::SPL_TOKEN_ACCOUNT_SIZE
        };

        self.client
            .get_minimum_balance_for_rent_exemption(account_size)
            .await
    }

    /// Detect which token program a mint uses (SPL Token or Token-2022)
    ///
    /// Queries the mint account and checks its owner program.
    #[instrument(skip(self), fields(mint = %mint))]
    async fn detect_token_program(&self, mint: &Pubkey) -> Result<Pubkey, TradingError> {
        debug!("Detecting token program for mint");

        let owner = self.client.get_account_owner(mint).await?;

        if owner == TOKEN_2022_PROGRAM_ID {
            debug!("Mint uses Token-2022 program");
            Ok(TOKEN_2022_PROGRAM_ID)
        } else if owner == SPL_TOKEN_PROGRAM_ID {
            debug!("Mint uses SPL Token program");
            Ok(SPL_TOKEN_PROGRAM_ID)
        } else {
            Err(TradingError::InvalidRequest(format!(
                "Unsupported token program: {owner}. Expected SPL Token or Token-2022.",
            )))
        }
    }

    /// Get ATA address for the appropriate token program
    fn get_ata_for_program(wallet: &Pubkey, mint: &Pubkey, token_program: &Pubkey) -> Pubkey {
        if *token_program == TOKEN_2022_PROGRAM_ID {
            crate::pda::derive_associated_token_address(wallet, mint)
        } else {
            crate::pda::derive_associated_token_address_spl(wallet, mint)
        }
    }

    /// Build idempotent ATA creation instruction for the appropriate token program
    fn build_create_ata_idempotent(
        payer: &Pubkey,
        owner: &Pubkey,
        mint: &Pubkey,
        token_program: &Pubkey,
    ) -> Instruction {
        let ata = Self::get_ata_for_program(owner, mint, token_program);

        // Associated Token Program ID
        let associated_token_program =
            solana_sdk::pubkey!("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL");

        // System Program ID
        let system_program = solana_sdk::pubkey!("11111111111111111111111111111111");

        // CreateIdempotent instruction (discriminant = 1)
        Instruction {
            program_id: associated_token_program,
            accounts: vec![
                AccountMeta::new(*payer, true),           // Payer (signer, writable)
                AccountMeta::new(ata, false),             // ATA (writable)
                AccountMeta::new_readonly(*owner, false), // Owner
                AccountMeta::new_readonly(*mint, false),  // Mint
                AccountMeta::new_readonly(system_program, false), // System Program
                AccountMeta::new_readonly(*token_program, false), // Token Program
            ],
            data: vec![1], // CreateIdempotent discriminant
        }
    }

    /// Build a token transfer instruction for SPL Token or Token-2022
    fn build_transfer_instruction(
        token_program: &Pubkey,
        source: &Pubkey,
        destination: &Pubkey,
        authority: &Pubkey,
        amount: u64,
    ) -> Instruction {
        // SPL Token Transfer instruction (discriminant = 3)
        // Format: [3, amount (8 bytes LE)]
        let mut data = vec![3u8]; // Transfer discriminant
        data.extend_from_slice(&amount.to_le_bytes());

        Instruction {
            program_id: *token_program,
            accounts: vec![
                AccountMeta::new(*source, false),            // Source (writable)
                AccountMeta::new(*destination, false),       // Destination (writable)
                AccountMeta::new_readonly(*authority, true), // Authority (signer)
            ],
            data,
        }
    }

    /// Build a token send transaction
    ///
    /// This builds a transaction for sending tokens from the server wallet to a recipient.
    /// The transaction includes ATA creation for the recipient if needed.
    ///
    /// # Arguments
    /// * `server_wallet` - The server wallet address that will sign and pay
    /// * `request` - Send request with token mint, amount, and recipient
    ///
    /// # Returns
    /// * Transaction bytes (base64 encoded) ready for signing
    /// * Boolean indicating if recipient ATA needs creation
    #[instrument(skip(self), fields(token_mint = %request.token_mint, recipient = %request.recipient))]
    pub async fn build_send_transaction(
        &self,
        server_wallet: &Pubkey,
        request: &SendTokenRequest,
    ) -> Result<(String, bool), TradingError> {
        info!("Building send transaction");

        // 1. Validate request
        request.validate().map_err(TradingError::InvalidRequest)?;

        let token_mint = Pubkey::from_str(&request.token_mint)
            .map_err(|_| TradingError::InvalidRequest("Invalid token mint".into()))?;
        let recipient = Pubkey::from_str(&request.recipient)
            .map_err(|_| TradingError::InvalidRequest("Invalid recipient address".into()))?;
        let amount: u64 = request
            .amount
            .parse()
            .map_err(|_| TradingError::InvalidAmount("Invalid amount format".into()))?;

        // 2. Validate not self-transfer
        if server_wallet == &recipient {
            return Err(TradingError::InvalidRequest(
                "Cannot send tokens to yourself".to_string(),
            ));
        }

        // 3. Detect token program (SPL vs Token-2022)
        let token_program = self.detect_token_program(&token_mint).await?;
        debug!(token_program = %token_program, "Detected token program");

        // 4. Get sender and recipient ATA addresses
        let sender_ata = Self::get_ata_for_program(server_wallet, &token_mint, &token_program);
        let recipient_ata = Self::get_ata_for_program(&recipient, &token_mint, &token_program);

        // 5. Check sender's token balance
        let current_balance = match self.client.get_token_balance(&sender_ata).await {
            Ok(balance) => balance,
            Err(TradingError::RpcError(e)) if e.contains("could not find account") => 0,
            Err(e) => return Err(e),
        };

        if current_balance < amount {
            return Err(TradingError::InsufficientBalance(format!(
                "Insufficient token balance. Required: {amount}, Available: {current_balance}",
            )));
        }

        debug!(
            current_balance,
            required = amount,
            "Token balance check passed"
        );

        // 6. Check if recipient ATA exists
        let recipient_ata_exists = self.client.account_exists(&recipient_ata).await?;

        // 7. Calculate required SOL for fees
        let priority_fee = calculate_priority_fee(request.priority_fee);
        let estimated_priority_cost =
            estimate_priority_fee_cost(priority_fee, SEND_COMPUTE_UNIT_LIMIT);
        let ata_rent = if recipient_ata_exists {
            0
        } else {
            // Query actual rent from RPC - handles Token-2022 extensions
            self.get_ata_rent(&token_program).await?
        };
        let required_sol = Self::BASE_TX_FEE
            .saturating_add(estimated_priority_cost)
            .saturating_add(ata_rent);

        // 8. Check sender's SOL balance
        let sol_balance = self.client.get_sol_balance(server_wallet).await?;

        if sol_balance < required_sol {
            return Err(TradingError::InsufficientBalance(format!(
                "Insufficient SOL for fees. Required: {} lamports ({:.6} SOL), Available: {} lamports ({:.6} SOL). \
                Breakdown: base fee={}, priority={}, ATA rent={}",
                required_sol,
                required_sol as f64 / 1_000_000_000.0,
                sol_balance,
                sol_balance as f64 / 1_000_000_000.0,
                Self::BASE_TX_FEE,
                estimated_priority_cost,
                ata_rent
            )));
        }

        debug!(
            sol_balance,
            required_sol, recipient_ata_exists, "SOL balance check passed"
        );

        // 9. Build instructions
        let mut instructions = Vec::new();

        // 9a. Add priority fee instructions
        instructions.extend(build_send_priority_fee_instructions(priority_fee));

        // 9b. Create recipient ATA if needed (idempotent)
        if !recipient_ata_exists {
            debug!(recipient_ata = %recipient_ata, "Adding recipient ATA creation instruction");
            instructions.push(Self::build_create_ata_idempotent(
                server_wallet,
                &recipient,
                &token_mint,
                &token_program,
            ));
        }

        // 9c. Build transfer instruction
        instructions.push(Self::build_transfer_instruction(
            &token_program,
            &sender_ata,
            &recipient_ata,
            server_wallet,
            amount,
        ));

        // 10. Build transaction
        let recent_blockhash = self.client.get_latest_blockhash().await?;
        let message = Message::new(&instructions, Some(server_wallet));
        let mut transaction = Transaction::new_unsigned(message);
        transaction.message.recent_blockhash = recent_blockhash;

        // 11. Serialize to base64
        let tx_bytes = bincode::serialize(&transaction)
            .map_err(|e| TradingError::Internal(format!("Failed to serialize transaction: {e}")))?;
        let tx_base64 = BASE64.encode(&tx_bytes);

        info!(
            token_mint = %request.token_mint,
            amount = amount,
            recipient = %request.recipient,
            recipient_ata_exists,
            tx_size = tx_bytes.len(),
            "Send transaction built successfully"
        );

        Ok((tx_base64, !recipient_ata_exists))
    }

    /// Build a native SOL send transaction.
    ///
    /// The amount is specified in lamports (raw units).
    #[instrument(skip(self), fields(recipient = %recipient, amount_lamports = lamports))]
    pub async fn build_send_sol_transaction(
        &self,
        server_wallet: &Pubkey,
        recipient: &str,
        lamports: u64,
        priority_fee: Option<u64>,
    ) -> Result<String, TradingError> {
        if lamports == 0 {
            return Err(TradingError::InvalidAmount(
                "Amount must be greater than 0".to_string(),
            ));
        }

        let recipient_pubkey = Pubkey::from_str(recipient)
            .map_err(|_| TradingError::InvalidRequest("Invalid recipient address".into()))?;

        // Validate not self-transfer
        if server_wallet == &recipient_pubkey {
            return Err(TradingError::InvalidRequest(
                "Cannot send SOL to yourself".to_string(),
            ));
        }

        // Calculate required SOL (transfer amount + fees)
        let priority_fee = calculate_priority_fee(priority_fee);
        let estimated_priority_cost =
            estimate_priority_fee_cost(priority_fee, SEND_COMPUTE_UNIT_LIMIT);
        let required_sol = lamports
            .saturating_add(Self::BASE_TX_FEE)
            .saturating_add(estimated_priority_cost);

        // Check sender SOL balance early
        let sol_balance = self.client.get_sol_balance(server_wallet).await?;
        if sol_balance < required_sol {
            return Err(TradingError::InsufficientBalance(format!(
                "Insufficient SOL. Required: {} lamports ({:.6} SOL), Available: {} lamports ({:.6} SOL). \
                Breakdown: transfer={}, base fee={}, priority={}",
                required_sol,
                required_sol as f64 / 1_000_000_000.0,
                sol_balance,
                sol_balance as f64 / 1_000_000_000.0,
                lamports,
                Self::BASE_TX_FEE,
                estimated_priority_cost
            )));
        }

        // Build instructions
        let mut instructions = Vec::new();
        instructions.extend(build_send_priority_fee_instructions(priority_fee));
        instructions.push(Self::build_system_transfer(
            server_wallet,
            &recipient_pubkey,
            lamports,
        ));

        // Build transaction
        let recent_blockhash = self.client.get_latest_blockhash().await?;
        let message = Message::new(&instructions, Some(server_wallet));
        let mut transaction = Transaction::new_unsigned(message);
        transaction.message.recent_blockhash = recent_blockhash;

        // Serialize to base64
        let tx_bytes = bincode::serialize(&transaction)
            .map_err(|e| TradingError::Internal(format!("Failed to serialize transaction: {e}")))?;
        let tx_base64 = BASE64.encode(&tx_bytes);

        info!(
            recipient = %recipient,
            amount_lamports = lamports,
            tx_size = tx_bytes.len(),
            "SOL send transaction built successfully"
        );

        Ok(tx_base64)
    }
}

fn validate_prepared_stm_cache<'a>(
    cache: &'a PreparedStmBuildCache,
    server_wallet: &Pubkey,
    token_mint: &str,
    side: TradeSide,
    expected_accounts: &[Pubkey],
) -> Option<&'a PreparedStmBuildCache> {
    if cache.wallet_address != server_wallet.to_string()
        || cache.token_mint != token_mint
        || cache.side != side.to_string()
        || cache.expires_at_ms <= chrono::Utc::now().timestamp_millis()
        || cache.account_addresses.len() != expected_accounts.len()
        || cache.account_exists.len() != expected_accounts.len()
    {
        return None;
    }

    let matches_accounts = cache
        .account_addresses
        .iter()
        .zip(expected_accounts.iter())
        .all(|(cached, expected)| cached == &expected.to_string());
    if !matches_accounts {
        return None;
    }

    Some(cache)
}

async fn cached_or_latest_blockhash_context(
    client: &SolanaClient,
    cache: &PreparedStmBuildCache,
) -> Result<LatestBlockhashContext, TradingError> {
    if let Some(context) = cached_blockhash_context(cache) {
        return Ok(context);
    }

    client.get_latest_blockhash_context().await
}

fn cached_blockhash_context(cache: &PreparedStmBuildCache) -> Option<LatestBlockhashContext> {
    if cache.expires_at_ms <= chrono::Utc::now().timestamp_millis() {
        return None;
    }

    let fetched_at_ms = cache.blockhash_fetched_at_ms?;
    let recent_blockhash = cache.recent_blockhash.as_ref()?;
    if fetched_at_ms.saturating_add(prepared_blockhash_cache_ttl_ms() as i64)
        <= chrono::Utc::now().timestamp_millis()
    {
        return None;
    }

    Some(LatestBlockhashContext {
        blockhash: Hash::from_str(recent_blockhash).ok()?,
        last_valid_block_height: cache.last_valid_block_height?,
        fetched_at_ms,
    })
}

fn prepared_blockhash_cache_ttl_ms() -> u64 {
    std::env::var("TRADING_BLOCKHASH_CACHE_TTL_MS")
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .unwrap_or(800)
        .clamp(100, 1_500)
}

async fn load_trade_rail_outcomes(
    cache_client: &CacheClient,
    cluster: &str,
    rail: &str,
) -> Vec<TradeRailOutcomeSample> {
    let key = trade_rail_score_key(cluster, rail);
    let Ok(mut conn) = cache_client.get_connection().await else {
        return Vec::new();
    };
    let raw: Vec<String> = conn.lrange(&key, 0, 199).await.unwrap_or_default();
    raw.into_iter()
        .filter_map(|entry| serde_json::from_str::<TradeRailOutcomeSample>(&entry).ok())
        .collect()
}

fn order_rpc_rails(
    default_rpc_rails: &[String],
    summaries: &std::collections::HashMap<String, TradeRailScoreSummary>,
) -> Vec<String> {
    let mut scored = default_rpc_rails
        .iter()
        .filter_map(|rail| summaries.get(rail).cloned())
        .filter(|summary| summary.sample_count >= 25)
        .collect::<Vec<_>>();
    scored.sort_by(|left, right| {
        right
            .success_bps
            .cmp(&left.success_bps)
            .then_with(|| right.last_terminal_at_ms.cmp(&left.last_terminal_at_ms))
            .then_with(|| left.rail.cmp(&right.rail))
    });

    let mut ordered = scored
        .into_iter()
        .map(|summary| summary.rail)
        .collect::<Vec<_>>();
    for rail in default_rpc_rails {
        if !ordered.iter().any(|candidate| candidate == rail) {
            ordered.push(rail.clone());
        }
    }
    ordered
}

fn should_include_jito(
    jito_summary: Option<&TradeRailScoreSummary>,
    congestion_mode: CongestionMode,
) -> bool {
    let Some(summary) = jito_summary else {
        return true;
    };

    if summary.sample_count < 50 {
        return true;
    }

    if summary.success_bps < 7_000 {
        return congestion_mode == CongestionMode::Elevated;
    }

    true
}

fn should_prefer_jito_first(
    jito_summary: Option<&TradeRailScoreSummary>,
    jito_enabled: bool,
    congestion_mode: CongestionMode,
) -> bool {
    if !jito_enabled {
        return false;
    }

    let Some(summary) = jito_summary else {
        return true;
    };

    if summary.sample_count < 25 {
        return true;
    }

    if summary.sample_count >= 50 && summary.success_bps < 8_500 {
        return false;
    }

    if congestion_mode == CongestionMode::Elevated && summary.success_bps >= 7_000 {
        return true;
    }

    summary.success_bps >= 8_500
}

fn collect_writable_accounts(instructions: &[Instruction]) -> Vec<Pubkey> {
    let mut writable = Vec::new();
    for instruction in instructions {
        for account in &instruction.accounts {
            if account.is_writable && !writable.contains(&account.pubkey) {
                writable.push(account.pubkey);
            }
        }
    }
    writable
}

fn extract_account_keys(tx: &EncodedConfirmedTransactionWithStatusMeta) -> Option<Vec<String>> {
    match &tx.transaction.transaction {
        EncodedTransaction::Json(ui_tx) => match &ui_tx.message {
            UiMessage::Parsed(msg) => Some(
                msg.account_keys
                    .iter()
                    .map(|account| account.pubkey.clone())
                    .collect(),
            ),
            UiMessage::Raw(msg) => {
                let mut account_keys = msg.account_keys.clone();
                if let Some(meta) = tx.transaction.meta.as_ref() {
                    if let OptionSerializer::Some(loaded_addresses) = &meta.loaded_addresses {
                        account_keys.extend(loaded_addresses.writable.iter().cloned());
                        account_keys.extend(loaded_addresses.readonly.iter().cloned());
                    }
                }
                Some(account_keys)
            }
        },
        EncodedTransaction::Accounts(list) => Some(
            list.account_keys
                .iter()
                .map(|account| account.pubkey.clone())
                .collect(),
        ),
        _ => None,
    }
}

fn token_balance_delta(
    meta: &UiTransactionStatusMeta,
    account_keys: &[String],
    wallet_address: &str,
    token_mint: &str,
) -> Option<i128> {
    let wallet_pubkey = Pubkey::from_str(wallet_address).ok()?;
    let mint_pubkey = Pubkey::from_str(token_mint).ok()?;

    let token_ata_token2022 =
        crate::pda::derive_associated_token_address(&wallet_pubkey, &mint_pubkey).to_string();
    let token_ata_spl =
        crate::pda::derive_associated_token_address_spl(&wallet_pubkey, &mint_pubkey).to_string();
    let user_token_account =
        crate::pda::derive_user_token_account_pda(&wallet_pubkey, &mint_pubkey)
            .0
            .to_string();

    let pre_balances = match &meta.pre_token_balances {
        OptionSerializer::Some(balances) => balances.as_slice(),
        _ => &[],
    };
    let post_balances = match &meta.post_token_balances {
        OptionSerializer::Some(balances) => balances.as_slice(),
        _ => &[],
    };

    let pre_sum = sum_token_balances(
        pre_balances,
        account_keys,
        wallet_address,
        token_mint,
        &token_ata_token2022,
        &token_ata_spl,
        &user_token_account,
    );
    let post_sum = sum_token_balances(
        post_balances,
        account_keys,
        wallet_address,
        token_mint,
        &token_ata_token2022,
        &token_ata_spl,
        &user_token_account,
    );

    Some(post_sum - pre_sum)
}

fn sum_token_balances(
    balances: &[UiTransactionTokenBalance],
    account_keys: &[String],
    wallet_address: &str,
    token_mint: &str,
    token_ata_token2022: &str,
    token_ata_spl: &str,
    user_token_account: &str,
) -> i128 {
    let mut total: i128 = 0;
    for balance in balances {
        if balance.mint != token_mint {
            continue;
        }

        let owner_matches = match balance.owner.as_ref() {
            OptionSerializer::Some(owner) => owner == wallet_address,
            _ => false,
        };

        let account_matches = account_keys
            .get(balance.account_index as usize)
            .map(|key| {
                key == token_ata_token2022 || key == token_ata_spl || key == user_token_account
            })
            .unwrap_or(false);

        if !owner_matches && !account_matches {
            continue;
        }

        if let Ok(amount) = balance.ui_token_amount.amount.parse::<i128>() {
            total += amount;
        }
    }

    total
}

fn sol_balance_delta(
    meta: &UiTransactionStatusMeta,
    account_keys: &[String],
    wallet_address: &str,
) -> Option<i128> {
    let wallet_index = account_keys.iter().position(|key| key == wallet_address)?;

    let pre = *meta.pre_balances.get(wallet_index)?;
    let post = *meta.post_balances.get(wallet_index)?;
    Some(post as i128 - pre as i128)
}

fn gross_sol_received_with_fee(sol_delta: i128, tx_fee_lamports: u64) -> Option<u64> {
    if sol_delta <= 0 {
        return None;
    }
    let net_received = u64::try_from(sol_delta).ok()?;
    net_received.checked_add(tx_fee_lamports)
}

impl std::fmt::Debug for TradingService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TradingService")
            .field("config", &self.config)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn create_test_request() -> TradeRequest {
        TradeRequest {
            order_id: "test123".to_string(),
            token_mint: "So11111111111111111111111111111111111111112".to_string(),
            side: TradeSide::Buy,
            amount_sol: Some("1".to_string()),
            amount_token: None,
            slippage_bps: 100,
            priority_fee: None,
            user_address: "9WzDXwBbmkg8ZTbNMqUxvQRAyrZzDsGYdLVL9zYtAWWM".to_string(),
        }
    }

    /// Validate a trade request using the config (standalone function for testing)
    fn validate_request_with_config(
        request: &TradeRequest,
        config: &TradingServiceConfig,
    ) -> Result<(), TradingError> {
        // Validate order ID
        if request.order_id.is_empty() {
            return Err(TradingError::InvalidRequest(
                "order_id is required".to_string(),
            ));
        }

        // Validate token mint
        if Pubkey::from_str(&request.token_mint).is_err() {
            return Err(TradingError::InvalidRequest(
                "Invalid token_mint address".to_string(),
            ));
        }

        // Validate user address
        if Pubkey::from_str(&request.user_address).is_err() {
            return Err(TradingError::InvalidRequest(
                "Invalid user_address".to_string(),
            ));
        }

        // Validate amounts
        match request.side {
            TradeSide::Buy => {
                let amount_str = request.amount_sol.as_ref().ok_or_else(|| {
                    TradingError::InvalidAmount("amount_sol required for buy".to_string())
                })?;

                let amount = Decimal::from_str(amount_str).map_err(|_| {
                    TradingError::InvalidAmount("Invalid amount_sol format".to_string())
                })?;

                if amount <= Decimal::ZERO {
                    return Err(TradingError::InvalidAmount(
                        "amount_sol must be positive".to_string(),
                    ));
                }

                if amount < config.min_trade_sol {
                    return Err(TradingError::InvalidAmount(format!(
                        "Amount below minimum: {} SOL",
                        config.min_trade_sol
                    )));
                }

                if amount > config.max_trade_sol {
                    return Err(TradingError::InvalidAmount(format!(
                        "Amount above maximum: {} SOL",
                        config.max_trade_sol
                    )));
                }
            }
            TradeSide::Sell => {
                let amount_str = request.amount_token.as_ref().ok_or_else(|| {
                    TradingError::InvalidAmount("amount_token required for sell".to_string())
                })?;

                let amount = Decimal::from_str(amount_str).map_err(|_| {
                    TradingError::InvalidAmount("Invalid amount_token format".to_string())
                })?;

                if amount <= Decimal::ZERO {
                    return Err(TradingError::InvalidAmount(
                        "amount_token must be positive".to_string(),
                    ));
                }
            }
        }

        // Validate slippage
        if request.slippage_bps > config.max_slippage_bps {
            return Err(TradingError::InvalidRequest(format!(
                "Slippage {} exceeds maximum {}",
                request.slippage_bps, config.max_slippage_bps
            )));
        }

        Ok(())
    }

    #[test]
    fn test_validate_request_valid() {
        let config = TradingServiceConfig::default();
        let request = create_test_request();
        assert!(validate_request_with_config(&request, &config).is_ok());
    }

    #[test]
    fn test_validate_request_invalid_order_id() {
        let config = TradingServiceConfig::default();
        let mut request = create_test_request();
        request.order_id = "".to_string();
        assert!(validate_request_with_config(&request, &config).is_err());
    }

    #[test]
    fn test_validate_request_invalid_token_mint() {
        let config = TradingServiceConfig::default();
        let mut request = create_test_request();
        request.token_mint = "invalid".to_string();
        assert!(validate_request_with_config(&request, &config).is_err());
    }

    #[test]
    fn test_validate_request_amount_below_minimum() {
        let config = TradingServiceConfig::default();
        let mut request = create_test_request();
        request.amount_sol = Some("0.000001".to_string()); // Below minimum
        assert!(validate_request_with_config(&request, &config).is_err());
    }

    #[test]
    fn test_sell_gross_amount_adds_transaction_fee() {
        let gross = gross_sol_received_with_fee(1_250_000_000, 5_000).unwrap();
        assert_eq!(gross, 1_250_005_000);
    }

    #[test]
    fn test_sell_gross_amount_returns_none_when_delta_non_positive() {
        assert!(gross_sol_received_with_fee(0, 5_000).is_none());
        assert!(gross_sol_received_with_fee(-100, 5_000).is_none());
    }

    #[test]
    fn test_buy_amount_path_uses_token_balance_delta() {
        let wallet_address = "9WzDXwBbmkg8ZTbNMqUxvQRAyrZzDsGYdLVL9zYtAWWM";
        let token_mint = "So11111111111111111111111111111111111111112";
        let account_keys = vec!["ignored".to_string(), "ignored".to_string()];

        let pre_balances = vec![serde_json::from_value::<UiTransactionTokenBalance>(json!({
            "accountIndex": 0,
            "mint": token_mint,
            "owner": wallet_address,
            "uiTokenAmount": {
                "uiAmount": 1.0,
                "decimals": 6,
                "amount": "1000000",
                "uiAmountString": "1"
            }
        }))
        .unwrap()];
        let post_balances = vec![serde_json::from_value::<UiTransactionTokenBalance>(json!({
            "accountIndex": 0,
            "mint": token_mint,
            "owner": wallet_address,
            "uiTokenAmount": {
                "uiAmount": 1.75,
                "decimals": 6,
                "amount": "1750000",
                "uiAmountString": "1.75"
            }
        }))
        .unwrap()];

        let pre_total = sum_token_balances(
            &pre_balances,
            &account_keys,
            wallet_address,
            token_mint,
            "not_used",
            "not_used",
            "not_used",
        );
        let post_total = sum_token_balances(
            &post_balances,
            &account_keys,
            wallet_address,
            token_mint,
            "not_used",
            "not_used",
            "not_used",
        );

        assert_eq!(post_total - pre_total, 750_000);
    }

    #[test]
    fn rpc_rails_reorder_by_score_once_sample_floor_is_met() {
        let ordered = order_rpc_rails(
            &[
                "rpc_primary".to_string(),
                "rpc_secondary_1".to_string(),
                "rpc_secondary_2".to_string(),
            ],
            &std::collections::HashMap::from([
                (
                    "rpc_primary".to_string(),
                    TradeRailScoreSummary {
                        rail: "rpc_primary".to_string(),
                        sample_count: 25,
                        success_bps: 8_100,
                        last_terminal_at_ms: Some(10),
                    },
                ),
                (
                    "rpc_secondary_1".to_string(),
                    TradeRailScoreSummary {
                        rail: "rpc_secondary_1".to_string(),
                        sample_count: 40,
                        success_bps: 9_200,
                        last_terminal_at_ms: Some(20),
                    },
                ),
            ]),
        );

        assert_eq!(
            ordered,
            vec![
                "rpc_secondary_1".to_string(),
                "rpc_primary".to_string(),
                "rpc_secondary_2".to_string()
            ]
        );
    }

    #[test]
    fn jito_demotes_or_disables_when_scores_degrade() {
        let healthy = TradeRailScoreSummary {
            rail: "jito_bundle".to_string(),
            sample_count: 60,
            success_bps: 9_100,
            last_terminal_at_ms: Some(20),
        };
        let degraded = TradeRailScoreSummary {
            rail: "jito_bundle".to_string(),
            sample_count: 60,
            success_bps: 8_000,
            last_terminal_at_ms: Some(20),
        };
        let failing = TradeRailScoreSummary {
            rail: "jito_bundle".to_string(),
            sample_count: 60,
            success_bps: 6_900,
            last_terminal_at_ms: Some(20),
        };

        assert!(should_prefer_jito_first(
            Some(&healthy),
            true,
            CongestionMode::Normal
        ));
        assert!(!should_prefer_jito_first(
            Some(&degraded),
            true,
            CongestionMode::Normal
        ));
        assert!(!should_include_jito(Some(&failing), CongestionMode::Normal));
        assert!(should_include_jito(
            Some(&failing),
            CongestionMode::Elevated
        ));
    }
}
