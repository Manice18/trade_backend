//! Solana RPC client wrapper for trading operations.
//!
//! Phase 1: Stub implementation that returns placeholder transactions
//! Phase 2: Full implementation with actual Solana transaction building

use reqwest::Client as HttpClient;
use serde_json::json;
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_client::rpc_config::RpcTransactionConfig;
use solana_commitment_config::CommitmentConfig;
use solana_rpc_client_api::response::RpcPrioritizationFee;
use solana_sdk::{
    hash::Hash,
    pubkey::Pubkey,
    transaction::{Transaction, VersionedTransaction},
};
use solana_transaction_status::UiTransactionEncoding;
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::JoinSet;
use tracing::{debug, instrument};

use crate::error::TradingError;

#[derive(Debug, Clone)]
pub struct ConfirmationObservation {
    pub detected_at_ms: i64,
    pub rpc_source: String,
}

#[derive(Debug, Clone)]
pub struct BroadcastAttemptResult {
    pub rail: String,
    pub duration_ms: u64,
    pub outcome: String,
}

#[derive(Debug, Clone)]
pub struct BroadcastResult {
    pub signature: String,
    pub accepted_rail: String,
    pub attempts: Vec<BroadcastAttemptResult>,
    pub jito_bundle_id: Option<String>,
    pub jito_accepted_at_ms: Option<i64>,
    pub jito_retry_count: u32,
    pub jito_retry_reasons: Vec<String>,
}

#[derive(Debug, Clone, Default)]
pub struct BroadcastRailOrdering {
    pub requested_rail: Option<String>,
    pub ordered_rails: Vec<String>,
    pub include_jito: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct LatestBlockhashContext {
    pub blockhash: Hash,
    pub last_valid_block_height: u64,
    pub fetched_at_ms: i64,
}

#[derive(Debug, Clone, Copy)]
pub struct PrioritizationFeeEstimate {
    pub p75_micro_lamports: u64,
    pub p90_micro_lamports: u64,
    pub sample_count: usize,
    pub fetched_at_ms: i64,
}

/// Configuration for the Solana client
#[derive(Debug, Clone)]
pub struct SolanaClientConfig {
    /// RPC endpoint URL
    pub rpc_url: String,
    /// Secondary RPC endpoints for bounded fallback on send/read failures
    pub secondary_rpc_urls: Vec<String>,
    /// Commitment level for transactions
    pub commitment: CommitmentConfig,
    /// Default priority fee in lamports
    pub default_priority_fee: u64,
    /// Optional Jito block-engine URLs for validator-adjacent submit.
    pub jito_block_engine_urls: Vec<String>,
    /// Optional Jito auth UUID.
    pub jito_auth_uuid: Option<String>,
    /// Whether to request bundle-only revert protection on Jito sends.
    pub jito_bundle_only: bool,
    /// Per-rail timeout for hot transaction submission hedges.
    pub rpc_send_timeout_ms: u64,
    /// Stagger between hedged rail submissions.
    pub rpc_send_hedge_stagger_ms: u64,
    /// Whether Jito should participate in the send hedge when configured.
    pub jito_send_enabled: bool,
}

impl Default for SolanaClientConfig {
    fn default() -> Self {
        Self {
            rpc_url: "https://api.mainnet-beta.solana.com".to_string(),
            secondary_rpc_urls: Vec::new(),
            commitment: CommitmentConfig::confirmed(),
            default_priority_fee: 10_000, // 10k lamports default
            jito_block_engine_urls: Vec::new(),
            jito_auth_uuid: None,
            jito_bundle_only: true,
            rpc_send_timeout_ms: 750,
            rpc_send_hedge_stagger_ms: 50,
            jito_send_enabled: false,
        }
    }
}

impl SolanaClientConfig {
    fn process_default_use_mainnet() -> bool {
        !std::env::var("IS_DEVNET")
            .map(|value| value.eq_ignore_ascii_case("true"))
            .unwrap_or(false)
    }

    pub fn for_cluster(use_mainnet: bool) -> Self {
        let default_use_mainnet = Self::process_default_use_mainnet();
        let primary_default = if use_mainnet {
            "https://api.mainnet-beta.solana.com"
        } else {
            "https://api.devnet.solana.com"
        };

        let rpc_url = if use_mainnet == default_use_mainnet {
            std::env::var("TRADING_PRIMARY_RPC_URL")
                .or_else(|_| std::env::var("SOLANA_RPC_URL"))
                .or_else(|_| std::env::var("RPC_ENDPOINT"))
                .unwrap_or_else(|_| primary_default.to_string())
        } else if use_mainnet {
            std::env::var("TRADING_MAINNET_PRIMARY_RPC_URL")
                .unwrap_or_else(|_| primary_default.to_string())
        } else {
            std::env::var("TRADING_DEVNET_PRIMARY_RPC_URL")
                .or_else(|_| std::env::var("SOLANA_DEVNET_RPC_URL"))
                .unwrap_or_else(|_| primary_default.to_string())
        };

        let secondary_rpc_urls = if use_mainnet == default_use_mainnet {
            std::env::var("TRADING_SECONDARY_RPC_URLS")
                .ok()
                .map(|raw| {
                    raw.split(',')
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default()
        } else {
            let env_name = if use_mainnet {
                "TRADING_MAINNET_SECONDARY_RPC_URLS"
            } else {
                "TRADING_DEVNET_SECONDARY_RPC_URLS"
            };
            std::env::var(env_name)
                .ok()
                .map(|raw| {
                    raw.split(',')
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default()
        };

        let default_priority_fee = std::env::var("DEFAULT_PRIORITY_FEE")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(10_000);
        let jito_block_engine_urls = if use_mainnet {
            std::env::var("TRADING_JITO_BLOCK_ENGINE_URLS")
                .ok()
                .map(|raw| {
                    raw.split(',')
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let jito_auth_uuid = if use_mainnet {
            std::env::var("TRADING_JITO_AUTH_UUID")
                .ok()
                .filter(|value| !value.is_empty())
        } else {
            None
        };
        let jito_bundle_only = std::env::var("TRADING_JITO_BUNDLE_ONLY")
            .map(|value| value.eq_ignore_ascii_case("true"))
            .unwrap_or(true);
        let rpc_send_timeout_ms = std::env::var("TRADING_RPC_SEND_TIMEOUT_MS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(750)
            .max(100);
        let rpc_send_hedge_stagger_ms = std::env::var("TRADING_RPC_HEDGE_STAGGER_MS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(50);
        let jito_send_enabled = if use_mainnet {
            std::env::var("TRADING_JITO_SUBMIT_ENABLED")
                .map(|value| value.eq_ignore_ascii_case("true"))
                .unwrap_or(false)
        } else {
            false
        };

        let redacted_url = if rpc_url.contains('@') || rpc_url.contains("api-key") {
            rpc_url.split('/').take(3).collect::<Vec<_>>().join("/") + "/***"
        } else {
            rpc_url.clone()
        };
        tracing::info!(
            cluster = if use_mainnet { "mainnet" } else { "devnet" },
            rpc_url = %redacted_url,
            secondary_rpc_count = secondary_rpc_urls.len(),
            jito_url_count = jito_block_engine_urls.len(),
            default_priority_fee = default_priority_fee,
            rpc_send_timeout_ms = rpc_send_timeout_ms,
            rpc_send_hedge_stagger_ms = rpc_send_hedge_stagger_ms,
            jito_send_enabled = jito_send_enabled,
            "SolanaClient configured for cluster"
        );

        Self {
            rpc_url,
            secondary_rpc_urls,
            commitment: CommitmentConfig::confirmed(),
            default_priority_fee,
            jito_block_engine_urls,
            jito_auth_uuid,
            jito_bundle_only,
            rpc_send_timeout_ms,
            rpc_send_hedge_stagger_ms,
            jito_send_enabled,
        }
    }

    /// Create config from environment variables
    pub fn from_env() -> Self {
        Self::for_cluster(Self::process_default_use_mainnet())
    }
}

/// Solana client wrapper for trading operations
pub struct SolanaClient {
    /// RPC client instance
    client: Arc<RpcClient>,
    /// Fallback RPC clients used for bounded retries on hot-path reads/submits
    secondary_clients: Vec<Arc<RpcClient>>,
    /// Configuration
    config: SolanaClientConfig,
    /// Shared HTTP client for optional block-engine submission.
    http_client: HttpClient,
    /// Very short-lived blockhash cache for hot build bursts.
    blockhash_cache: std::sync::RwLock<Option<CachedBlockhash>>,
    /// Very short-lived prioritization fee cache keyed by writable account set.
    prioritization_fee_cache: std::sync::RwLock<HashMap<String, CachedPrioritizationFeeEstimate>>,
}

#[derive(Debug, Clone, Copy)]
struct CachedBlockhash {
    context: LatestBlockhashContext,
    fetched_at: Instant,
}

#[derive(Debug, Clone, Copy)]
struct CachedPrioritizationFeeEstimate {
    estimate: PrioritizationFeeEstimate,
    fetched_at: Instant,
}

#[derive(Debug, Clone)]
struct BroadcastSuccess {
    rail: String,
    signature: String,
    attempt: BroadcastAttemptResult,
    jito_bundle_id: Option<String>,
    jito_accepted_at_ms: Option<i64>,
    jito_retry_count: u32,
    jito_retry_reasons: Vec<String>,
}

#[derive(Debug, Clone)]
struct JitoBundleSendResult {
    bundle_id: String,
    accepted_at_ms: i64,
    retry_count: u32,
    retry_reasons: Vec<String>,
}

impl SolanaClient {
    /// Create a new Solana client
    pub fn new(config: SolanaClientConfig) -> Self {
        let client = RpcClient::new_with_commitment(config.rpc_url.clone(), config.commitment);
        let secondary_clients = config
            .secondary_rpc_urls
            .iter()
            .cloned()
            .map(|url| Arc::new(RpcClient::new_with_commitment(url, config.commitment)))
            .collect();

        Self {
            client: Arc::new(client),
            secondary_clients,
            config,
            http_client: HttpClient::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap_or_else(|_| HttpClient::new()),
            blockhash_cache: std::sync::RwLock::new(None),
            prioritization_fee_cache: std::sync::RwLock::new(HashMap::new()),
        }
    }

    pub fn jito_submit_enabled(&self) -> bool {
        self.config.jito_send_enabled && !self.config.jito_block_engine_urls.is_empty()
    }

    /// Create from environment variables
    pub fn from_env() -> Self {
        Self::new(SolanaClientConfig::from_env())
    }

    /// Get the underlying RPC client
    pub fn rpc(&self) -> &RpcClient {
        &self.client
    }

    /// Get the configuration
    pub fn config(&self) -> &SolanaClientConfig {
        &self.config
    }

    /// Get the latest blockhash
    #[instrument(skip(self))]
    pub async fn get_latest_blockhash(&self) -> Result<solana_sdk::hash::Hash, TradingError> {
        self.get_latest_blockhash_context()
            .await
            .map(|value| value.blockhash)
    }

    #[instrument(skip(self))]
    pub async fn get_latest_blockhash_context(
        &self,
    ) -> Result<LatestBlockhashContext, TradingError> {
        let ttl = Duration::from_millis(self.blockhash_cache_ttl_ms());
        if let Ok(cache) = self.blockhash_cache.read() {
            if let Some(cached) = *cache {
                if cached.fetched_at.elapsed() <= ttl {
                    debug!("Using cached latest blockhash");
                    return Ok(cached.context);
                }
            }
        }

        debug!("Fetching latest blockhash");
        let mut last_error = None;
        for client in std::iter::once(&self.client).chain(self.secondary_clients.iter()) {
            match client
                .get_latest_blockhash_with_commitment(self.config.commitment)
                .await
            {
                Ok((blockhash, last_valid_block_height)) => {
                    let context = LatestBlockhashContext {
                        blockhash,
                        last_valid_block_height,
                        fetched_at_ms: chrono::Utc::now().timestamp_millis(),
                    };
                    if let Ok(mut cache) = self.blockhash_cache.write() {
                        *cache = Some(CachedBlockhash {
                            context,
                            fetched_at: Instant::now(),
                        });
                    }
                    return Ok(context);
                }
                Err(error) => last_error = Some(error.to_string()),
            }
        }

        Err(TradingError::RpcError(last_error.unwrap_or_else(|| {
            "Failed to fetch latest blockhash".to_string()
        })))
    }

    fn blockhash_cache_ttl_ms(&self) -> u64 {
        std::env::var("TRADING_BLOCKHASH_CACHE_TTL_MS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(800)
            .clamp(100, 1_500)
    }

    pub async fn get_block_height(&self) -> Result<u64, TradingError> {
        let mut last_error = None;
        for client in std::iter::once(&self.client).chain(self.secondary_clients.iter()) {
            match client.get_block_height().await {
                Ok(height) => return Ok(height),
                Err(error) => last_error = Some(error.to_string()),
            }
        }

        Err(TradingError::RpcError(last_error.unwrap_or_else(|| {
            "Failed to fetch current block height".to_string()
        })))
    }

    pub async fn estimate_recent_prioritization_fee(
        &self,
        writable_accounts: &[Pubkey],
    ) -> Result<Option<PrioritizationFeeEstimate>, TradingError> {
        if writable_accounts.is_empty() {
            return Ok(None);
        }

        let cache_key = prioritization_fee_cache_key(writable_accounts);
        let ttl = Duration::from_millis(self.prioritization_fee_cache_ttl_ms());
        if let Ok(cache) = self.prioritization_fee_cache.read() {
            if let Some(cached) = cache.get(&cache_key) {
                if cached.fetched_at.elapsed() <= ttl {
                    return Ok(Some(cached.estimate));
                }
            }
        }

        let mut last_error = None;
        for client in std::iter::once(&self.client).chain(self.secondary_clients.iter()) {
            match client
                .get_recent_prioritization_fees(writable_accounts)
                .await
            {
                Ok(samples) => {
                    let Some(estimate) = build_prioritization_fee_estimate(&samples) else {
                        return Ok(None);
                    };
                    if let Ok(mut cache) = self.prioritization_fee_cache.write() {
                        cache.insert(
                            cache_key.clone(),
                            CachedPrioritizationFeeEstimate {
                                estimate,
                                fetched_at: Instant::now(),
                            },
                        );
                    }
                    return Ok(Some(estimate));
                }
                Err(error) => last_error = Some(error.to_string()),
            }
        }

        Err(TradingError::RpcError(last_error.unwrap_or_else(|| {
            "Failed to fetch recent prioritization fees".to_string()
        })))
    }

    fn prioritization_fee_cache_ttl_ms(&self) -> u64 {
        std::env::var("TRADING_PRIORITY_FEE_CACHE_TTL_MS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(500)
            .clamp(100, 2_000)
    }

    /// Get token account balance
    #[instrument(skip(self), fields(token_account = %token_account))]
    pub async fn get_token_balance(&self, token_account: &Pubkey) -> Result<u64, TradingError> {
        debug!("Fetching token balance");
        let response = self
            .client
            .get_token_account_balance(token_account)
            .await
            .map_err(|e| TradingError::RpcError(e.to_string()))?;

        response
            .amount
            .parse()
            .map_err(|_| TradingError::InvalidAmount("Failed to parse balance".to_string()))
    }

    /// Get SOL balance
    #[instrument(skip(self), fields(address = %address))]
    pub async fn get_sol_balance(&self, address: &Pubkey) -> Result<u64, TradingError> {
        debug!("Fetching SOL balance");
        self.client
            .get_balance(address)
            .await
            .map_err(|e| TradingError::RpcError(e.to_string()))
    }

    /// Get the rent-exempt minimum balance for an account size.
    #[instrument(skip(self))]
    pub async fn get_minimum_balance_for_rent_exemption(
        &self,
        data_len: usize,
    ) -> Result<u64, TradingError> {
        debug!(data_len, "Fetching rent exempt minimum");
        self.client
            .get_minimum_balance_for_rent_exemption(data_len)
            .await
            .map_err(|e| TradingError::RpcError(e.to_string()))
    }

    /// Simulate a transaction
    #[instrument(skip(self, transaction))]
    pub async fn simulate_transaction(
        &self,
        transaction: &Transaction,
    ) -> Result<(), TradingError> {
        debug!("Simulating transaction");
        let result = self
            .client
            .simulate_transaction(transaction)
            .await
            .map_err(|e| TradingError::RpcError(e.to_string()))?;

        if let Some(err) = result.value.err {
            return Err(TradingError::SimulationFailed(format!("{err:?}")));
        }

        Ok(())
    }

    /// Simulate a raw base64-encoded signed transaction.
    #[instrument(skip(self, tx_base64))]
    pub async fn simulate_raw_transaction(&self, tx_base64: &str) -> Result<(), TradingError> {
        use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};

        let tx_bytes = BASE64
            .decode(tx_base64)
            .map_err(|e| TradingError::Internal(format!("Failed to decode transaction: {e}")))?;

        match bincode::deserialize::<VersionedTransaction>(&tx_bytes) {
            Ok(transaction) => {
                let result = self
                    .client
                    .simulate_transaction(&transaction)
                    .await
                    .map_err(|e| TradingError::RpcError(e.to_string()))?;
                if let Some(err) = result.value.err {
                    return Err(TradingError::SimulationFailed(format!("{err:?}")));
                }
                Ok(())
            }
            Err(versioned_error) => {
                let transaction: Transaction =
                    bincode::deserialize(&tx_bytes).map_err(|legacy_error| {
                        TradingError::Internal(format!(
                            "Failed to deserialize transaction as versioned ({versioned_error}) or legacy ({legacy_error})"
                        ))
                    })?;
                self.simulate_transaction(&transaction).await
            }
        }
    }

    /// Send a signed transaction
    #[instrument(skip(self, transaction))]
    pub async fn send_transaction(
        &self,
        transaction: &Transaction,
    ) -> Result<String, TradingError> {
        debug!("Sending transaction");
        let signature = self
            .client
            .send_and_confirm_transaction(transaction)
            .await
            .map_err(|e| TradingError::TransactionFailed(e.to_string()))?;

        Ok(signature.to_string())
    }

    /// Get account info (for checking if accounts exist)
    #[instrument(skip(self), fields(address = %address))]
    pub async fn account_exists(&self, address: &Pubkey) -> Result<bool, TradingError> {
        debug!("Checking if account exists");
        match self.client.get_account(address).await {
            Ok(_) => Ok(true),
            Err(e) => {
                if e.to_string().contains("AccountNotFound") {
                    Ok(false)
                } else {
                    Err(TradingError::RpcError(e.to_string()))
                }
            }
        }
    }

    /// Check multiple accounts in a single RPC round-trip.
    #[instrument(skip(self, addresses), fields(account_count = addresses.len()))]
    pub async fn accounts_exist(&self, addresses: &[Pubkey]) -> Result<Vec<bool>, TradingError> {
        debug!("Checking if multiple accounts exist");

        let mut last_error = None;
        for client in std::iter::once(&self.client).chain(self.secondary_clients.iter()) {
            match client.get_multiple_accounts(addresses).await {
                Ok(accounts) => {
                    return Ok(accounts
                        .into_iter()
                        .map(|account| account.is_some())
                        .collect());
                }
                Err(error) => last_error = Some(error.to_string()),
            }
        }

        Err(TradingError::RpcError(last_error.unwrap_or_else(|| {
            "Failed to fetch multiple accounts".to_string()
        })))
    }

    /// Get raw account data
    #[instrument(skip(self), fields(address = %address))]
    pub async fn get_account_data(&self, address: &Pubkey) -> Result<Vec<u8>, TradingError> {
        debug!("Fetching account data");
        let account = self
            .client
            .get_account(address)
            .await
            .map_err(|e| TradingError::RpcError(e.to_string()))?;

        Ok(account.data)
    }

    /// Get account owner (the program that owns the account)
    ///
    /// This is useful for detecting which token program a mint uses
    /// (SPL Token vs Token-2022).
    #[instrument(skip(self), fields(address = %address))]
    pub async fn get_account_owner(&self, address: &Pubkey) -> Result<Pubkey, TradingError> {
        debug!("Fetching account owner");
        let account = self
            .client
            .get_account(address)
            .await
            .map_err(|e| TradingError::RpcError(e.to_string()))?;

        Ok(account.owner)
    }

    /// Fetch a confirmed transaction with meta using JSON encoding.
    #[instrument(skip(self), fields(signature = %signature))]
    pub async fn get_transaction_with_config(
        &self,
        signature: &str,
    ) -> Result<solana_transaction_status::EncodedConfirmedTransactionWithStatusMeta, TradingError>
    {
        use solana_sdk::signature::Signature;

        let sig = Signature::from_str(signature)
            .map_err(|e| TradingError::Internal(format!("Invalid signature: {e}")))?;

        let config = RpcTransactionConfig {
            encoding: Some(UiTransactionEncoding::JsonParsed),
            commitment: Some(self.config.commitment),
            max_supported_transaction_version: Some(0),
        };

        self.client
            .get_transaction_with_config(&sig, config)
            .await
            .map_err(|e| TradingError::RpcError(e.to_string()))
    }

    /// Send a raw base64-encoded signed transaction
    #[instrument(skip(self, tx_base64))]
    pub async fn send_raw_transaction(&self, tx_base64: &str) -> Result<String, TradingError> {
        self.broadcast_raw_transaction(tx_base64)
            .await
            .map(|result| result.signature)
    }

    #[instrument(skip(self, tx_base64))]
    pub async fn broadcast_raw_transaction(
        &self,
        tx_base64: &str,
    ) -> Result<BroadcastResult, TradingError> {
        self.broadcast_raw_transaction_with_ordering(tx_base64, None)
            .await
    }

    #[instrument(skip(self, tx_base64, rail_ordering))]
    pub async fn broadcast_raw_transaction_with_ordering(
        &self,
        tx_base64: &str,
        rail_ordering: Option<BroadcastRailOrdering>,
    ) -> Result<BroadcastResult, TradingError> {
        use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};

        debug!("Decoding and sending raw transaction");

        // Decode base64 to bytes
        let tx_bytes = BASE64
            .decode(tx_base64)
            .map_err(|e| TradingError::Internal(format!("Failed to decode transaction: {e}")))?;

        // Send with skip_preflight to avoid simulation issues between different RPC nodes
        let send_config = solana_client::rpc_config::RpcSendTransactionConfig {
            skip_preflight: true,
            preflight_commitment: Some(solana_commitment_config::CommitmentLevel::Confirmed),
            max_retries: Some(0),
            ..Default::default()
        };
        match bincode::deserialize::<VersionedTransaction>(&tx_bytes) {
            Ok(transaction) => {
                debug!("Sending versioned transaction");
                let expected_signature = transaction
                    .signatures
                    .first()
                    .map(ToString::to_string)
                    .filter(|signature| !signature.is_empty());
                self.broadcast_versioned_transaction(
                    &transaction,
                    send_config,
                    tx_base64,
                    rail_ordering.clone(),
                )
                .await
                .map(|mut result| {
                    if result.signature.is_empty() {
                        if let Some(signature) = expected_signature {
                            result.signature = signature;
                        }
                    }
                    result
                })
            }
            Err(versioned_error) => {
                let transaction: Transaction = bincode::deserialize(&tx_bytes).map_err(|legacy_error| {
                    TradingError::Internal(format!(
                        "Failed to deserialize transaction as versioned ({versioned_error}) or legacy ({legacy_error})"
                    ))
                })?;
                debug!("Sending legacy transaction");
                let expected_signature = transaction
                    .signatures
                    .first()
                    .map(ToString::to_string)
                    .filter(|signature| !signature.is_empty());
                self.broadcast_legacy_transaction(
                    &transaction,
                    send_config,
                    tx_base64,
                    rail_ordering,
                )
                .await
                .map(|mut result| {
                    if result.signature.is_empty() {
                        if let Some(signature) = expected_signature {
                            result.signature = signature;
                        }
                    }
                    result
                })
            }
        }
    }

    async fn broadcast_versioned_transaction(
        &self,
        transaction: &VersionedTransaction,
        send_config: solana_client::rpc_config::RpcSendTransactionConfig,
        tx_base64: &str,
        rail_ordering: Option<BroadcastRailOrdering>,
    ) -> Result<BroadcastResult, TradingError> {
        let transaction = transaction.clone();
        let expected_signature = transaction
            .signatures
            .first()
            .map(ToString::to_string)
            .filter(|signature| !signature.is_empty());
        self.broadcast_transaction_hedged(
            move |client, send_config| {
                let transaction = transaction.clone();
                async move {
                    client
                        .send_transaction_with_config(&transaction, send_config)
                        .await
                }
            },
            send_config,
            tx_base64,
            expected_signature,
            rail_ordering,
        )
        .await
    }

    async fn broadcast_legacy_transaction(
        &self,
        transaction: &Transaction,
        send_config: solana_client::rpc_config::RpcSendTransactionConfig,
        tx_base64: &str,
        rail_ordering: Option<BroadcastRailOrdering>,
    ) -> Result<BroadcastResult, TradingError> {
        let transaction = transaction.clone();
        let expected_signature = transaction
            .signatures
            .first()
            .map(ToString::to_string)
            .filter(|signature| !signature.is_empty());
        self.broadcast_transaction_hedged(
            move |client, send_config| {
                let transaction = transaction.clone();
                async move {
                    client
                        .send_transaction_with_config(&transaction, send_config)
                        .await
                }
            },
            send_config,
            tx_base64,
            expected_signature,
            rail_ordering,
        )
        .await
    }

    async fn broadcast_transaction_hedged<F, Fut>(
        &self,
        rpc_submitter: F,
        send_config: solana_client::rpc_config::RpcSendTransactionConfig,
        tx_base64: &str,
        expected_signature: Option<String>,
        rail_ordering: Option<BroadcastRailOrdering>,
    ) -> Result<BroadcastResult, TradingError>
    where
        F: Fn(Arc<RpcClient>, solana_client::rpc_config::RpcSendTransactionConfig) -> Fut
            + Send
            + Sync
            + 'static,
        Fut: std::future::Future<
                Output = Result<
                    solana_sdk::signature::Signature,
                    solana_client::client_error::ClientError,
                >,
            > + Send
            + 'static,
    {
        let timeout_ms = self.config.rpc_send_timeout_ms;
        let hedge_stagger_ms = self.config.rpc_send_hedge_stagger_ms;
        let mut join_set = JoinSet::new();
        let mut attempts = Vec::new();
        let rpc_submitter = Arc::new(rpc_submitter);
        let http_client = self.http_client.clone();
        let jito_block_engine_urls = self.config.jito_block_engine_urls.clone();
        let jito_auth_uuid = self.config.jito_auth_uuid.clone();
        let expected_signature_for_jito = expected_signature.clone();

        let rpc_rails = std::iter::once(("rpc_primary".to_string(), self.client.clone()))
            .chain(
                self.secondary_clients
                    .iter()
                    .enumerate()
                    .map(|(index, client)| {
                        (format!("rpc_secondary_{}", index + 1), client.clone())
                    }),
            )
            .collect::<HashMap<_, _>>();
        let default_rail_order = std::iter::once("rpc_primary".to_string())
            .chain(
                self.secondary_clients
                    .iter()
                    .enumerate()
                    .map(|(index, _)| format!("rpc_secondary_{}", index + 1)),
            )
            .chain(
                (self.config.jito_send_enabled && !self.config.jito_block_engine_urls.is_empty())
                    .then_some("jito_bundle".to_string()),
            )
            .collect::<Vec<_>>();
        let include_jito = rail_ordering
            .as_ref()
            .map(|ordering| ordering.include_jito)
            .unwrap_or(true);
        let rail_order = rail_ordering
            .as_ref()
            .filter(|ordering| !ordering.ordered_rails.is_empty())
            .map(|ordering| ordering.ordered_rails.clone())
            .unwrap_or(default_rail_order);
        let jito_rail_enabled = include_jito
            && self.config.jito_send_enabled
            && !self.config.jito_block_engine_urls.is_empty()
            && rail_order.iter().any(|rail| rail == "jito_bundle");

        for (index, rail_name) in rail_order.into_iter().enumerate() {
            if rail_name == "jito_bundle" {
                if !include_jito
                    || !self.config.jito_send_enabled
                    || self.config.jito_block_engine_urls.is_empty()
                {
                    continue;
                }
                let tx_base64 = tx_base64.to_string();
                let http_client = http_client.clone();
                let jito_block_engine_urls = jito_block_engine_urls.clone();
                let jito_auth_uuid = jito_auth_uuid.clone();
                let expected_signature = expected_signature_for_jito.clone();
                join_set.spawn(async move {
                    if hedge_stagger_ms > 0 && index > 0 {
                        tokio::time::sleep(Duration::from_millis(
                            hedge_stagger_ms.saturating_mul(index as u64),
                        ))
                        .await;
                    }
                    let started = Instant::now();
                    match tokio::time::timeout(
                        Duration::from_millis(timeout_ms),
                        Self::send_jito_bundle_with_client(
                            http_client,
                            jito_block_engine_urls,
                            jito_auth_uuid,
                            &tx_base64,
                        ),
                    )
                    .await
                    {
                        Ok(Ok(bundle)) => {
                            let Some(signature) = expected_signature.clone() else {
                                return Err(BroadcastAttemptResult {
                                    rail: "jito_bundle".to_string(),
                                    duration_ms: started.elapsed().as_millis() as u64,
                                    outcome:
                                        "Missing expected signature for Jito bundle submission"
                                            .to_string(),
                                });
                            };
                            Ok(BroadcastSuccess {
                                rail: "jito_bundle".to_string(),
                                signature: signature.clone(),
                                attempt: BroadcastAttemptResult {
                                    rail: "jito_bundle".to_string(),
                                    duration_ms: started.elapsed().as_millis() as u64,
                                    outcome: signature,
                                },
                                jito_bundle_id: Some(bundle.bundle_id),
                                jito_accepted_at_ms: Some(bundle.accepted_at_ms),
                                jito_retry_count: bundle.retry_count,
                                jito_retry_reasons: bundle.retry_reasons,
                            })
                        }
                        Ok(Err(error)) => Err(BroadcastAttemptResult {
                            rail: "jito_bundle".to_string(),
                            duration_ms: started.elapsed().as_millis() as u64,
                            outcome: error.to_string(),
                        }),
                        Err(_) => Err(BroadcastAttemptResult {
                            rail: "jito_bundle".to_string(),
                            duration_ms: started.elapsed().as_millis() as u64,
                            outcome: format!("timeout_after_{}ms", timeout_ms),
                        }),
                    }
                });
                continue;
            }

            let Some(client) = rpc_rails.get(&rail_name).cloned() else {
                continue;
            };
            let send_config = send_config;
            let rpc_submitter = rpc_submitter.clone();
            join_set.spawn(async move {
                if hedge_stagger_ms > 0 && index > 0 {
                    tokio::time::sleep(Duration::from_millis(
                        hedge_stagger_ms.saturating_mul(index as u64),
                    ))
                    .await;
                }
                let started = Instant::now();
                let outcome = tokio::time::timeout(
                    Duration::from_millis(timeout_ms),
                    rpc_submitter(client, send_config),
                )
                .await;
                match outcome {
                    Ok(Ok(signature)) => Ok(BroadcastSuccess {
                        rail: rail_name.clone(),
                        signature: signature.to_string(),
                        attempt: BroadcastAttemptResult {
                            rail: rail_name,
                            duration_ms: started.elapsed().as_millis() as u64,
                            outcome: signature.to_string(),
                        },
                        jito_bundle_id: None,
                        jito_accepted_at_ms: None,
                        jito_retry_count: 0,
                        jito_retry_reasons: Vec::new(),
                    }),
                    Ok(Err(error)) => Err(BroadcastAttemptResult {
                        rail: rail_name,
                        duration_ms: started.elapsed().as_millis() as u64,
                        outcome: error.to_string(),
                    }),
                    Err(_) => Err(BroadcastAttemptResult {
                        rail: rail_name,
                        duration_ms: started.elapsed().as_millis() as u64,
                        outcome: format!("timeout_after_{}ms", timeout_ms),
                    }),
                }
            });
        }

        let mut jito_success = None;
        while let Some(result) = join_set.join_next().await {
            match result {
                Ok(Ok(success)) => {
                    attempts.push(success.attempt.clone());
                    if success.rail == "jito_bundle" {
                        tracing::info!(
                            signature = %success.signature,
                            jito_bundle_id = ?success.jito_bundle_id,
                            "Jito bundle accepted; awaiting RPC hedge completion before finalizing broadcast rail"
                        );
                        jito_success = Some(success);
                        continue;
                    }
                    let jito_success = if jito_rail_enabled {
                        let jito_ack_grace_ms = std::env::var("TRADING_JITO_ACK_GRACE_MS")
                            .ok()
                            .and_then(|value| value.parse::<u64>().ok())
                            .unwrap_or(125);
                        collect_jito_acceptance_with_grace(
                            &mut join_set,
                            &mut attempts,
                            jito_success.take(),
                            jito_ack_grace_ms,
                        )
                        .await
                    } else {
                        jito_success.take()
                    };
                    join_set.abort_all();
                    let result = build_broadcast_result(success, attempts, jito_success);
                    tracing::info!(
                        signature = %result.signature,
                        accepted_rail = %result.accepted_rail,
                        jito_bundle_id = ?result.jito_bundle_id,
                        "Raw transaction sent successfully"
                    );
                    return Ok(result);
                }
                Ok(Err(attempt)) => attempts.push(attempt),
                Err(error) => attempts.push(BroadcastAttemptResult {
                    rail: "join_error".to_string(),
                    duration_ms: 0,
                    outcome: error.to_string(),
                }),
            }
        }

        join_set.abort_all();

        if let Some(success) = jito_success {
            tracing::info!(
                signature = %success.signature,
                jito_bundle_id = ?success.jito_bundle_id,
                "Raw transaction fell back to Jito-only acceptance after RPC hedges did not succeed"
            );
            return Ok(build_broadcast_result(success, attempts, None));
        }

        Err(TradingError::TransactionFailed(format!(
            "Failed to send transaction: {}",
            attempts
                .iter()
                .map(|attempt| format!("{}={}", attempt.rail, attempt.outcome))
                .collect::<Vec<_>>()
                .join(", ")
        )))
    }

    async fn send_jito_bundle_with_client(
        http_client: HttpClient,
        jito_block_engine_urls: Vec<String>,
        jito_auth_uuid: Option<String>,
        tx_base64: &str,
    ) -> Result<JitoBundleSendResult, TradingError> {
        let mut last_error = None;
        let max_attempts = std::env::var("TRADING_JITO_RETRY_MAX_ATTEMPTS")
            .ok()
            .and_then(|value| value.parse::<u32>().ok())
            .unwrap_or(2)
            .max(1);
        let retry_delay_ms = std::env::var("TRADING_JITO_RETRY_DELAY_MS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(25);
        let mut retry_reasons = Vec::new();

        for attempt in 0..max_attempts {
            for base_url in &jito_block_engine_urls {
                let url = format!("{}/api/v1/bundles", base_url.trim_end_matches('/'));
                let mut request = http_client.post(&url).json(&json!({
                    "id": 1,
                    "jsonrpc": "2.0",
                    "method": "sendBundle",
                    "params": [
                        [tx_base64],
                        {
                            "encoding": "base64"
                        }
                    ]
                }));
                if let Some(auth_uuid) = jito_auth_uuid.as_ref() {
                    request = request.header("x-jito-auth", auth_uuid);
                }

                match request.send().await {
                    Ok(response) if response.status().is_success() => {
                        let payload = response.json::<serde_json::Value>().await.map_err(|e| {
                            TradingError::RpcError(format!("Invalid Jito response: {e}"))
                        })?;
                        if let Some(bundle_id) =
                            payload.get("result").and_then(serde_json::Value::as_str)
                        {
                            let accepted_at_ms = chrono::Utc::now().timestamp_millis();
                            tracing::info!(
                                bundle_id = %bundle_id,
                                attempt = attempt + 1,
                                "Raw transaction bundle accepted via Jito block-engine"
                            );
                            return Ok(JitoBundleSendResult {
                                bundle_id: bundle_id.to_string(),
                                accepted_at_ms,
                                retry_count: attempt,
                                retry_reasons,
                            });
                        }
                        last_error = Some("Jito bundle response missing result".to_string());
                    }
                    Ok(response) => {
                        let status = response.status();
                        last_error = Some(format!("Jito HTTP {}", status));
                        if status.as_u16() == 429 || status.is_server_error() {
                            retry_reasons.push(format!("attempt_{}_{}", attempt + 1, status));
                            continue;
                        }
                    }
                    Err(error) => {
                        last_error = Some(error.to_string());
                        retry_reasons.push(format!("attempt_{}_transport_error", attempt + 1));
                        continue;
                    }
                }
            }
            if attempt + 1 < max_attempts {
                tokio::time::sleep(Duration::from_millis(retry_delay_ms)).await;
            }
        }

        Err(TradingError::RpcError(last_error.unwrap_or_else(|| {
            "Jito block-engine bundle send failed".to_string()
        })))
    }

    /// Confirm a transaction signature with timeout
    ///
    /// Polls the RPC for transaction status until confirmed or timeout.
    /// Returns Ok(true) if confirmed, Err on failure or timeout.
    #[instrument(skip(self), fields(signature = %signature))]
    pub async fn confirm_transaction(
        &self,
        signature: &str,
        timeout_secs: u64,
    ) -> Result<bool, TradingError> {
        self.confirm_transaction_observed(signature, timeout_secs)
            .await
            .map(|_| true)
    }

    #[instrument(skip(self), fields(signature = %signature))]
    pub async fn confirm_transaction_observed(
        &self,
        signature: &str,
        timeout_secs: u64,
    ) -> Result<ConfirmationObservation, TradingError> {
        use solana_sdk::signature::Signature;
        use std::str::FromStr;

        let sig = Signature::from_str(signature)
            .map_err(|e| TradingError::Internal(format!("Invalid signature: {e}")))?;

        let start = std::time::Instant::now();
        let timeout = std::time::Duration::from_secs(timeout_secs);

        debug!(timeout_secs, "Starting transaction confirmation polling");

        loop {
            if start.elapsed() > timeout {
                tracing::warn!(
                    signature = %signature,
                    elapsed_ms = start.elapsed().as_millis(),
                    "Transaction confirmation timeout"
                );
                return Err(TradingError::TransactionFailed(
                    "Confirmation timeout".into(),
                ));
            }

            let mut saw_rpc_error = false;
            for (idx, client) in std::iter::once(&self.client)
                .chain(self.secondary_clients.iter())
                .enumerate()
            {
                match client.get_signature_status(&sig).await {
                    Ok(Some(status)) => {
                        if status.is_ok() {
                            let rpc_source = if idx == 0 {
                                self.config.rpc_url.clone()
                            } else {
                                self.config
                                    .secondary_rpc_urls
                                    .get(idx - 1)
                                    .cloned()
                                    .unwrap_or_else(|| format!("secondary_rpc_{idx}"))
                            };
                            tracing::info!(
                                signature = %signature,
                                elapsed_ms = start.elapsed().as_millis(),
                                "Transaction confirmed successfully"
                            );
                            return Ok(ConfirmationObservation {
                                detected_at_ms: chrono::Utc::now().timestamp_millis(),
                                rpc_source,
                            });
                        } else if let Err(e) = status {
                            tracing::error!(
                                signature = %signature,
                                error = ?e,
                                "Transaction failed on-chain"
                            );
                            return Err(TradingError::TransactionFailed(format!(
                                "Transaction failed: {e:?}",
                            )));
                        }
                    }
                    Ok(None) => {}
                    Err(e) => {
                        saw_rpc_error = true;
                        tracing::warn!(
                            signature = %signature,
                            error = %e,
                            "RPC error checking confirmation, trying fallback..."
                        );
                    }
                }
            }

            if saw_rpc_error {
                tokio::time::sleep(tokio::time::Duration::from_millis(250)).await;
            } else {
                debug!(signature = %signature, "Transaction not yet processed, polling...");
                tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
            }
        }
    }

    /// Get statuses for a batch of transaction signatures.
    pub async fn get_signature_statuses(
        &self,
        signatures: &[String],
    ) -> Result<Vec<Option<solana_transaction_status::TransactionStatus>>, TradingError> {
        use solana_sdk::signature::Signature;
        use std::str::FromStr;

        let mut parsed = Vec::with_capacity(signatures.len());
        for sig_str in signatures {
            let sig = Signature::from_str(sig_str)
                .map_err(|e| TradingError::Internal(format!("Invalid signature: {e}")))?;
            parsed.push(sig);
        }

        let mut last_error = None;
        for client in std::iter::once(&self.client).chain(self.secondary_clients.iter()) {
            match client.get_signature_statuses_with_history(&parsed).await {
                Ok(response) => return Ok(response.value),
                Err(error) => last_error = Some(error.to_string()),
            }
        }

        Err(TradingError::RpcError(last_error.unwrap_or_else(|| {
            "Failed to fetch signature statuses".to_string()
        })))
    }

    /// Get the configured commitment level.
    pub fn commitment(&self) -> CommitmentConfig {
        self.config.commitment
    }
}

fn build_broadcast_result(
    success: BroadcastSuccess,
    attempts: Vec<BroadcastAttemptResult>,
    jito_success: Option<BroadcastSuccess>,
) -> BroadcastResult {
    let jito_bundle_id = success.jito_bundle_id.clone().or_else(|| {
        jito_success
            .as_ref()
            .and_then(|value| value.jito_bundle_id.clone())
    });
    let jito_accepted_at_ms = success.jito_accepted_at_ms.or_else(|| {
        jito_success
            .as_ref()
            .and_then(|value| value.jito_accepted_at_ms)
    });
    let jito_retry_count = if success.jito_retry_count > 0 {
        success.jito_retry_count
    } else {
        jito_success
            .as_ref()
            .map(|value| value.jito_retry_count)
            .unwrap_or(0)
    };
    let jito_retry_reasons = if !success.jito_retry_reasons.is_empty() {
        success.jito_retry_reasons.clone()
    } else {
        jito_success
            .as_ref()
            .map(|value| value.jito_retry_reasons.clone())
            .unwrap_or_default()
    };

    BroadcastResult {
        signature: success.signature,
        accepted_rail: success.rail,
        attempts,
        jito_bundle_id,
        jito_accepted_at_ms,
        jito_retry_count,
        jito_retry_reasons,
    }
}

async fn collect_jito_acceptance_with_grace(
    join_set: &mut JoinSet<Result<BroadcastSuccess, BroadcastAttemptResult>>,
    attempts: &mut Vec<BroadcastAttemptResult>,
    mut jito_success: Option<BroadcastSuccess>,
    grace_ms: u64,
) -> Option<BroadcastSuccess> {
    if grace_ms == 0 || jito_success.is_some() {
        return jito_success;
    }

    let deadline = Instant::now() + Duration::from_millis(grace_ms);
    loop {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        let remaining = deadline.saturating_duration_since(now);
        match tokio::time::timeout(remaining, join_set.join_next()).await {
            Ok(Some(Ok(Ok(success)))) => {
                attempts.push(success.attempt.clone());
                if success.rail == "jito_bundle" {
                    tracing::info!(
                        signature = %success.signature,
                        jito_bundle_id = ?success.jito_bundle_id,
                        "Captured Jito bundle acceptance during RPC winner grace window"
                    );
                    jito_success = Some(success);
                    break;
                }
            }
            Ok(Some(Ok(Err(attempt)))) => attempts.push(attempt),
            Ok(Some(Err(error))) => attempts.push(BroadcastAttemptResult {
                rail: "join_error".to_string(),
                duration_ms: 0,
                outcome: error.to_string(),
            }),
            Ok(None) | Err(_) => break,
        }
    }

    jito_success
}

fn prioritization_fee_cache_key(writable_accounts: &[Pubkey]) -> String {
    let mut keys = writable_accounts
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    keys.sort();
    keys.dedup();
    keys.join(",")
}

fn build_prioritization_fee_estimate(
    samples: &[RpcPrioritizationFee],
) -> Option<PrioritizationFeeEstimate> {
    let mut fees = samples
        .iter()
        .map(|sample| sample.prioritization_fee)
        .filter(|fee| *fee > 0)
        .collect::<Vec<_>>();
    if fees.is_empty() {
        return None;
    }

    fees.sort_unstable();
    Some(PrioritizationFeeEstimate {
        p75_micro_lamports: percentile_value(&fees, 75),
        p90_micro_lamports: percentile_value(&fees, 90),
        sample_count: fees.len(),
        fetched_at_ms: chrono::Utc::now().timestamp_millis(),
    })
}

fn percentile_value(sorted_fees: &[u64], percentile: usize) -> u64 {
    if sorted_fees.is_empty() {
        return 0;
    }

    let index = ((sorted_fees.len() - 1) * percentile) / 100;
    sorted_fees[index]
}

#[cfg(test)]
mod fee_oracle_tests {
    use super::{
        build_prioritization_fee_estimate, percentile_value, prioritization_fee_cache_key,
    };
    use solana_rpc_client_api::response::RpcPrioritizationFee;
    use solana_sdk::pubkey::Pubkey;

    #[test]
    fn prioritization_fee_percentiles_pick_expected_samples() {
        let estimate = build_prioritization_fee_estimate(&[
            RpcPrioritizationFee {
                slot: 1,
                prioritization_fee: 100,
            },
            RpcPrioritizationFee {
                slot: 2,
                prioritization_fee: 200,
            },
            RpcPrioritizationFee {
                slot: 3,
                prioritization_fee: 300,
            },
            RpcPrioritizationFee {
                slot: 4,
                prioritization_fee: 400,
            },
        ])
        .expect("estimate expected");

        assert_eq!(estimate.p75_micro_lamports, 300);
        assert_eq!(estimate.p90_micro_lamports, 300);
        assert_eq!(estimate.sample_count, 4);
    }

    #[test]
    fn prioritization_fee_cache_key_is_stable_and_deduped() {
        let first = Pubkey::new_unique();
        let second = Pubkey::new_unique();
        let key = prioritization_fee_cache_key(&[second, first, second]);
        let expected = vec![first.to_string(), second.to_string()].join(",");
        assert_eq!(key, expected);
    }

    #[test]
    fn percentile_value_handles_bounds() {
        assert_eq!(percentile_value(&[100], 90), 100);
        assert_eq!(percentile_value(&[100, 200, 300, 400], 75), 300);
    }
}

impl std::fmt::Debug for SolanaClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SolanaClient")
            .field("rpc_url", &self.config.rpc_url)
            .field("secondary_rpc_count", &self.config.secondary_rpc_urls.len())
            .field("commitment", &self.config.commitment)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_config_default() {
        let config = SolanaClientConfig::default();
        assert!(config.rpc_url.contains("mainnet"));
        assert_eq!(config.default_priority_fee, 10_000);
        assert!(config.jito_block_engine_urls.is_empty());
        assert!(config.jito_auth_uuid.is_none());
        assert!(config.jito_bundle_only);
    }

    #[test]
    fn build_broadcast_result_preserves_jito_metadata_when_rpc_hedge_wins() {
        let attempts = vec![
            BroadcastAttemptResult {
                rail: "jito_bundle".to_string(),
                duration_ms: 10,
                outcome: "sig-1".to_string(),
            },
            BroadcastAttemptResult {
                rail: "rpc_primary".to_string(),
                duration_ms: 35,
                outcome: "sig-1".to_string(),
            },
        ];
        let jito_success = BroadcastSuccess {
            rail: "jito_bundle".to_string(),
            signature: "sig-1".to_string(),
            attempt: attempts[0].clone(),
            jito_bundle_id: Some("bundle-1".to_string()),
            jito_accepted_at_ms: Some(1234),
            jito_retry_count: 1,
            jito_retry_reasons: vec!["attempt_1_429".to_string()],
        };
        let rpc_success = BroadcastSuccess {
            rail: "rpc_primary".to_string(),
            signature: "sig-1".to_string(),
            attempt: attempts[1].clone(),
            jito_bundle_id: None,
            jito_accepted_at_ms: None,
            jito_retry_count: 0,
            jito_retry_reasons: Vec::new(),
        };

        let result = build_broadcast_result(rpc_success, attempts, Some(jito_success));

        assert_eq!(result.accepted_rail, "rpc_primary");
        assert_eq!(result.jito_bundle_id.as_deref(), Some("bundle-1"));
        assert_eq!(result.jito_accepted_at_ms, Some(1234));
        assert_eq!(result.jito_retry_count, 1);
        assert_eq!(result.jito_retry_reasons, vec!["attempt_1_429".to_string()]);
    }

    #[tokio::test]
    async fn collect_jito_acceptance_with_grace_captures_late_jito_success() {
        let mut join_set = JoinSet::new();
        join_set.spawn(async {
            tokio::time::sleep(Duration::from_millis(10)).await;
            Ok(BroadcastSuccess {
                rail: "jito_bundle".to_string(),
                signature: "sig-1".to_string(),
                attempt: BroadcastAttemptResult {
                    rail: "jito_bundle".to_string(),
                    duration_ms: 10,
                    outcome: "sig-1".to_string(),
                },
                jito_bundle_id: Some("bundle-1".to_string()),
                jito_accepted_at_ms: Some(1234),
                jito_retry_count: 0,
                jito_retry_reasons: Vec::new(),
            })
        });

        let mut attempts = Vec::new();
        let result =
            collect_jito_acceptance_with_grace(&mut join_set, &mut attempts, None, 100).await;

        assert_eq!(attempts.len(), 1);
        assert_eq!(
            result.as_ref().map(|value| value.rail.as_str()),
            Some("jito_bundle")
        );
        assert_eq!(
            result.and_then(|value| value.jito_accepted_at_ms),
            Some(1234)
        );
    }
}
