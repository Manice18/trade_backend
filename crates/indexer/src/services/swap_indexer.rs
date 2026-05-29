use std::collections::HashMap;
use std::ops::Mul;
use std::sync::Arc;

use anyhow::Result;
use futures::{sink::SinkExt, stream::StreamExt};
use rust_decimal::{prelude::FromPrimitive, Decimal};
use solana_sdk::pubkey::Pubkey;
use tokio::sync::RwLock;
use tracing::{error, info, warn};
use {
    yellowstone_grpc_client::{GeyserGrpcClient, Interceptor},
    yellowstone_grpc_proto::prelude::{
        subscribe_request_filter_accounts_filter::Filter,
        subscribe_request_filter_accounts_filter_memcmp, subscribe_update, CommitmentLevel,
        SubscribeRequest, SubscribeRequestAccountsDataSlice, SubscribeRequestFilterAccounts,
        SubscribeRequestFilterAccountsFilter, SubscribeRequestFilterAccountsFilterMemcmp,
        SubscribeRequestFilterTransactions,
    },
};

use crate::utils::math::{calculate_bonding_curve_progress, get_token_price_from_sqrt_price};
use crate::{parse::parse_swap::parse_swap_instruction, utils::constants::SWAP_DISCRIMINATOR};
use crate::{
    parse::parse_virtual_pool::decode_virtual_pool,
    services::trade_amounts::{
        calculate_trade_amounts as calculate_trade_amounts_exact,
        determine_transaction_type as determine_transaction_type_exact,
        extract_token_mint as extract_token_mint_exact, TokenBalanceEntry,
    },
    utils::math::get_market_cap_from_sqrt_price,
};

use trading_stream::{RedpandaConfig, TradeEvent, TradeProducer, TradeType};

/// Default SOL/USD price when not available
const DEFAULT_SOL_USD_PRICE: f64 = 140.0;
const VIRTUAL_POOL_DISCRIMINATOR: [u8; 8] = [213, 224, 5, 209, 98, 69, 119, 92];
const BASE_MINT_SLICE_OFFSET: u64 = 136;
const BASE_MINT_SLICE_LENGTH: u64 = 32;
const RESERVES_SLICE_OFFSET: u64 = 232;
const RESERVES_SLICE_LENGTH: u64 = 16;
const SQRT_PRICE_SLICE_OFFSET: u64 = 280;
const SQRT_PRICE_SLICE_LENGTH: u64 = 16;
const VIRTUAL_POOL_SLICE_DATA_LENGTH: usize =
    (BASE_MINT_SLICE_LENGTH + RESERVES_SLICE_LENGTH + SQRT_PRICE_SLICE_LENGTH) as usize;

type TokenBalanceRow = TokenBalanceEntry;
type TokenBalances = (Vec<TokenBalanceRow>, Vec<TokenBalanceRow>);

#[derive(Debug, Clone)]
struct VirtualPoolProjection {
    base_mint: String,
    base_reserve: u64,
    quote_reserve: u64,
    sqrt_price: u128,
}

#[derive(Clone)]
struct PendingSwap {
    tx_hash: String,
    token_mint: String,
    transaction_type: String,
    user_address: String,
    user_spend_sol: Decimal,
    user_spend_token: Decimal,
    observed_slot: u64,
}

fn take_oldest_pending_swap_for_token(
    pending_transactions: &mut HashMap<String, PendingSwap>,
    token_mint: &str,
) -> Option<PendingSwap> {
    let tx_hash = pending_transactions
        .iter()
        .filter(|(_, swap)| swap.token_mint == token_mint)
        .min_by_key(|(_, swap)| swap.observed_slot)
        .map(|(tx_hash, _)| tx_hash.clone())?;

    pending_transactions.remove(&tx_hash)
}

/// Indexer for Swap (Buy/Sell) transactions
/// All trade data is written via Redpanda → Transformer pipeline
/// This indexer only produces TradeEvents to Redpanda
#[derive(Clone)]
pub struct SwapIndexer {
    migrator_keeper: Option<migrator::MigratorKeeper>,
    stream_fun_config_address: String,
    default_migration_threshold: u64,
    initial_total_supply: u64,
    // Trading stream: produces TradeEvents to Redpanda
    trade_producer: TradeProducer,
    // SOL/USD price for historical price calculations
    sol_usd_price: Arc<RwLock<f64>>,
}

#[derive(Debug, Clone)]
pub struct ProcessSwapTransactionParams {
    pub transaction_hash: String,
    pub token_mint: String,
    pub transaction_type: String, // "buy" or "sell"
    pub current_price_in_sol: f64,
    pub user_spend_sol: Decimal,
    pub user_spend_token: Decimal,
    pub base_reserve: u64,
    pub quote_reserve: u64,
    pub user_address: String,
    pub virtual_pool: String,
    pub config: String,
    pub bonding_curve_progress: f64,
    pub market_cap: f64,
}

impl SwapIndexer {
    /// Create a new SwapIndexer
    ///
    /// # Panics
    /// Panics if TradeProducer cannot be initialized (Redpanda connection required)
    pub fn new(
        stream_fun_config_address: String,
        default_migration_threshold: u64,
        initial_total_supply: u64,
    ) -> Self {
        // Initialize Redpanda producer (required - all data flows through transformer)
        let redpanda_config = RedpandaConfig::from_env();
        let trade_producer = TradeProducer::new(&redpanda_config)
            .expect("Failed to initialize TradeProducer - Redpanda connection is required");

        info!("TradeProducer initialized successfully - all trades will flow through Redpanda -> Transformer");

        Self {
            migrator_keeper: None,
            stream_fun_config_address,
            default_migration_threshold,
            initial_total_supply,
            trade_producer,
            sol_usd_price: Arc::new(RwLock::new(DEFAULT_SOL_USD_PRICE)),
        }
    }

    /// Set the migrator keeper for threshold monitoring
    pub fn with_migrator_keeper(mut self, keeper: Option<migrator::MigratorKeeper>) -> Self {
        self.migrator_keeper = keeper;
        self
    }

    /// Set the SOL/USD price reference for recording historical prices
    pub fn with_sol_usd_price(mut self, price: Arc<RwLock<f64>>) -> Self {
        self.sol_usd_price = price;
        self
    }

    /// Get the current SOL/USD price
    pub async fn get_sol_usd_price(&self) -> f64 {
        *self.sol_usd_price.read().await
    }

    /// Process a Swap (Buy/Sell) transaction
    /// Produces TradeEvent to Redpanda - all data writes happen via Transformer
    pub async fn process_swap_transaction(
        &self,
        params: ProcessSwapTransactionParams,
    ) -> Result<()> {
        let ts_ms = chrono::Utc::now().timestamp_millis();

        // Get current SOL/USD price for historical recording
        let sol_usd_price = self.get_sol_usd_price().await;

        // Create trade event for Redpanda
        let event = TradeEvent {
            event_id: uuid::Uuid::new_v4(),
            order_id: None, // On-chain trades don't have frontend order_id (Phase 1)
            timestamp_ms: ts_ms,
            token_mint: params.token_mint.clone(),
            transaction_hash: params.transaction_hash.clone(),
            transaction_type: if params.transaction_type == "buy" {
                TradeType::Buy
            } else {
                TradeType::Sell
            },
            price_sol: Decimal::from_f64(params.current_price_in_sol).unwrap_or_default(),
            amount_sol: params.user_spend_sol,
            amount_token: params.user_spend_token,
            user_address: params.user_address.clone(),
            virtual_pool: params.virtual_pool.clone(),
            bonding_curve_progress: Decimal::from_f64(params.bonding_curve_progress)
                .unwrap_or_default(),
            market_cap: Decimal::from_f64(params.market_cap).unwrap_or_default(),
            quote_reserve: if params.quote_reserve > 0 {
                Some(Decimal::from(params.quote_reserve))
            } else {
                None
            },
            sol_usd_price: Some(
                Decimal::from_f64(sol_usd_price)
                    .unwrap_or(Decimal::from(DEFAULT_SOL_USD_PRICE as i64)),
            ),
        };

        // Produce to Redpanda (required - transformer handles all data writes)
        self.trade_producer.send(&event).await.map_err(|e| {
            error!(?e, token_mint = %params.token_mint, "Failed to produce trade event to Redpanda");
            e
        })?;

        // Check migration threshold after swap
        // Spawn as background task to avoid blocking swap processing
        // if let Some(ref keeper) = self.migrator_keeper {
        //     let keeper = keeper.clone();
        //     let token_mint = params.token_mint.clone();
        //     let transaction_hash = params.transaction_hash.clone();
        //     let virtual_pool = params.virtual_pool.clone();
        //     let config = params.config.clone();
        //     let base_reserve = params.base_reserve;
        //     let quote_reserve = params.quote_reserve;
        //     let market_cap = params.market_cap;
        //     tokio::spawn(async move {
        //         if let Err(e) = keeper
        //             .check_threshold_after_swap(
        //                 &token_mint,
        //                 &transaction_hash,
        //                 base_reserve,
        //                 quote_reserve,
        //                 &virtual_pool,
        //                 &config,
        //                 market_cap,
        //             )
        //             .await
        //         {
        //             warn!(
        //                 "Failed to check migration threshold for token {}: {}",
        //                 token_mint, e
        //             );
        //         }
        //     });
        // }

        Ok(())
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
    }

    fn extract_pre_post_token_balances(
        &self,
        tx: &yellowstone_grpc_proto::geyser::SubscribeUpdateTransaction,
    ) -> TokenBalances {
        let pre = tx
            .transaction
            .as_ref()
            .and_then(|t| t.meta.as_ref())
            .map(|meta| {
                meta.pre_token_balances
                    .iter()
                    .map(|b| {
                        let (amount_raw, decimals) = b
                            .ui_token_amount
                            .as_ref()
                            .map(|u| (u.amount.parse::<i128>().unwrap_or(0), u.decimals as u8))
                            .unwrap_or((0, 0));
                        TokenBalanceEntry::new(
                            b.mint.clone(),
                            b.owner.clone(),
                            amount_raw,
                            decimals,
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();

        let post = tx
            .transaction
            .as_ref()
            .and_then(|t| t.meta.as_ref())
            .map(|meta| {
                meta.post_token_balances
                    .iter()
                    .map(|b| {
                        let (amount_raw, decimals) = b
                            .ui_token_amount
                            .as_ref()
                            .map(|u| (u.amount.parse::<i128>().unwrap_or(0), u.decimals as u8))
                            .unwrap_or((0, 0));
                        TokenBalanceEntry::new(
                            b.mint.clone(),
                            b.owner.clone(),
                            amount_raw,
                            decimals,
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();

        (pre, post)
    }

    pub fn extract_token_mint(
        &self,
        pre_token_balances: &[TokenBalanceEntry],
        post_token_balances: &[TokenBalanceEntry],
    ) -> Option<String> {
        extract_token_mint_exact(pre_token_balances, post_token_balances)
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

    /// Subscribe to Stream.fun transactions using an existing Yellowstone gRPC client.
    pub async fn subscribe_swap_transactions(
        self,
        mut client: GeyserGrpcClient<impl Interceptor>,
        program_id: String,
    ) -> anyhow::Result<()> {
        // --- Build subscription request ---
        let request = build_swap_subscription_request(&program_id);

        // --- Start subscription ---
        let (mut subscribe_tx, mut subscribe_rx) = client.subscribe().await.map_err(|e| {
            tracing::error!("Failed to subscribe to swap transactions: {:?}", e);
            e
        })?;
        subscribe_tx.send(request).await.map_err(|e| {
            tracing::error!("Failed to send subscribe request: {:?}", e);
            e
        })?;
        info!("Subscribed to Swap transactions.");

        // Cache for pending transactions and prices
        // Key: token_mint, Value: (price, base_reserve, quote_reserve, virtual_pool, market_cap)
        type PriceCacheEntry = (f64, u64, u64, String, f64);
        type PriceCache = Arc<RwLock<HashMap<String, PriceCacheEntry>>>;
        let price_cache: PriceCache = Arc::new(RwLock::new(HashMap::new()));

        let pending_transactions: Arc<RwLock<HashMap<String, PendingSwap>>> =
            Arc::new(RwLock::new(HashMap::new()));

        // --- Listen for incoming messages ---
        info!("Waiting for gRPC messages...");
        while let Some(msg) = subscribe_rx.next().await {
            match msg {
                Ok(update) => {
                    // Debug: Log that we received a message
                    if let Some(ref oneof) = update.update_oneof {
                        match oneof {
                            subscribe_update::UpdateOneof::Account(_) => {
                                tracing::debug!("Received account update");
                            }
                            subscribe_update::UpdateOneof::Transaction(tx) => {
                                tracing::info!("Received transaction: slot={}", tx.slot);
                            }
                            _ => {
                                tracing::debug!("Received other update type");
                            }
                        }
                    }
                    // Process account update first (price information)
                    if let Some(subscribe_update::UpdateOneof::Account(account)) =
                        &update.update_oneof
                    {
                        if let Some(info) = &account.account {
                            let Some(pool) = decode_virtual_pool_projection(&info.data) else {
                                warn!("Skipping pool account update with unexpected payload size");
                                continue;
                            };
                            let base_reserve = pool.base_reserve;
                            let quote_reserve = pool.quote_reserve;
                            let token_mint = pool.base_mint.clone();
                            let price = get_token_price_from_sqrt_price(pool.sqrt_price, 6, 9)
                                .unwrap_or(0.0000029);
                            let pubkey_bytes: Vec<u8> = info.pubkey.clone(); // Vec<u8>
                            let pubkey =
                                Pubkey::new_from_array(pubkey_bytes.clone().try_into().unwrap());
                            let virtual_pool = pubkey.to_string();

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
                                    continue;
                                }
                            };

                            // Update price cache
                            {
                                let mut cache = price_cache.write().await;
                                cache.insert(
                                    token_mint.clone(),
                                    (
                                        price,
                                        base_reserve,
                                        quote_reserve,
                                        virtual_pool.clone(),
                                        market_cap,
                                    ),
                                );
                            }

                            // let bonding_curve_progress = get_pool_curve_progress(
                            //     Decimal::from(quote_reserve),
                            //     Decimal::from(self.default_migration_threshold),
                            // );
                            let bonding_curve_progress = calculate_bonding_curve_progress(
                                Decimal::from_f64(market_cap.mul(10_f64.powi(9)))
                                    .unwrap_or(Decimal::ZERO),
                                Decimal::from(self.default_migration_threshold),
                            );

                            // Process at most one pending transaction per account update so each
                            // swap consumes the next observed post-trade pool price instead of
                            // replaying multiple swaps against the same updated state.
                            let mut pending = pending_transactions.write().await;
                            if let Some(swap) =
                                take_oldest_pending_swap_for_token(&mut pending, &token_mint)
                            {
                                self.process_swap_transaction(ProcessSwapTransactionParams {
                                    token_mint: swap.token_mint,
                                    transaction_type: swap.transaction_type,
                                    current_price_in_sol: price,
                                    user_spend_sol: swap.user_spend_sol,
                                    user_spend_token: swap.user_spend_token,
                                    user_address: swap.user_address,
                                    base_reserve,
                                    quote_reserve,
                                    transaction_hash: swap.tx_hash,
                                    bonding_curve_progress,
                                    config: self.stream_fun_config_address.clone(),
                                    virtual_pool: virtual_pool.clone(),
                                    market_cap,
                                })
                                .await?;
                            }
                        }
                    }

                    // Process transaction update
                    if let Some(subscribe_update::UpdateOneof::Transaction(tx)) =
                        &update.update_oneof
                    {
                        if let Some(info) = &tx.transaction {
                            if let Some(transaction) = &info.transaction {
                                if let Some(message) = &transaction.message {
                                    for ix in &message.instructions {
                                        if ix.data.starts_with(&SWAP_DISCRIMINATOR) {
                                            let _ = parse_swap_instruction(&ix.data).unwrap();

                                            let tx_sig = bs58::encode(
                                                &tx.transaction.as_ref().unwrap().signature,
                                            )
                                            .into_string();

                                            let (pre_balances, post_balances) =
                                                self.extract_pre_post_token_balances(tx);
                                            let token_mint = self
                                                .extract_token_mint(&pre_balances, &post_balances)
                                                .unwrap();

                                            let transaction_type = self
                                                    .determine_transaction_type(
                                                        &pre_balances,
                                                        &post_balances,
                                                        &token_mint,
                                                        &bs58::encode(&message.account_keys[0]) // NOTE: The feepayer is the creator address
                                                            .into_string(),
                                                    )
                                                    .unwrap_or_else(|| "buy".to_string());

                                            let user_address = bs58::encode(
                                                &message.account_keys[0],
                                            ) // NOTE: The feepayer is the creator address
                                            .into_string();

                                            // Calculate actual amounts from pool balance changes
                                            let (user_spend_sol, user_spend_token) = self
                                                .calculate_amounts_from_balances(
                                                    &pre_balances,
                                                    &post_balances,
                                                    &token_mint,
                                                    &user_address,
                                                );

                                            // Always defer swap emission until the next pool
                                            // account update for this token. The cache available at
                                            // transaction time is usually the pre-trade pool state,
                                            // which makes confirmed sells publish a flat price.
                                            let pending_swap = PendingSwap {
                                                tx_hash: tx_sig.clone(),
                                                token_mint,
                                                transaction_type,
                                                user_address,
                                                user_spend_sol,
                                                user_spend_token,
                                                observed_slot: tx.slot,
                                            };
                                            pending_transactions
                                                .write()
                                                .await
                                                .insert(tx_sig, pending_swap);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                Err(err) => {
                    error!("Stream error: {:?}", err);
                    return Err(anyhow::anyhow!("swap transaction stream error: {err}"));
                }
            }
        }

        Err(anyhow::anyhow!(
            "swap transaction stream ended unexpectedly"
        ))
    }
}

fn build_swap_subscription_request(program_id: &str) -> SubscribeRequest {
    SubscribeRequest {
        transactions: HashMap::from([(
            "swaps".to_string(),
            SubscribeRequestFilterTransactions {
                account_include: vec![program_id.to_string()],
                vote: Some(false),
                failed: Some(false),
                ..Default::default()
            },
        )]),
        accounts: HashMap::from([(
            "pools".to_string(),
            SubscribeRequestFilterAccounts {
                owner: vec![program_id.to_string()],
                filters: vec![SubscribeRequestFilterAccountsFilter {
                    filter: Some(Filter::Memcmp(SubscribeRequestFilterAccountsFilterMemcmp {
                        offset: 0,
                        data: Some(
                            subscribe_request_filter_accounts_filter_memcmp::Data::Bytes(
                                VIRTUAL_POOL_DISCRIMINATOR.to_vec(),
                            ),
                        ),
                    })),
                }],
                ..Default::default()
            },
        )]),
        accounts_data_slice: vec![
            SubscribeRequestAccountsDataSlice {
                offset: BASE_MINT_SLICE_OFFSET,
                length: BASE_MINT_SLICE_LENGTH,
            },
            SubscribeRequestAccountsDataSlice {
                offset: RESERVES_SLICE_OFFSET,
                length: RESERVES_SLICE_LENGTH,
            },
            SubscribeRequestAccountsDataSlice {
                offset: SQRT_PRICE_SLICE_OFFSET,
                length: SQRT_PRICE_SLICE_LENGTH,
            },
        ],
        commitment: Some(CommitmentLevel::Confirmed.into()),
        ..Default::default()
    }
}

fn decode_virtual_pool_projection(data: &[u8]) -> Option<VirtualPoolProjection> {
    if data.len() >= 856 {
        let pool = decode_virtual_pool(data)?;
        return Some(VirtualPoolProjection {
            base_mint: pool.base_mint.to_string(),
            base_reserve: pool.base_reserve,
            quote_reserve: pool.quote_reserve,
            sqrt_price: pool.sqrt_price,
        });
    }

    if data.len() != VIRTUAL_POOL_SLICE_DATA_LENGTH {
        return None;
    }

    let base_mint = Pubkey::try_from(&data[..32]).ok()?.to_string();
    let base_reserve = u64::from_le_bytes(data[32..40].try_into().ok()?);
    let quote_reserve = u64::from_le_bytes(data[40..48].try_into().ok()?);
    let sqrt_price = u128::from_le_bytes(data[48..64].try_into().ok()?);

    Some(VirtualPoolProjection {
        base_mint,
        base_reserve,
        quote_reserve,
        sqrt_price,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn take_oldest_pending_swap_for_token_returns_one_swap_at_a_time() {
        let mut pending_transactions = HashMap::new();
        pending_transactions.insert(
            "tx-newer".to_string(),
            PendingSwap {
                tx_hash: "tx-newer".to_string(),
                token_mint: "mint-a".to_string(),
                transaction_type: "sell".to_string(),
                user_address: "user".to_string(),
                user_spend_sol: Decimal::ONE,
                user_spend_token: Decimal::ONE,
                observed_slot: 12,
            },
        );
        pending_transactions.insert(
            "tx-older".to_string(),
            PendingSwap {
                tx_hash: "tx-older".to_string(),
                token_mint: "mint-a".to_string(),
                transaction_type: "buy".to_string(),
                user_address: "user".to_string(),
                user_spend_sol: Decimal::ONE,
                user_spend_token: Decimal::ONE,
                observed_slot: 10,
            },
        );
        pending_transactions.insert(
            "tx-other".to_string(),
            PendingSwap {
                tx_hash: "tx-other".to_string(),
                token_mint: "mint-b".to_string(),
                transaction_type: "buy".to_string(),
                user_address: "user".to_string(),
                user_spend_sol: Decimal::ONE,
                user_spend_token: Decimal::ONE,
                observed_slot: 1,
            },
        );

        let first = take_oldest_pending_swap_for_token(&mut pending_transactions, "mint-a")
            .expect("first pending swap");
        assert_eq!(first.tx_hash, "tx-older");
        assert!(pending_transactions.contains_key("tx-newer"));
        assert!(pending_transactions.contains_key("tx-other"));

        let second = take_oldest_pending_swap_for_token(&mut pending_transactions, "mint-a")
            .expect("second pending swap");
        assert_eq!(second.tx_hash, "tx-newer");
        assert!(pending_transactions.contains_key("tx-other"));

        assert!(take_oldest_pending_swap_for_token(&mut pending_transactions, "mint-a").is_none());
    }

    #[test]
    fn swap_subscription_requests_only_required_pool_slices() {
        let request = build_swap_subscription_request("program-id");

        assert_eq!(request.accounts_data_slice.len(), 3);
        assert_eq!(
            request.accounts_data_slice[0].offset,
            BASE_MINT_SLICE_OFFSET
        );
        assert_eq!(
            request.accounts_data_slice[0].length,
            BASE_MINT_SLICE_LENGTH
        );
        assert_eq!(request.accounts_data_slice[1].offset, RESERVES_SLICE_OFFSET);
        assert_eq!(request.accounts_data_slice[1].length, RESERVES_SLICE_LENGTH);
        assert_eq!(
            request.accounts_data_slice[2].offset,
            SQRT_PRICE_SLICE_OFFSET
        );
        assert_eq!(
            request.accounts_data_slice[2].length,
            SQRT_PRICE_SLICE_LENGTH
        );
    }

    #[test]
    fn decode_virtual_pool_projection_supports_sliced_payloads() {
        let mint = Pubkey::new_unique();
        let base_reserve = 11_u64;
        let quote_reserve = 22_u64;
        let sqrt_price = 33_u128;
        let mut payload = Vec::new();
        payload.extend_from_slice(mint.as_ref());
        payload.extend_from_slice(&base_reserve.to_le_bytes());
        payload.extend_from_slice(&quote_reserve.to_le_bytes());
        payload.extend_from_slice(&sqrt_price.to_le_bytes());

        let projection =
            decode_virtual_pool_projection(&payload).expect("projection should decode");

        assert_eq!(projection.base_mint, mint.to_string());
        assert_eq!(projection.base_reserve, base_reserve);
        assert_eq!(projection.quote_reserve, quote_reserve);
        assert_eq!(projection.sqrt_price, sqrt_price);
    }
}
