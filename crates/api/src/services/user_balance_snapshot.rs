use std::collections::HashMap;
use std::str::FromStr;
use std::time::Duration;

use cache::constants::{cluster_scoped_prefix, PREFIX_USER_BALANCE, TTL_USER_BALANCE};
use cache::{CacheClient, TradingCache};
use reqwest::Client;
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use shared::{AppError, Result};
use solana_account_decoder_client_types::UiAccountData;
use solana_client::rpc_request::TokenAccountsFilter;
use solana_sdk::pubkey::Pubkey;
use token_trading::{QUOTE_MINT, SPL_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::services::asset_mints::{is_current_cluster_usdc_mint, USDC_DECIMALS};
use crate::services::position_accounting::{
    compute_open_position_metrics, replay_wallet_position_trades,
};
use crate::services::sol_price::get_sol_price_usd;
use crate::services::solana_tracker_tokens::{fetch_exact_tracker_token, SolanaTrackerTokenRecord};

#[derive(Debug, Clone)]
pub(crate) struct AggregatedMintBalance {
    pub(crate) amount_raw: u128,
    pub(crate) decimals: u8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UserBalanceCacheMode {
    PreferCached,
    Refresh,
}

impl UserBalanceCacheMode {
    fn from_refresh(refresh: bool) -> Self {
        if refresh {
            Self::Refresh
        } else {
            Self::PreferCached
        }
    }

    fn should_read_cache(self) -> bool {
        matches!(self, Self::PreferCached)
    }

    fn should_write_cache(self) -> bool {
        true
    }
}

/// Token holding with PnL data
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TokenHoldingResponse {
    /// Token mint address
    pub token_mint: String,
    /// Token symbol
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    /// Token name
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Current token balance (human-readable)
    pub balance: String,
    /// Current price in SOL
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_price_sol: Option<String>,
    /// Current value in SOL
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value_sol: Option<String>,
    /// Current value in USD
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value_usd: Option<String>,
    /// Remaining cost basis in SOL for the currently held quantity.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_basis_sol: Option<String>,
    /// PnL in SOL
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pnl_sol: Option<String>,
    /// PnL in USD
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pnl_usd: Option<String>,
    /// PnL percentage
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pnl_pct: Option<String>,
}

/// User balance response
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct UserBalanceResponse {
    /// Wallet address
    pub wallet_address: String,
    /// SOL balance (human-readable)
    pub sol_balance: String,
    /// SOL balance in USD
    pub sol_balance_usd: String,
    /// Canonical USDC balance for the active cluster (human-readable)
    pub usdc_balance: String,
    /// Token holdings with PnL
    pub token_holdings: Vec<TokenHoldingResponse>,
    /// Total portfolio value in USD (SOL + tokens)
    pub total_value_usd: String,
}

pub fn user_balance_cache_key(user_id: Uuid, wallet_address: &str) -> String {
    format!(
        "{}:{user_id}:{wallet_address}",
        cluster_scoped_prefix(PREFIX_USER_BALANCE)
    )
}

pub async fn build_user_balance_snapshot(
    wallet_address: &str,
    token_indexing_queries: &db::TokenIndexingQueries,
    trade_indexing_queries: &db::TradeIndexingQueries,
    trade_v2_queries: &db::TradeV2Queries,
    cache_client: Option<&CacheClient>,
    trading_cache: Option<&TradingCache>,
) -> Result<UserBalanceResponse> {
    // Get SOL/USD price from cache (refreshed by background job)
    let sol_usd_price = get_sol_price_usd(cache_client, "wallet_balance").await;
    let sol_usd_price_decimal = Decimal::from_f64(sol_usd_price).unwrap_or(Decimal::from(140));

    // Normalize native SOL and WSOL into one canonical SOL balance.
    let native_sol_balance_lamports = get_sol_balance_from_rpc(wallet_address).await?;
    let mut onchain_balances = get_onchain_token_balances_by_mint(wallet_address).await?;
    let wsol_balance_lamports = take_wsol_balance_lamports(&mut onchain_balances);
    let sol_balance_lamports =
        u128::from(native_sol_balance_lamports).saturating_add(wsol_balance_lamports);
    let sol_balance = decimal_from_u128_scaled(sol_balance_lamports, 9).unwrap_or(Decimal::ZERO);
    let sol_balance_usd = sol_balance * sol_usd_price_decimal;
    let usdc_balance = current_cluster_usdc_balance(&onchain_balances);

    // On-chain token holdings are the source of truth for balances.
    let token_mints: Vec<String> = onchain_balances.keys().cloned().collect();

    // DB metadata and price enrichment (best-effort query behavior, strict error propagation).
    let indexed_tokens = token_indexing_queries
        .get_tokens_by_mints(&token_mints)
        .await
        .map_err(|e| AppError::Internal(format!("Database error: {e}")))?;
    let indexed_by_mint: HashMap<String, db::IndexedToken> = indexed_tokens
        .into_iter()
        .map(|token| (token.token_mint.clone(), token))
        .collect();

    let latest_prices_by_mint = trade_indexing_queries
        .get_latest_prices_batch(&token_mints, sol_usd_price)
        .await
        .map_err(|e| AppError::Internal(format!("Database error: {e}")))?;

    let position_trades = trade_indexing_queries
        .get_wallet_position_trades(wallet_address, &token_mints)
        .await
        .map_err(|e| AppError::Internal(format!("Database error: {e}")))?;
    let replayed_positions = replay_wallet_position_trades(&position_trades, sol_usd_price_decimal);

    let mut policies_by_mint = HashMap::with_capacity(token_mints.len());
    for token_mint in &token_mints {
        match trade_v2_queries.get_token_policy(token_mint).await {
            Ok(Some(policy)) => {
                policies_by_mint.insert(token_mint.clone(), policy);
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(
                    token_mint = %token_mint,
                    error = %error,
                    "Failed to load token policy for wallet balance snapshot"
                );
            }
        }
    }

    let tracker_client = Client::builder()
        .timeout(Duration::from_secs(6))
        .build()
        .unwrap_or_else(|_| Client::new());

    let mut total_tokens_value_usd = Decimal::ZERO;
    let mut holdings_with_value: Vec<(Decimal, TokenHoldingResponse)> =
        Vec::with_capacity(onchain_balances.len() + 1);

    holdings_with_value.push((
        sol_balance_usd,
        build_sol_holding(sol_balance, sol_balance_usd),
    ));

    for (token_mint, onchain_balance) in onchain_balances {
        let balance = i128::try_from(onchain_balance.amount_raw)
            .ok()
            .map(|raw| Decimal::from_i128_with_scale(raw, onchain_balance.decimals as u32))
            .unwrap_or(Decimal::ZERO);
        let indexed_token = indexed_by_mint.get(&token_mint);
        let policy = policies_by_mint.get(&token_mint);
        let is_external = is_external_token(policy);

        let indexed_price_sol = latest_prices_by_mint
            .get(&token_mint)
            .map(|(price_sol, _, _)| *price_sol)
            .unwrap_or(Decimal::ZERO);
        let live_price_sol = if is_external {
            live_token_price_sol(trading_cache, &token_mint).await
        } else {
            None
        };
        let should_lookup_tracker = indexed_token.is_none()
            || (is_external && live_price_sol.is_none())
            || (!is_external && indexed_price_sol <= Decimal::ZERO);
        let tracker_token = if should_lookup_tracker {
            fetch_exact_tracker_token(&tracker_client, cache_client, &token_mint).await
        } else {
            None
        };
        let tracker_price_sol =
            tracker_token_price_sol(tracker_token.as_ref(), sol_usd_price_decimal);
        let current_price_sol = select_current_price_sol(
            indexed_price_sol,
            live_price_sol,
            tracker_price_sol,
            is_external,
        );
        let resolved_metadata =
            resolve_token_metadata(indexed_token, policy, tracker_token.as_ref());

        let open_position = compute_open_position_metrics(
            replayed_positions.positions_by_mint.get(&token_mint),
            balance,
            Some(current_price_sol),
            sol_usd_price_decimal,
        );
        if let Some(value_usd) = open_position.value_usd {
            total_tokens_value_usd += value_usd;
        }

        let holding = TokenHoldingResponse {
            token_mint,
            symbol: resolved_metadata.symbol,
            name: resolved_metadata.name,
            balance: format_decimal(balance, onchain_balance.decimals as usize),
            current_price_sol: format_optional_decimal(open_position.current_price_sol, 9),
            value_sol: format_optional_decimal(open_position.value_sol, 9),
            value_usd: format_optional_decimal(open_position.value_usd, 2),
            cost_basis_sol: format_optional_decimal(open_position.cost_basis_sol, 9),
            pnl_sol: format_optional_decimal(open_position.pnl_sol, 9),
            pnl_usd: format_optional_decimal(open_position.pnl_usd, 2),
            pnl_pct: format_optional_decimal(open_position.pnl_pct, 2),
        };

        holdings_with_value.push((open_position.value_usd.unwrap_or(Decimal::ZERO), holding));
    }

    holdings_with_value.sort_by(|a, b| b.0.cmp(&a.0));
    let token_holdings: Vec<TokenHoldingResponse> =
        holdings_with_value.into_iter().map(|(_, h)| h).collect();

    let total_value_usd = sol_balance_usd + total_tokens_value_usd;

    Ok(UserBalanceResponse {
        wallet_address: wallet_address.to_string(),
        sol_balance: format_decimal(sol_balance, 9),
        sol_balance_usd: format_decimal(sol_balance_usd, 2),
        usdc_balance: format_decimal(usdc_balance, usize::from(USDC_DECIMALS)),
        token_holdings,
        total_value_usd: format_decimal(total_value_usd, 2),
    })
}

pub async fn get_cached_or_build_user_balance_snapshot(
    user_id: Uuid,
    wallet_address: &str,
    token_indexing_queries: &db::TokenIndexingQueries,
    trade_indexing_queries: &db::TradeIndexingQueries,
    trade_v2_queries: &db::TradeV2Queries,
    cache_client: Option<&CacheClient>,
    trading_cache: Option<&TradingCache>,
    refresh: bool,
) -> Result<UserBalanceResponse> {
    let cache_key = user_balance_cache_key(user_id, wallet_address);
    let cache_mode = UserBalanceCacheMode::from_refresh(refresh);

    if cache_mode.should_read_cache() {
        if let Some(cache) = cache_client {
            if let Ok(Some(cached)) = cache.get::<UserBalanceResponse>(&cache_key).await {
                tracing::debug!(
                    user_id = %user_id,
                    wallet = %wallet_address,
                    "Cache hit for user balance"
                );
                return Ok(cached);
            }
        }
    }

    let response = build_user_balance_snapshot(
        wallet_address,
        token_indexing_queries,
        trade_indexing_queries,
        trade_v2_queries,
        cache_client,
        trading_cache,
    )
    .await?;

    if cache_mode.should_write_cache() {
        if let Some(cache) = cache_client {
            if let Err(e) = cache
                .set(&cache_key, &response, Duration::from_secs(TTL_USER_BALANCE))
                .await
            {
                tracing::warn!(error = %e, "Failed to cache user balance");
            }
        }
    }

    Ok(response)
}

pub fn to_ws_user_balance_data(response: &UserBalanceResponse) -> shared::types::UserBalanceData {
    shared::types::UserBalanceData {
        wallet_address: response.wallet_address.clone(),
        sol_balance: response.sol_balance.clone(),
        sol_balance_usd: response.sol_balance_usd.clone(),
        usdc_balance: response.usdc_balance.clone(),
        token_holdings: response
            .token_holdings
            .iter()
            .map(|holding| shared::types::UserTokenHoldingData {
                token_mint: holding.token_mint.clone(),
                symbol: holding.symbol.clone(),
                name: holding.name.clone(),
                balance: holding.balance.clone(),
                current_price_sol: holding.current_price_sol.clone(),
                value_sol: holding.value_sol.clone(),
                value_usd: holding.value_usd.clone(),
                cost_basis_sol: holding.cost_basis_sol.clone(),
                pnl_sol: holding.pnl_sol.clone(),
                pnl_usd: holding.pnl_usd.clone(),
                pnl_pct: holding.pnl_pct.clone(),
            })
            .collect(),
        total_value_usd: response.total_value_usd.clone(),
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct ResolvedTokenMetadata {
    symbol: Option<String>,
    name: Option<String>,
}

fn resolve_token_metadata(
    indexed_token: Option<&db::IndexedToken>,
    policy: Option<&db::TokenPolicy>,
    tracker_token: Option<&SolanaTrackerTokenRecord>,
) -> ResolvedTokenMetadata {
    ResolvedTokenMetadata {
        symbol: indexed_token
            .map(|token| token.token_symbol.trim())
            .filter(|value| !value.is_empty())
            .map(ToOwned::to_owned)
            .or_else(|| {
                policy
                    .and_then(|value| value.symbol.as_ref())
                    .map(|value| value.trim())
                    .filter(|value| !value.is_empty())
                    .map(ToOwned::to_owned)
            })
            .or_else(|| tracker_token.and_then(|token| token.symbol.clone())),
        name: indexed_token
            .map(|token| token.token_name.trim())
            .filter(|value| !value.is_empty())
            .map(ToOwned::to_owned)
            .or_else(|| {
                policy
                    .and_then(|value| value.name.as_ref())
                    .map(|value| value.trim())
                    .filter(|value| !value.is_empty())
                    .map(ToOwned::to_owned)
            })
            .or_else(|| tracker_token.and_then(|token| token.name.clone())),
    }
}

fn is_external_token(policy: Option<&db::TokenPolicy>) -> bool {
    policy
        .map(|policy| {
            policy.market_mode.eq_ignore_ascii_case("external_spl")
                || policy.execution_provider.eq_ignore_ascii_case("jupiter")
                || policy.data_provider.starts_with("tracker_")
        })
        .unwrap_or(false)
}

async fn live_token_price_sol(
    trading_cache: Option<&TradingCache>,
    token_mint: &str,
) -> Option<Decimal> {
    let trading_cache = trading_cache?;
    let details = trading_cache
        .get_token_details(token_mint)
        .await
        .ok()
        .flatten()?;
    let price_sol = Decimal::from_str(&details.price_sol).ok()?;
    if price_sol > Decimal::ZERO {
        Some(price_sol)
    } else {
        None
    }
}

fn tracker_token_price_sol(
    tracker_token: Option<&SolanaTrackerTokenRecord>,
    sol_usd_price_decimal: Decimal,
) -> Option<Decimal> {
    if sol_usd_price_decimal <= Decimal::ZERO {
        return None;
    }

    let price_usd = tracker_token
        .and_then(|token| token.price_usd)
        .filter(|value| value.is_finite() && *value > 0.0)?;
    let price_usd_decimal = Decimal::from_f64(price_usd)?;

    Some(price_usd_decimal / sol_usd_price_decimal)
}

fn select_current_price_sol(
    indexed_price_sol: Decimal,
    live_price_sol: Option<Decimal>,
    tracker_price_sol: Option<Decimal>,
    is_external: bool,
) -> Decimal {
    if is_external {
        live_price_sol
            .filter(|value| *value > Decimal::ZERO)
            .or_else(|| tracker_price_sol.filter(|value| *value > Decimal::ZERO))
            .unwrap_or(Decimal::ZERO)
    } else if indexed_price_sol > Decimal::ZERO {
        indexed_price_sol
    } else {
        live_price_sol
            .filter(|value| *value > Decimal::ZERO)
            .or_else(|| tracker_price_sol.filter(|value| *value > Decimal::ZERO))
            .unwrap_or(Decimal::ZERO)
    }
}

/// Get SOL balance from Solana RPC
async fn get_sol_balance_from_rpc(wallet_address: &str) -> Result<u64> {
    // Parse wallet address
    let pubkey = Pubkey::from_str(wallet_address)
        .map_err(|e| AppError::BadRequest(format!("Invalid wallet address: {e}")))?;

    // Create Solana client from env
    let sol_client = token_trading::client::SolanaClient::from_env();

    // Get SOL balance
    let lamports = sol_client.get_sol_balance(&pubkey).await.map_err(|e| {
        tracing::warn!(
            wallet = %wallet_address,
            error = %e,
            "Failed to fetch SOL balance from RPC"
        );
        AppError::Internal(format!("Failed to fetch SOL balance: {e}"))
    })?;

    Ok(lamports)
}

pub(crate) async fn get_onchain_token_balances_by_mint(
    wallet_address: &str,
) -> Result<HashMap<String, AggregatedMintBalance>> {
    let owner_pubkey = Pubkey::from_str(wallet_address)
        .map_err(|e| AppError::BadRequest(format!("Invalid wallet address: {e}")))?;

    let sol_client = token_trading::client::SolanaClient::from_env();
    let rpc = sol_client.rpc();

    let spl_accounts_fut = rpc.get_token_accounts_by_owner(
        &owner_pubkey,
        TokenAccountsFilter::ProgramId(SPL_TOKEN_PROGRAM_ID),
    );
    let token2022_accounts_fut = rpc.get_token_accounts_by_owner(
        &owner_pubkey,
        TokenAccountsFilter::ProgramId(TOKEN_2022_PROGRAM_ID),
    );

    let (spl_accounts, token2022_accounts) =
        tokio::try_join!(spl_accounts_fut, token2022_accounts_fut).map_err(|e| {
            tracing::warn!(
                wallet = %wallet_address,
                error = %e,
                "Failed to fetch token accounts from RPC"
            );
            AppError::Internal(format!("Failed to fetch token balances: {e}"))
        })?;

    let mut balances_by_mint: HashMap<String, AggregatedMintBalance> = HashMap::new();
    for keyed in spl_accounts
        .into_iter()
        .chain(token2022_accounts.into_iter())
    {
        let Some((mint, amount_raw, decimals)) = parse_token_account_balance(&keyed.account.data)
        else {
            continue;
        };

        if amount_raw == 0 {
            continue;
        }

        upsert_balance(&mut balances_by_mint, mint, amount_raw, decimals);
    }

    Ok(balances_by_mint)
}

fn parse_token_account_balance(account_data: &UiAccountData) -> Option<(String, u128, u8)> {
    let UiAccountData::Json(parsed_account) = account_data else {
        return None;
    };

    parse_parsed_token_account(&parsed_account.program, &parsed_account.parsed)
}

fn parse_parsed_token_account(
    program: &str,
    parsed: &serde_json::Value,
) -> Option<(String, u128, u8)> {
    if program != "spl-token" && program != "spl-token-2022" {
        return None;
    }

    let info = &parsed["info"];
    let mint = info["mint"].as_str()?.to_string();
    let amount_raw = info["tokenAmount"]["amount"]
        .as_str()?
        .parse::<u128>()
        .ok()?;
    let decimals = info["tokenAmount"]["decimals"]
        .as_u64()
        .and_then(|d| u8::try_from(d).ok())
        .unwrap_or(0);

    Some((mint, amount_raw, decimals))
}

fn upsert_balance(
    balances_by_mint: &mut HashMap<String, AggregatedMintBalance>,
    mint: String,
    amount_raw: u128,
    decimals: u8,
) {
    balances_by_mint
        .entry(mint)
        .and_modify(|entry| {
            entry.amount_raw = entry.amount_raw.saturating_add(amount_raw);
            if entry.decimals != decimals {
                entry.decimals = entry.decimals.max(decimals);
            }
        })
        .or_insert(AggregatedMintBalance {
            amount_raw,
            decimals,
        });
}

fn take_wsol_balance_lamports(
    balances_by_mint: &mut HashMap<String, AggregatedMintBalance>,
) -> u128 {
    balances_by_mint
        .remove(&QUOTE_MINT.to_string())
        .map(|balance| balance.amount_raw)
        .unwrap_or(0)
}

fn current_cluster_usdc_balance(
    balances_by_mint: &HashMap<String, AggregatedMintBalance>,
) -> Decimal {
    balances_by_mint
        .iter()
        .find(|(mint, _)| is_current_cluster_usdc_mint(mint))
        .and_then(|(_, balance)| decimal_from_u128_scaled(balance.amount_raw, balance.decimals))
        .unwrap_or(Decimal::ZERO)
}

pub(crate) fn decimal_from_u128_scaled(amount_raw: u128, decimals: u8) -> Option<Decimal> {
    let amount_i128 = i128::try_from(amount_raw).ok()?;
    Some(Decimal::from_i128_with_scale(
        amount_i128,
        u32::from(decimals),
    ))
}

fn build_sol_holding(sol_balance: Decimal, sol_balance_usd: Decimal) -> TokenHoldingResponse {
    TokenHoldingResponse {
        token_mint: QUOTE_MINT.to_string(),
        symbol: Some("SOL".to_string()),
        name: Some("Solana".to_string()),
        balance: format_decimal(sol_balance, 9),
        current_price_sol: Some(format_decimal(Decimal::ONE, 9)),
        value_sol: Some(format_decimal(sol_balance, 9)),
        value_usd: Some(format_decimal(sol_balance_usd, 2)),
        cost_basis_sol: Some(format_decimal(Decimal::ZERO, 9)),
        pnl_sol: Some(format_decimal(Decimal::ZERO, 9)),
        pnl_usd: Some(format_decimal(Decimal::ZERO, 2)),
        pnl_pct: Some(format_decimal(Decimal::ZERO, 2)),
    }
}

fn format_decimal(value: Decimal, scale: usize) -> String {
    format!("{:.*}", scale, value.round_dp(scale as u32))
}

fn format_optional_decimal(value: Option<Decimal>, scale: usize) -> Option<String> {
    value.map(|value| format_decimal(value, scale))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn cache_mode_prefers_cached_snapshot_by_default() {
        let mode = UserBalanceCacheMode::from_refresh(false);

        assert_eq!(mode, UserBalanceCacheMode::PreferCached);
        assert!(mode.should_read_cache());
        assert!(mode.should_write_cache());
    }

    #[test]
    fn cache_mode_refresh_bypasses_cache_read_but_still_writes() {
        let mode = UserBalanceCacheMode::from_refresh(true);

        assert_eq!(mode, UserBalanceCacheMode::Refresh);
        assert!(!mode.should_read_cache());
        assert!(mode.should_write_cache());
    }

    #[test]
    fn parse_parsed_token_account_supports_both_token_programs() {
        let parsed = json!({
            "info": {
                "mint": "Mint111111111111111111111111111111111111111",
                "tokenAmount": {
                    "amount": "1234567",
                    "decimals": 6
                }
            }
        });

        let spl = parse_parsed_token_account("spl-token", &parsed).unwrap();
        let token_2022 = parse_parsed_token_account("spl-token-2022", &parsed).unwrap();

        assert_eq!(spl.0, "Mint111111111111111111111111111111111111111");
        assert_eq!(spl.1, 1_234_567);
        assert_eq!(spl.2, 6);
        assert_eq!(token_2022, spl);
    }

    #[test]
    fn parse_parsed_token_account_rejects_unknown_program_and_bad_shapes() {
        let parsed = json!({
            "info": {
                "mint": "Mint111111111111111111111111111111111111111",
                "tokenAmount": {
                    "amount": "99",
                    "decimals": 6
                }
            }
        });
        assert!(parse_parsed_token_account("system", &parsed).is_none());
        assert!(parse_parsed_token_account("spl-token", &json!({})).is_none());
    }

    #[test]
    fn upsert_balance_aggregates_raw_amounts_by_mint() {
        let mut balances = HashMap::new();
        upsert_balance(&mut balances, "MintA".to_string(), 1_000_000, 6);
        upsert_balance(&mut balances, "MintA".to_string(), 2_500_000, 6);

        let aggregated = balances.get("MintA").unwrap();
        assert_eq!(aggregated.amount_raw, 3_500_000);
        assert_eq!(aggregated.decimals, 6);
    }

    #[test]
    fn take_wsol_balance_removes_wsol_from_generic_holdings() {
        let mut balances = HashMap::from([
            (
                QUOTE_MINT.to_string(),
                AggregatedMintBalance {
                    amount_raw: 1_500_000_000,
                    decimals: 9,
                },
            ),
            (
                "MintA".to_string(),
                AggregatedMintBalance {
                    amount_raw: 2_000_000,
                    decimals: 6,
                },
            ),
        ]);

        let wsol_lamports = take_wsol_balance_lamports(&mut balances);

        assert_eq!(wsol_lamports, 1_500_000_000);
        assert!(!balances.contains_key(&QUOTE_MINT.to_string()));
        assert!(balances.contains_key("MintA"));
    }

    #[test]
    fn decimal_from_u128_scaled_converts_native_and_wsol_lamports_to_sol_ui() {
        let combined_lamports = 2_500_000_000u128;

        let sol_ui = decimal_from_u128_scaled(combined_lamports, 9).expect("scale conversion");

        assert_eq!(sol_ui, Decimal::new(25, 1));
    }

    #[test]
    fn build_sol_holding_uses_canonical_sol_metadata_and_zero_pnl() {
        let holding = build_sol_holding(Decimal::new(25, 1), Decimal::from(375));

        assert_eq!(holding.token_mint, QUOTE_MINT.to_string());
        assert_eq!(holding.symbol.as_deref(), Some("SOL"));
        assert_eq!(holding.name.as_deref(), Some("Solana"));
        assert_eq!(holding.balance, "2.500000000");
        assert_eq!(holding.current_price_sol.as_deref(), Some("1.000000000"));
        assert_eq!(holding.value_sol.as_deref(), Some("2.500000000"));
        assert_eq!(holding.value_usd.as_deref(), Some("375.00"));
        assert_eq!(holding.cost_basis_sol.as_deref(), Some("0.000000000"));
        assert_eq!(holding.pnl_sol.as_deref(), Some("0.000000000"));
        assert_eq!(holding.pnl_usd.as_deref(), Some("0.00"));
        assert_eq!(holding.pnl_pct.as_deref(), Some("0.00"));
    }

    #[test]
    fn balance_format_preserves_onchain_decimal_precision() {
        let balance = Decimal::from_i128_with_scale(12_345_678, 8);

        assert_eq!(format_decimal(balance, 8), "0.12345678");
    }

    #[test]
    fn external_price_and_metadata_fallback_prefers_live_cache_then_tracker() {
        let policy = db::TokenPolicy {
            mint: "mint".to_string(),
            symbol: Some("WBTC".to_string()),
            name: None,
            decimals: Some(6),
            image_url: None,
            tradability_status: "active".to_string(),
            unsupported_reason: None,
            risk_flags: serde_json::json!([]),
            provider_flags: serde_json::json!({"jupiter": true}),
            market_mode: "external_spl".to_string(),
            launchpad_source: None,
            execution_provider: "jupiter".to_string(),
            data_provider: "tracker_stream".to_string(),
            execution_tier: "hot".to_string(),
            data_tier: "hot".to_string(),
            read_provider: "fallback".to_string(),
            read_tier: "hot".to_string(),
            primary_pair_id: Some("mint".to_string()),
            home_feed_hot: false,
            manual_hot_override: None,
            manual_override_updated_at: None,
            is_hot: true,
            source: "test".to_string(),
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
        };
        let tracker = SolanaTrackerTokenRecord {
            token_mint: "mint".to_string(),
            name: Some("Wrapped Bitcoin".to_string()),
            symbol: Some("WBTCX".to_string()),
            image_url: None,
            decimals: Some(8),
            price_usd: Some(90_000.0),
            market_cap_usd: Some(1_725_000_000.0),
            price_change_pct_24h: None,
            updated_at_ms: None,
        };

        let metadata = resolve_token_metadata(None, Some(&policy), Some(&tracker));
        let tracker_price_sol =
            tracker_token_price_sol(Some(&tracker), Decimal::from(150)).expect("tracker price");
        let current_price_sol = select_current_price_sol(
            Decimal::ZERO,
            Some(Decimal::new(6, 3)),
            Some(tracker_price_sol),
            true,
        );

        assert_eq!(metadata.symbol.as_deref(), Some("WBTC"));
        assert_eq!(metadata.name.as_deref(), Some("Wrapped Bitcoin"));
        assert_eq!(current_price_sol, Decimal::new(6, 3));
    }

    #[test]
    fn ws_user_balance_data_mapping_preserves_holdings() {
        let response = UserBalanceResponse {
            wallet_address: "wallet".to_string(),
            sol_balance: "1.000000000".to_string(),
            sol_balance_usd: "140.00".to_string(),
            usdc_balance: "25.500000".to_string(),
            token_holdings: vec![TokenHoldingResponse {
                token_mint: "mint1".to_string(),
                symbol: Some("M1".to_string()),
                name: Some("Mint One".to_string()),
                balance: "10.000000".to_string(),
                current_price_sol: Some("0.010000000".to_string()),
                value_sol: Some("0.100000000".to_string()),
                value_usd: Some("14.00".to_string()),
                cost_basis_sol: Some("0.050000000".to_string()),
                pnl_sol: Some("0.050000000".to_string()),
                pnl_usd: Some("7.00".to_string()),
                pnl_pct: Some("100.00".to_string()),
            }],
            total_value_usd: "154.00".to_string(),
        };

        let ws = to_ws_user_balance_data(&response);
        assert_eq!(ws.wallet_address, "wallet");
        assert_eq!(ws.sol_balance, "1.000000000");
        assert_eq!(ws.usdc_balance, "25.500000");
        assert_eq!(ws.token_holdings.len(), 1);
        assert_eq!(ws.token_holdings[0].token_mint, "mint1");
    }

    #[test]
    fn current_cluster_usdc_balance_returns_zero_when_absent() {
        let balances = HashMap::from([(
            "Mint111111111111111111111111111111111111111".to_string(),
            AggregatedMintBalance {
                amount_raw: 1_500_000,
                decimals: 6,
            },
        )]);

        assert_eq!(current_cluster_usdc_balance(&balances), Decimal::ZERO);
    }

    #[test]
    fn current_cluster_usdc_balance_uses_only_canonical_usdc_mint() {
        let mut balances = HashMap::new();
        balances.insert(
            "FakeUsdc111111111111111111111111111111111111".to_string(),
            AggregatedMintBalance {
                amount_raw: 9_999_999,
                decimals: 6,
            },
        );
        balances.insert(
            crate::services::asset_mints::current_cluster_usdc_mint_str().to_string(),
            AggregatedMintBalance {
                amount_raw: 12_345_678,
                decimals: USDC_DECIMALS,
            },
        );

        assert_eq!(
            current_cluster_usdc_balance(&balances),
            Decimal::from_i128_with_scale(12_345_678, u32::from(USDC_DECIMALS))
        );
    }
}
