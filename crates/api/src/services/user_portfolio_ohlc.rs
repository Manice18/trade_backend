use std::collections::HashMap;
use std::str::FromStr;
use std::time::Duration;

use cache::CacheClient;
use chrono::Utc;
use db::{DatabaseManager, HolderUserInfo, TokenIndexingQueries, TradeIndexingQueries};
use reqwest::Client;
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::Deserialize;
use shared::{AppError, Result};
use solana_account_decoder_client_types::UiAccountData;
use solana_client::rpc_request::TokenAccountsFilter;
use solana_sdk::pubkey::Pubkey;
use token_trading::QUOTE_MINT;
use token_trading::{SPL_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID};

use sqlx;
use sqlx::Row;

use crate::services::asset_mints::{is_current_cluster_usdc_mint, USDC_DECIMALS};
use crate::services::clickhouse::{ClickHouseClient, HotHandsV2Row, UserPortfolioSnapshotV2Row};
use crate::services::sol_price::get_sol_price_usd;

#[derive(Debug, Clone)]
struct AggregatedMintBalance {
    amount_raw: u128,
    decimals: u8,
}

#[derive(Debug, Default, Clone)]
struct TokenHoldingsAgg {
    wallet_count: u64,
    total_value_usd: Decimal,
    total_amount_ui: Decimal,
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

fn decimal_from_u128_scaled(amount_raw: u128, decimals: u8) -> Option<Decimal> {
    // amount_raw is the base-unit integer. Convert to UI units by scaling with decimals.
    let amount_i128 = i128::try_from(amount_raw).ok()?;
    Some(Decimal::from_i128_with_scale(
        amount_i128,
        u32::from(decimals),
    ))
}

fn sol_value_usd_from_lamports(
    sol_total_lamports: u128,
    sol_usd_price_decimal: &Decimal,
) -> Decimal {
    let sol_total_ui = decimal_from_u128_scaled(sol_total_lamports, 9).unwrap_or(Decimal::ZERO);
    sol_total_ui * *sol_usd_price_decimal
}

fn total_priced_token_value_usd(
    token_balances_by_mint: &HashMap<String, AggregatedMintBalance>,
    stm_price_cache: &HashMap<String, Decimal>,
    jup_price_cache: &HashMap<String, Decimal>,
    sol_usd_price_decimal: &Decimal,
) -> Decimal {
    let mut token_value_usd = Decimal::ZERO;

    for (mint, bal) in token_balances_by_mint {
        let token_ui = match decimal_from_u128_scaled(bal.amount_raw, bal.decimals) {
            Some(v) => v,
            None => continue,
        };

        let token_price_sol = if let Some(p) = stm_price_cache.get(mint) {
            *p
        } else if let Some(p) = jup_price_cache.get(mint) {
            *p
        } else {
            continue;
        };

        let token_value_sol = token_ui * token_price_sol;
        let token_value_usd_part = token_value_sol * *sol_usd_price_decimal;
        token_value_usd += token_value_usd_part;
    }

    token_value_usd
}

async fn get_sol_balance_from_rpc(wallet_address: &str) -> Result<u64> {
    let pubkey = Pubkey::from_str(wallet_address)
        .map_err(|e| AppError::BadRequest(format!("Invalid wallet address: {e}")))?;

    let sol_client = token_trading::client::SolanaClient::from_env();
    let lamports = sol_client
        .get_sol_balance(&pubkey)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to fetch SOL balance: {e}")))?;

    Ok(lamports)
}

async fn get_onchain_token_balances_by_mint(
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
        tokio::try_join!(spl_accounts_fut, token2022_accounts_fut)
            .map_err(|e| AppError::Internal(format!("Failed to fetch token balances: {e}")))?;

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

async fn fetch_jupiter_quote_out_amount(
    http: &Client,
    jupiter_base_url: &str,
    api_key: Option<&str>,
    token_mint: &str,
    amount_in_base: &str,
) -> Result<Decimal> {
    // Quote token -> SOL. We treat outAmount as SOL base units (QUOTE_MINT has 9 decimals).
    let quote_url = format!("{}/quote", jupiter_base_url.trim_end_matches('/'));

    let mut request = http.get(quote_url).query(&[
        ("inputMint", token_mint.to_string()),
        ("outputMint", QUOTE_MINT.to_string()),
        ("amount", amount_in_base.to_string()),
        ("slippageBps", "100".to_string()),
        ("swapMode", "ExactIn".to_string()),
    ]);

    if let Some(api_key) = api_key {
        request = request.header("x-api-key", api_key);
    }

    let response = request
        .send()
        .await
        .map_err(|e| AppError::ServiceUnavailable(format!("Jupiter quote unavailable: {e}")))?;

    if !response.status().is_success() {
        return Err(AppError::ServiceUnavailable(format!(
            "Jupiter quote failed with status {}",
            response.status()
        )));
    }

    #[derive(Debug, Deserialize)]
    struct QuoteResponse {
        #[serde(rename = "outAmount")]
        out_amount: String,
    }

    let parsed: QuoteResponse = response
        .json()
        .await
        .map_err(|e| AppError::Internal(format!("Failed to parse Jupiter quote: {e}")))?;

    Decimal::from_str(&parsed.out_amount)
        .map_err(|e| AppError::Internal(format!("Invalid Jupiter outAmount: {e}")))
}

async fn get_external_token_price_sol_per_token_ui(
    http: &Client,
    cache_client: Option<&CacheClient>,
    token_mint: &str,
    token_decimals: u8,
) -> Result<Decimal> {
    // In-job caching is handled by the caller; this function optionally supports a redis cache.
    let vanity_cache_key = format!("portfolio:jupiter_price_sol:{token_mint}:{token_decimals}");
    if let Some(cache_client) = cache_client {
        if let Ok(Some(cached)) = cache_client.get::<f64>(&vanity_cache_key).await {
            return Ok(Decimal::from_f64(cached).unwrap_or(Decimal::ZERO));
        }
    }

    let api_key = std::env::var("JUPITER_API_KEY")
        .ok()
        .filter(|v| !v.is_empty());
    let jupiter_base_url = std::env::var("JUPITER_API_BASE_URL")
        .ok()
        .unwrap_or_else(|| {
            if api_key.is_some() {
                "https://api.jup.ag/swap/v1".to_string()
            } else {
                "https://lite-api.jup.ag/swap/v1".to_string()
            }
        });

    // Quote for 1 token UI: amount_in_base = 10^decimals.
    let decimals = token_decimals.min(18) as u32;
    let amount_in_base = 10u128.pow(decimals).to_string();
    let out_amount_sol_base = fetch_jupiter_quote_out_amount(
        http,
        &jupiter_base_url,
        api_key.as_deref(),
        token_mint,
        &amount_in_base,
    )
    .await?;

    // QUOTE_MINT (SOL) has 9 decimals, so SOL UI = out_amount / 1e9.
    let sol_per_token = out_amount_sol_base / Decimal::from(1_000_000_000u64);

    if let Some(cache_client) = cache_client {
        let _ = cache_client
            .set(
                &vanity_cache_key,
                &sol_per_token.to_f64().unwrap_or(0.0),
                Duration::from_secs(1800),
            )
            .await;
    }

    Ok(sol_per_token)
}

fn bucket_ts_hourly(now_ms: i64) -> i64 {
    const BUCKET_MS: i64 = 60 * 60 * 1000;
    (now_ms / BUCKET_MS) * BUCKET_MS
}

#[derive(Debug)]
struct HotHandCandidate {
    user_id: uuid::Uuid,
    token_mint: String,
    /// Current position value in USD (used to pick one token per user: highest value).
    position_value_usd: Decimal,
    unrealized_usd: Decimal,
}

async fn get_active_wallet_addresses_for_portfolio_job(
    db_manager: &DatabaseManager,
    active_hours: i64,
    max_users: i64,
) -> Result<Vec<String>> {
    // Select wallets that:
    // - have at least one token with net-positive balance (buys - sells > 0)
    // - traded in the last `active_hours` (so we don't iterate over the entire user base)
    // Note: We select wallet addresses from `user_metrics` (net holdings) and then filter by
    // recent activity via `indexed_trades`.
    let wallets = sqlx::query_scalar::<_, String>(
        r#"
        WITH net_positive AS (
            SELECT LOWER(user_address) AS user_address
            FROM user_metrics
            GROUP BY LOWER(user_address), token_mint
            HAVING SUM(
                CASE WHEN transaction_type = 'buy' THEN total_token_spent ELSE -total_token_spent
                END
            ) > 0
        ),
        recent_users AS (
            SELECT DISTINCT LOWER(user_address) AS user_address
            FROM indexed_trades
            WHERE created_at >= NOW() - make_interval(hours => $1::int)
        )
        SELECT DISTINCT np.user_address
        FROM net_positive np
        JOIN recent_users ru ON ru.user_address = np.user_address
        LIMIT $2
        "#,
    )
    .bind(active_hours)
    .bind(max_users)
    .fetch_all(db_manager.read_pool())
    .await
    .map_err(|e| AppError::Internal(format!("Failed to get active portfolio wallets: {e}")))?;

    Ok(wallets)
}

async fn get_users_by_wallets_sql(
    db_manager: &DatabaseManager,
    addresses: &[String],
) -> Result<HashMap<String, HolderUserInfo>> {
    if addresses.is_empty() {
        return Ok(HashMap::new());
    }

    let rows = sqlx::query(
        r#"
        SELECT
            u.id,
            u.username,
            u.wallet_address,
            u.server_wallet_address,
            p.avatar_url,
            p.follower_count
        FROM users u
        LEFT JOIN user_profiles p ON u.id = p.user_id
        WHERE u.deleted_at IS NULL
          AND (
              LOWER(u.wallet_address) = ANY(SELECT LOWER(unnest($1::text[])))
              OR LOWER(u.server_wallet_address) = ANY(SELECT LOWER(unnest($1::text[])))
          )
        "#,
    )
    .bind(addresses)
    .fetch_all(db_manager.read_pool())
    .await
    .map_err(|e| AppError::Internal(format!("Failed to get users by wallets: {e}")))?;

    let mut result: HashMap<String, HolderUserInfo> = HashMap::new();
    for row in rows {
        let user_id: uuid::Uuid = row.get("id");
        let username: String = row.get("username");
        let avatar_url: Option<String> = row.get("avatar_url");
        let follower_count: Option<i32> = row.get("follower_count");
        let wallet_address: Option<String> = row.get("wallet_address");
        let server_wallet_address: Option<String> = row.get("server_wallet_address");

        let info = HolderUserInfo {
            user_id,
            username,
            avatar_url,
            follower_count: follower_count.unwrap_or(0),
        };

        if let Some(addr) = wallet_address {
            result.insert(addr.to_lowercase(), info.clone());
        }
        if let Some(addr) = server_wallet_address {
            result.insert(addr.to_lowercase(), info.clone());
        }
    }

    Ok(result)
}

async fn get_user_wallets_for_user_ids(
    db_manager: &DatabaseManager,
    user_ids: &[uuid::Uuid],
) -> Result<Vec<(uuid::Uuid, Option<String>, Option<String>)>> {
    if user_ids.is_empty() {
        return Ok(Vec::new());
    }

    let rows = sqlx::query(
        r#"
        SELECT id, wallet_address, server_wallet_address
        FROM users
        WHERE deleted_at IS NULL
          AND id = ANY($1::uuid[])
        "#,
    )
    .bind(user_ids)
    .fetch_all(db_manager.read_pool())
    .await
    .map_err(|e| AppError::Internal(format!("Failed to load user wallets: {e}")))?;

    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let id: uuid::Uuid = row.get("id");
        let wallet_address: Option<String> = row.get("wallet_address");
        let server_wallet_address: Option<String> = row.get("server_wallet_address");
        out.push((id, wallet_address, server_wallet_address));
    }

    Ok(out)
}

/// Computes user portfolio USD at the current hourly bucket and stores snapshots
/// for downstream REST/WS chart reads.
pub async fn run_user_portfolio_ohlc_job(
    db_manager: &DatabaseManager,
    cache_client: Option<&CacheClient>,
    clickhouse_client: &ClickHouseClient,
    token_indexing_queries: &TokenIndexingQueries,
    trade_indexing_queries: &TradeIndexingQueries,
    as_of_bucket_ts: i64,
    max_users_per_job: i64,
    active_hours: i64,
) -> Result<(usize, usize)> {
    let vanity_suffix = std::env::var("VANITY_SUFFIX").unwrap_or_else(|_| "STM".to_string());
    let vanity_suffix_lower = vanity_suffix.to_ascii_lowercase();

    // SOL/USD is shared across the whole job.
    let sol_usd_price = get_sol_price_usd(cache_client, "user_portfolio_ohlc_job").await;
    let sol_usd_price_decimal = Decimal::from_f64(sol_usd_price).unwrap_or(Decimal::ZERO);

    let hot_hands_enabled = std::env::var("HOT_HANDS_ENABLED")
        .map(|v| {
            matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(true);

    let hot_hands_min_holding_usd = std::env::var("HOT_HANDS_MIN_HOLDING_USD")
        .ok()
        .and_then(|s| s.parse::<f64>().ok())
        .and_then(Decimal::from_f64)
        .unwrap_or_else(|| Decimal::from(1000));

    let hot_hands_min_mcap_usd = std::env::var("HOT_HANDS_MIN_MARKET_CAP_USD")
        .ok()
        .and_then(|s| s.parse::<f64>().ok())
        .and_then(Decimal::from_f64)
        .unwrap_or_else(|| Decimal::from(500_000u64));

    let hot_hands_max_users: usize = std::env::var("HOT_HANDS_MAX_USERS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(20)
        .min(100);

    let mut hot_hand_candidates: Vec<HotHandCandidate> = Vec::new();

    let active_wallets =
        get_active_wallet_addresses_for_portfolio_job(db_manager, active_hours, max_users_per_job)
            .await?;

    tracing::info!(
        active_wallets = active_wallets.len(),
        active_hours = active_hours,
        max_users_per_job = max_users_per_job,
        "Computing user portfolio OHLC"
    );

    if active_wallets.is_empty() {
        return Ok((0, 0));
    }

    // Map wallet addresses -> user_ids.
    let users_by_wallet = get_users_by_wallets_sql(db_manager, &active_wallets).await?;

    let user_ids: Vec<uuid::Uuid> = users_by_wallet.values().map(|u| u.user_id).collect();
    let user_wallets = get_user_wallets_for_user_ids(db_manager, &user_ids).await?;

    if user_wallets.is_empty() {
        return Ok((0, 0));
    }

    let http = Client::builder()
        .timeout(Duration::from_secs(8))
        .build()
        .unwrap_or_else(|_| Client::new());

    // Cross-user token price cache to avoid repeating DB/Jupiter calls.
    let mut stm_price_cache: HashMap<String, Decimal> = HashMap::new();
    let mut jup_price_cache: HashMap<String, Decimal> = HashMap::new();
    let mut market_cap_sol_cache: HashMap<String, Decimal> = HashMap::new();

    let mut snapshot_rows: Vec<UserPortfolioSnapshotV2Row> = Vec::new();
    let ingest_ts_ms = Utc::now().timestamp_millis();
    let token_holdings_usd_threshold = Decimal::from(5u64);
    // Keyed by (token_mint, is_stm_group).
    let mut token_holdings_hourly: HashMap<(String, bool), TokenHoldingsAgg> = HashMap::new();

    // Compute all snapshots first, then insert as a batch.
    for (user_id, wallet_address_opt, server_wallet_address_opt) in user_wallets {
        let wallet_address_for_snapshot = wallet_address_opt
            .clone()
            .or_else(|| server_wallet_address_opt.clone())
            .unwrap_or_default();

        tracing::info!(
            user_id = %user_id,
            wallet_address = %wallet_address_for_snapshot,
            server_wallet_address = ?server_wallet_address_opt,
            "Updating user portfolio snapshot"
        );
        let mut sol_total_lamports: u128 = 0;

        let mut token_balances_by_mint: HashMap<String, AggregatedMintBalance> = HashMap::new();
        let mut token_balances_by_mint_per_wallet: Vec<HashMap<String, AggregatedMintBalance>> =
            Vec::new();

        let mut addresses: Vec<String> = Vec::new();
        if let Some(wallet_address) = wallet_address_opt.as_ref().filter(|s| !s.is_empty()) {
            addresses.push(wallet_address.clone());
        }
        if let Some(server_wallet) = server_wallet_address_opt.as_ref().filter(|s| !s.is_empty()) {
            addresses.push(server_wallet.clone());
        }

        if addresses.is_empty() {
            tracing::warn!(
                user_id = %user_id,
                "Skipping portfolio computation: no wallet_address/server_wallet_address found"
            );
            continue;
        }

        for address in &addresses {
            let sol_lamports = get_sol_balance_from_rpc(address).await?;
            sol_total_lamports = sol_total_lamports.saturating_add(u128::from(sol_lamports));

            let mut token_balances = get_onchain_token_balances_by_mint(address).await?;
            let wsol_lamports = take_wsol_balance_lamports(&mut token_balances);
            sol_total_lamports = sol_total_lamports.saturating_add(wsol_lamports);

            for (mint, bal) in token_balances.iter() {
                upsert_balance(
                    &mut token_balances_by_mint,
                    mint.clone(),
                    bal.amount_raw,
                    bal.decimals,
                );
            }
            token_balances_by_mint_per_wallet.push(token_balances);
        }

        // Can be uncommented to log token balances for debugging.
        // let max_tokens_to_log = std::env::var("USER_PORTFOLIO_MAX_TOKENS_LOG")
        //     .ok()
        //     .and_then(|raw| raw.parse::<usize>().ok())
        //     .unwrap_or(25);

        // // Logging token balances can get noisy; cap it.
        // let mut token_entries: Vec<String> = Vec::new();
        // for (mint, bal) in token_balances_by_mint.iter().take(max_tokens_to_log) {
        //     token_entries.push(format!(
        //         "{mint}:{amount_raw}({decimals}dec)",
        //         mint = mint,
        //         amount_raw = bal.amount_raw,
        //         decimals = bal.decimals
        //     ));
        // }

        // tracing::info!(
        //     user_id = %user_id,
        //     token_count = token_balances_by_mint.len(),
        //     tokens_sample = %token_entries.join(", "),
        //     "Token balances for user"
        // );

        let sol_value_usd = sol_value_usd_from_lamports(sol_total_lamports, &sol_usd_price_decimal);
        let usdc_balance = current_cluster_usdc_balance(&token_balances_by_mint);

        // Price tokens.
        let mints: Vec<String> = token_balances_by_mint.keys().cloned().collect();
        let indexed_tokens = token_indexing_queries
            .get_tokens_by_mints(&mints)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to load indexed tokens: {e}")))?;
        let indexed_by_mint: HashMap<String, db::IndexedToken> = indexed_tokens
            .into_iter()
            .map(|t| (t.token_mint.clone(), t))
            .collect();

        let mut stm_mints = Vec::new();
        let mut external_mints = Vec::new();
        let mut mint_is_stm_map: HashMap<String, bool> = HashMap::new();

        for mint in &mints {
            // STM classification:
            // - primary: mint ends with VANITY_SUFFIX (your "STM ending tokens" rule)
            // - fallback: creator_address ends with VANITY_SUFFIX (older behavior)
            let mint_is_stm = mint.to_ascii_lowercase().ends_with(&vanity_suffix_lower);
            mint_is_stm_map.insert(mint.clone(), mint_is_stm);

            if mint_is_stm {
                stm_mints.push(mint.clone());
                continue;
            }

            if let Some(t) = indexed_by_mint.get(mint) {
                let creator_is_stm = t
                    .creator_address
                    .to_ascii_lowercase()
                    .ends_with(&vanity_suffix_lower);
                if creator_is_stm {
                    stm_mints.push(mint.clone());
                    mint_is_stm_map.insert(mint.clone(), true);
                } else {
                    external_mints.push(mint.clone());
                    mint_is_stm_map.insert(mint.clone(), false);
                }
            } else {
                external_mints.push(mint.clone());
                mint_is_stm_map.insert(mint.clone(), false);
            }
        }

        // Fetch missing STM prices.
        let stm_missing: Vec<String> = stm_mints
            .iter()
            .filter(|m| !stm_price_cache.contains_key(*m))
            .cloned()
            .collect();
        if !stm_missing.is_empty() {
            let prices = trade_indexing_queries
                .get_latest_prices_batch(&stm_missing, sol_usd_price)
                .await
                .map_err(|e| AppError::Internal(format!("Failed to load STM token prices: {e}")))?;
            for (mint, (price_in_sol, _, mcap_sol)) in prices {
                stm_price_cache.insert(mint.clone(), price_in_sol);
                if hot_hands_enabled {
                    market_cap_sol_cache.insert(mint, mcap_sol);
                }
            }
        }

        // Fetch missing Jupiter prices.
        let external_missing: Vec<String> = external_mints
            .iter()
            .filter(|m| !jup_price_cache.contains_key(*m))
            .cloned()
            .collect();
        if !external_missing.is_empty() {
            for mint in external_missing {
                let decimals = token_balances_by_mint
                    .get(&mint)
                    .map(|b| b.decimals)
                    .unwrap_or(0);
                let price_sol_result =
                    get_external_token_price_sol_per_token_ui(&http, cache_client, &mint, decimals)
                        .await;

                match price_sol_result {
                    Ok(price_sol) if price_sol > Decimal::ZERO => {
                        jup_price_cache.insert(mint, price_sol);
                    }
                    Ok(_) => {
                        // Jupiter gave a zero/non-sensical price; skip this token.
                    }
                    Err(e) => {
                        tracing::warn!(
                            token_mint = %mint,
                            error = %e,
                            "Jupiter quote unavailable for token; skipping token for portfolio calc"
                        );
                    }
                }
            }
        }

        if hot_hands_enabled {
            let missing_mcap: Vec<String> = mints
                .iter()
                .filter(|m| {
                    m.to_ascii_lowercase()
                        .ends_with(vanity_suffix_lower.as_str())
                        && !market_cap_sol_cache.contains_key(*m)
                })
                .cloned()
                .collect();
            if !missing_mcap.is_empty() {
                let batch = trade_indexing_queries
                    .get_latest_prices_batch(&missing_mcap, sol_usd_price)
                    .await
                    .map_err(|e| {
                        AppError::Internal(format!(
                            "Failed to load token market caps (hot hands): {e}"
                        ))
                    })?;
                for (mint, (_, _, mcap_sol)) in batch {
                    market_cap_sol_cache.insert(mint, mcap_sol);
                }
            }

            let net_sol_by_mint = trade_indexing_queries
                .get_net_sol_invested_by_mint_for_wallets(&addresses)
                .await
                .map_err(|e| {
                    AppError::Internal(format!("Failed to load net SOL per mint (hot hands): {e}"))
                })?;

            for (mint, bal) in &token_balances_by_mint {
                // Hot hands: Streamfun tokens only (mint ends with vanity suffix, e.g. `STM`).
                if !mint
                    .to_ascii_lowercase()
                    .ends_with(vanity_suffix_lower.as_str())
                {
                    continue;
                }

                let token_price_sol = if let Some(p) = stm_price_cache.get(mint) {
                    *p
                } else if let Some(p) = jup_price_cache.get(mint) {
                    *p
                } else {
                    continue;
                };

                let token_ui = match decimal_from_u128_scaled(bal.amount_raw, bal.decimals) {
                    Some(v) => v,
                    None => continue,
                };

                let token_value_sol = token_ui * token_price_sol;
                let token_value_usd_part = token_value_sol * &sol_usd_price_decimal;
                if token_value_usd_part < hot_hands_min_holding_usd {
                    continue;
                }

                let mcap_sol = market_cap_sol_cache
                    .get(mint)
                    .copied()
                    .unwrap_or(Decimal::ZERO);
                let mcap_usd = mcap_sol * sol_usd_price_decimal;
                if mcap_usd < hot_hands_min_mcap_usd {
                    continue;
                }

                let net_sol = net_sol_by_mint.get(mint).copied().unwrap_or(Decimal::ZERO);
                let unrealized_sol = token_value_sol - net_sol;
                let unrealized_usd = unrealized_sol * sol_usd_price_decimal;
                if unrealized_usd <= Decimal::ZERO {
                    continue;
                }

                hot_hand_candidates.push(HotHandCandidate {
                    user_id,
                    token_mint: mint.clone(),
                    position_value_usd: token_value_usd_part,
                    unrealized_usd,
                });
            }
        }

        // Aggregate per-token wallet holding counts for tokens worth > $5 per wallet address.
        for wallet_balances in &token_balances_by_mint_per_wallet {
            for (mint, bal) in wallet_balances {
                let token_ui = match decimal_from_u128_scaled(bal.amount_raw, bal.decimals) {
                    Some(v) => v,
                    None => continue,
                };

                let token_price_sol = if let Some(p) = stm_price_cache.get(mint) {
                    *p
                } else if let Some(p) = jup_price_cache.get(mint) {
                    *p
                } else {
                    continue;
                };

                let token_value_sol = token_ui * token_price_sol;
                let token_value_usd_part = token_value_sol * &sol_usd_price_decimal;

                if token_value_usd_part > token_holdings_usd_threshold {
                    let is_stm_group = *mint_is_stm_map.get(mint).unwrap_or(&false);
                    let key = (mint.clone(), is_stm_group);
                    let entry = token_holdings_hourly
                        .entry(key)
                        .or_insert_with(TokenHoldingsAgg::default);
                    entry.wallet_count += 1;
                    entry.total_value_usd += token_value_usd_part;
                    entry.total_amount_ui += token_ui;
                }
            }
        }

        let token_value_usd = total_priced_token_value_usd(
            &token_balances_by_mint,
            &stm_price_cache,
            &jup_price_cache,
            &sol_usd_price_decimal,
        );

        let portfolio_value_usd = &sol_value_usd + &token_value_usd;

        let snapshot_row = UserPortfolioSnapshotV2Row {
            user_id,
            wallet_address: wallet_address_for_snapshot,
            bucket_ts: as_of_bucket_ts,
            portfolio_value_usd: portfolio_value_usd.to_f64().unwrap_or(0.0),
            sol_usd_price,
            sol_value_usd: sol_value_usd.to_f64().unwrap_or(0.0),
            token_value_usd: token_value_usd.to_f64().unwrap_or(0.0),
            usdc_balance: usdc_balance
                .round_dp(u32::from(USDC_DECIMALS))
                .to_f64()
                .unwrap_or(0.0),
            source: "portfolio_job".to_string(),
            ingest_ts_ms,
        };

        snapshot_rows.push(snapshot_row);
    }

    if !snapshot_rows.is_empty() {
        clickhouse_client
            .insert_user_portfolio_snapshot_rows(&snapshot_rows)
            .await?;
    }

    // Insert token holdings aggregates for downstream “most held token” APIs.
    if !token_holdings_hourly.is_empty() {
        let token_rows = token_holdings_hourly
            .into_iter()
            .map(|((token_mint, is_stm_group), agg)| {
                let token_group = if is_stm_group {
                    "STM".to_string()
                } else {
                    "OTHER".to_string()
                };

                crate::services::clickhouse::TokenHoldingsHourlyV2Row {
                    token_mint,
                    token_group,
                    bucket_ts: as_of_bucket_ts,
                    wallet_count: agg.wallet_count,
                    total_value_usd: agg.total_value_usd.to_f64().unwrap_or(0.0),
                    total_amount_ui: agg.total_amount_ui.to_f64().unwrap_or(0.0),
                    ingest_ts_ms,
                }
            })
            .collect::<Vec<_>>();

        if !token_rows.is_empty() {
            clickhouse_client
                .insert_token_holdings_hourly_rows(&token_rows)
                .await?;
        }
    }

    if hot_hands_enabled {
        // One row per user: the qualifying STM token with the highest USD position value
        // (tie-break: higher unrealized PnL on that token).
        let mut best_per_user: HashMap<uuid::Uuid, (String, Decimal, Decimal)> = HashMap::new();
        for c in hot_hand_candidates {
            best_per_user
                .entry(c.user_id)
                .and_modify(|(mint, unreal, val)| {
                    let better = c.position_value_usd > *val
                        || (c.position_value_usd == *val && c.unrealized_usd > *unreal);
                    if better {
                        *mint = c.token_mint.clone();
                        *unreal = c.unrealized_usd;
                        *val = c.position_value_usd;
                    }
                })
                .or_insert((c.token_mint, c.unrealized_usd, c.position_value_usd));
        }

        let mut ranked: Vec<(uuid::Uuid, String, Decimal)> = best_per_user
            .into_iter()
            .map(|(uid, (mint, pnl, _))| (uid, mint, pnl))
            .collect();
        ranked.sort_by(|a, b| b.2.cmp(&a.2));
        ranked.truncate(hot_hands_max_users);

        let hot_rows: Vec<HotHandsV2Row> = ranked
            .into_iter()
            .map(|(user_id, token_mint, unrealized_usd)| HotHandsV2Row {
                user_id,
                token_mint,
                unrealised_pnl_usd: unrealized_usd.to_f64().unwrap_or(0.0),
                bucket_ts: as_of_bucket_ts,
                ingest_ts_ms,
            })
            .collect();

        if !hot_rows.is_empty() {
            clickhouse_client.insert_hot_hands_rows(&hot_rows).await?;
        }
    }

    Ok((snapshot_rows.len(), snapshot_rows.len()))
}

pub fn compute_as_of_bucket_ts_from_now() -> i64 {
    bucket_ts_hourly(Utc::now().timestamp_millis())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn take_wsol_balance_removes_quote_mint_from_token_balances() {
        let mut balances = HashMap::from([
            (
                QUOTE_MINT.to_string(),
                AggregatedMintBalance {
                    amount_raw: 500_000_000,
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

        assert_eq!(wsol_lamports, 500_000_000);
        assert!(!balances.contains_key(&QUOTE_MINT.to_string()));
        assert!(balances.contains_key("MintA"));
    }

    #[test]
    fn sol_value_counts_wsol_while_token_value_excludes_it() {
        let sol_price = Decimal::from(150u64);
        let mut balances = HashMap::from([
            (
                QUOTE_MINT.to_string(),
                AggregatedMintBalance {
                    amount_raw: 500_000_000,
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
        let total_sol_lamports =
            1_000_000_000u128.saturating_add(take_wsol_balance_lamports(&mut balances));

        let sol_value_usd = sol_value_usd_from_lamports(total_sol_lamports, &sol_price);
        let stm_price_cache = HashMap::from([("MintA".to_string(), Decimal::new(2, 2))]);
        let token_value_usd =
            total_priced_token_value_usd(&balances, &stm_price_cache, &HashMap::new(), &sol_price);

        assert_eq!(sol_value_usd, Decimal::from(225u64));
        assert_eq!(token_value_usd, Decimal::from(6u64));
    }

    #[test]
    fn portfolio_total_value_is_same_for_native_or_wsol_sol() {
        let sol_price = Decimal::from(150u64);

        let native_total_value_usd = sol_value_usd_from_lamports(1_500_000_000, &sol_price);

        let mut wsol_balances = HashMap::from([(
            QUOTE_MINT.to_string(),
            AggregatedMintBalance {
                amount_raw: 1_500_000_000,
                decimals: 9,
            },
        )]);
        let wsol_lamports = take_wsol_balance_lamports(&mut wsol_balances);
        let wsol_total_value_usd = sol_value_usd_from_lamports(wsol_lamports, &sol_price);
        let token_value_usd = total_priced_token_value_usd(
            &wsol_balances,
            &HashMap::new(),
            &HashMap::new(),
            &sol_price,
        );

        assert_eq!(native_total_value_usd, Decimal::from(225u64));
        assert_eq!(wsol_total_value_usd, native_total_value_usd);
        assert_eq!(token_value_usd, Decimal::ZERO);
    }

    #[test]
    fn current_cluster_usdc_balance_only_uses_canonical_mint() {
        let mut balances = HashMap::new();
        balances.insert(
            "FakeUsdc111111111111111111111111111111111111".to_string(),
            AggregatedMintBalance {
                amount_raw: 5_000_000,
                decimals: 6,
            },
        );
        balances.insert(
            crate::services::asset_mints::current_cluster_usdc_mint_str().to_string(),
            AggregatedMintBalance {
                amount_raw: 7_250_000,
                decimals: USDC_DECIMALS,
            },
        );

        assert_eq!(
            current_cluster_usdc_balance(&balances),
            Decimal::from_i128_with_scale(7_250_000, u32::from(USDC_DECIMALS))
        );
    }
}
