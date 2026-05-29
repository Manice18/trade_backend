use std::sync::Arc;
use std::time::Duration as StdDuration;

use chrono::Duration;
use db::{
    DatabaseManager, TokenIndexingQueries, TokenPolicy, TradeV2Queries, UpsertTokenPolicyParams,
    VirtualPoolQueries,
};
use reqwest::Client;
use serde_json::json;
use token_trading::{TradingService, QUOTE_MINT};

use crate::services::solana_tracker_tokens::{fetch_exact_tracker_token, SolanaTrackerTokenRecord};
use crate::services::token_market::{
    build_market_profile, majors_allowlist_from_env, owned_read_majors_allowlist_from_env,
    tracker_backed_external_profile,
};
use crate::state::AppState;

const DEFAULT_BOOTSTRAP_POLL_MS: u64 = 500;
const DEFAULT_BOOTSTRAP_BATCH_SIZE: i64 = 32;
const DEFAULT_JUPITER_PROBE_AMOUNT: &str = "1000000";

fn configured_jupiter_api_key() -> Option<String> {
    std::env::var("JUPITER_API_KEY")
        .ok()
        .filter(|value| !value.trim().is_empty())
}

fn configured_jupiter_base_url(jupiter_api_key: Option<&String>) -> String {
    let default_base_url = if jupiter_api_key.is_some() {
        "https://api.jup.ag/swap/v1"
    } else {
        "https://lite-api.jup.ag/swap/v1"
    };
    std::env::var("JUPITER_API_BASE_URL").unwrap_or_else(|_| default_base_url.to_string())
}

async fn probe_jupiter_route_available_with_client(
    client: &Client,
    jupiter_base_url: &str,
    jupiter_api_key: Option<&String>,
    token_mint: &str,
) -> bool {
    let mut request = client
        .get(format!("{}/quote", jupiter_base_url.trim_end_matches('/')))
        .query(&[
            ("inputMint", QUOTE_MINT.to_string()),
            ("outputMint", token_mint.to_string()),
            (
                "amount",
                std::env::var("TOKEN_POLICY_BOOTSTRAP_JUPITER_PROBE_AMOUNT")
                    .unwrap_or_else(|_| DEFAULT_JUPITER_PROBE_AMOUNT.to_string()),
            ),
            ("slippageBps", "100".to_string()),
            ("swapMode", "ExactIn".to_string()),
        ]);

    if let Some(api_key) = jupiter_api_key {
        request = request.header("x-api-key", api_key);
    }

    match request.send().await {
        Ok(response) if response.status().is_success() => {
            match response.json::<serde_json::Value>().await {
                Ok(payload) => payload
                    .get("outAmount")
                    .and_then(serde_json::Value::as_str)
                    .map(|value| value != "0")
                    .unwrap_or(false),
                Err(error) => {
                    tracing::debug!(error = %error, token_mint = %token_mint, "Failed to parse Jupiter bootstrap probe response");
                    false
                }
            }
        }
        Ok(response) => {
            tracing::debug!(
                token_mint = %token_mint,
                status = %response.status(),
                "Jupiter bootstrap probe returned non-success status"
            );
            false
        }
        Err(error) => {
            tracing::debug!(error = %error, token_mint = %token_mint, "Jupiter bootstrap probe failed");
            false
        }
    }
}

pub async fn probe_jupiter_route_available(token_mint: &str) -> bool {
    let jupiter_api_key = configured_jupiter_api_key();
    let jupiter_base_url = configured_jupiter_base_url(jupiter_api_key.as_ref());
    let client = Client::builder()
        .timeout(StdDuration::from_secs(5))
        .build()
        .unwrap_or_else(|_| Client::new());
    probe_jupiter_route_available_with_client(
        &client,
        &jupiter_base_url,
        jupiter_api_key.as_ref(),
        token_mint,
    )
    .await
}

#[derive(Clone)]
pub struct TokenPolicyBootstrapContext {
    trade_v2_queries: TradeV2Queries,
    virtual_pool_queries: VirtualPoolQueries,
    token_indexing_queries: TokenIndexingQueries,
    trading_service: Option<Arc<TradingService>>,
    client: Client,
    jupiter_base_url: String,
    jupiter_api_key: Option<String>,
    majors_allowlist: std::collections::HashSet<String>,
    owned_read_allowlist: std::collections::HashSet<String>,
    poll_interval: StdDuration,
    batch_size: i64,
}

impl TokenPolicyBootstrapContext {
    pub fn from_state(state: &AppState) -> Self {
        Self::from_parts(
            state.db_manager.clone(),
            state.trading_service.clone(),
            state.token_indexing_queries.clone(),
        )
    }

    pub fn from_parts(
        db_manager: DatabaseManager,
        trading_service: Option<Arc<TradingService>>,
        token_indexing_queries: TokenIndexingQueries,
    ) -> Self {
        let jupiter_api_key = configured_jupiter_api_key();

        Self {
            trade_v2_queries: TradeV2Queries::new(db_manager.write_pool().clone()),
            virtual_pool_queries: VirtualPoolQueries::new(db_manager.read_pool().clone()),
            token_indexing_queries,
            trading_service,
            client: Client::builder()
                .timeout(StdDuration::from_secs(5))
                .build()
                .unwrap_or_else(|_| Client::new()),
            jupiter_base_url: configured_jupiter_base_url(jupiter_api_key.as_ref()),
            jupiter_api_key,
            majors_allowlist: majors_allowlist_from_env(),
            owned_read_allowlist: owned_read_majors_allowlist_from_env(),
            poll_interval: StdDuration::from_millis(
                std::env::var("TOKEN_POLICY_BOOTSTRAP_POLL_MS")
                    .ok()
                    .and_then(|raw| raw.parse::<u64>().ok())
                    .unwrap_or(DEFAULT_BOOTSTRAP_POLL_MS)
                    .max(100),
            ),
            batch_size: std::env::var("TOKEN_POLICY_BOOTSTRAP_BATCH_SIZE")
                .ok()
                .and_then(|raw| raw.parse::<i64>().ok())
                .unwrap_or(DEFAULT_BOOTSTRAP_BATCH_SIZE)
                .max(1),
        }
    }

    fn quote_endpoint(&self) -> String {
        format!("{}/quote", self.jupiter_base_url.trim_end_matches('/'))
    }

    async fn jupiter_route_available(&self, token_mint: &str) -> bool {
        probe_jupiter_route_available_with_client(
            &self.client,
            &self.jupiter_base_url,
            self.jupiter_api_key.as_ref(),
            token_mint,
        )
        .await
    }
}

fn resolve_external_token_policy_metadata(
    token_metadata: Option<&db::IndexedToken>,
    tracker_token: Option<&SolanaTrackerTokenRecord>,
) -> (Option<String>, Option<String>, Option<i16>) {
    if let Some(token_metadata) = token_metadata {
        return (
            Some(token_metadata.token_symbol.clone()),
            Some(token_metadata.token_name.clone()),
            None,
        );
    }

    (
        tracker_token.and_then(|token| token.symbol.clone()),
        tracker_token.and_then(|token| token.name.clone()),
        tracker_token
            .and_then(|token| token.decimals)
            .map(i16::from),
    )
}

pub async fn bootstrap_token_policy_once(
    context: &TokenPolicyBootstrapContext,
    token_mint: &str,
) -> Result<TokenPolicy, String> {
    let existing_policy = context
        .trade_v2_queries
        .get_token_policy(token_mint)
        .await
        .map_err(|e| format!("failed to load existing token policy: {e}"))?;
    if let Some(policy) = existing_policy.as_ref() {
        if policy.source != "home_feed_admin" {
            return Ok(policy.clone());
        }
    }

    let pool = context
        .virtual_pool_queries
        .get_pool_by_token(token_mint)
        .await
        .map_err(|e| format!("failed to load virtual pool: {e}"))?;
    let onchain_stream_pool_exists = match context.trading_service.as_ref() {
        Some(service) => service
            .stream_pool_exists_on_current_cluster(token_mint)
            .await
            .map_err(|e| format!("failed to probe stream.fun pool on chain: {e}"))?,
        None => false,
    };
    let token_metadata = context
        .token_indexing_queries
        .get_tokens_by_mints(&[token_mint.to_string()])
        .await
        .map_err(|e| format!("failed to load token metadata: {e}"))?
        .into_iter()
        .next();
    let jupiter_enabled = context.jupiter_route_available(token_mint).await;
    let pump_enabled = pool.is_some() || onchain_stream_pool_exists;
    let tracker_token = if !pump_enabled && jupiter_enabled && token_metadata.is_none() {
        fetch_exact_tracker_token(&context.client, None, token_mint).await
    } else {
        None
    };
    let market_profile = if pump_enabled {
        build_market_profile(
            None,
            true,
            &context.majors_allowlist,
            &context.owned_read_allowlist,
            token_mint,
        )
    } else if jupiter_enabled {
        tracker_backed_external_profile(token_mint, &context.majors_allowlist)
    } else {
        build_market_profile(
            None,
            false,
            &context.majors_allowlist,
            &context.owned_read_allowlist,
            token_mint,
        )
    };

    let mut risk_flags = vec!["auto_seeded"];
    if token_metadata.is_none() {
        risk_flags.push("unverified_metadata");
    }

    let tradability_status = if pump_enabled || jupiter_enabled {
        "active"
    } else {
        "restricted"
    };
    let unsupported_reason = if tradability_status != "active" {
        Some("provider_not_supported".to_string())
    } else {
        None
    };
    let (resolved_symbol, resolved_name, resolved_decimals) =
        resolve_external_token_policy_metadata(token_metadata.as_ref(), tracker_token.as_ref());

    let policy = context
        .trade_v2_queries
        .upsert_token_policy(UpsertTokenPolicyParams {
            mint: token_mint.to_string(),
            symbol: resolved_symbol,
            name: resolved_name,
            decimals: resolved_decimals,
            image_url: token_metadata.as_ref().map(|value| value.token_uri.clone()),
            tradability_status: tradability_status.to_string(),
            unsupported_reason,
            risk_flags: json!(risk_flags),
            provider_flags: json!({
                "pump_stm": pump_enabled,
                "jupiter": jupiter_enabled,
            }),
            market_mode: market_profile.market_mode.clone(),
            launchpad_source: market_profile.launchpad_source.clone(),
            execution_provider: if tradability_status == "active" {
                market_profile.execution_provider.clone()
            } else {
                "disabled".to_string()
            },
            data_provider: market_profile.data_provider.clone(),
            execution_tier: market_profile.execution_tier.clone(),
            data_tier: market_profile.data_tier.clone(),
            read_provider: market_profile.read_provider.clone(),
            read_tier: market_profile.read_tier.clone(),
            primary_pair_id: market_profile.primary_pair_id.clone(),
            home_feed_hot: existing_policy
                .as_ref()
                .map(|existing| existing.home_feed_hot)
                .unwrap_or(false),
            manual_hot_override: existing_policy
                .as_ref()
                .and_then(|existing| existing.manual_hot_override),
            manual_override_updated_at: existing_policy
                .as_ref()
                .and_then(|existing| existing.manual_override_updated_at),
            is_hot: market_profile.is_hot_compat,
            source: existing_policy
                .as_ref()
                .map(|existing| existing.source.clone())
                .unwrap_or_else(|| "auto_seed".to_string()),
        })
        .await
        .map_err(|e| format!("failed to upsert token policy: {e}"))?;

    tracing::info!(
        token_mint = %token_mint,
        pump_enabled,
        jupiter_enabled,
        market_mode = %market_profile.market_mode,
        execution_provider = %market_profile.execution_provider,
        data_provider = %market_profile.data_provider,
        tradability_status,
        "Bootstrapped token policy"
    );

    Ok(policy)
}

pub async fn run_token_policy_bootstrap_loop(context: TokenPolicyBootstrapContext) {
    tracing::info!(
        poll_interval_ms = context.poll_interval.as_millis(),
        batch_size = context.batch_size,
        "Token policy bootstrap loop started"
    );

    let mut interval = tokio::time::interval(context.poll_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        interval.tick().await;

        let requests = match context
            .trade_v2_queries
            .claim_token_policy_bootstrap_requests(context.batch_size)
            .await
        {
            Ok(requests) => requests,
            Err(error) => {
                tracing::warn!(error = %error, "Failed to claim token policy bootstrap requests");
                continue;
            }
        };

        for request in requests {
            if let Err(error) = process_bootstrap_request(&context, &request.mint).await {
                let retry_after =
                    Duration::seconds(i64::from(request.attempt_count.max(1) * 2).min(60));
                if let Err(mark_error) = context
                    .trade_v2_queries
                    .retry_token_policy_bootstrap_request(&request.mint, &error, retry_after)
                    .await
                {
                    tracing::warn!(
                        error = %mark_error,
                        mint = %request.mint,
                        "Failed to reschedule token policy bootstrap request"
                    );
                }
            } else if let Err(error) = context
                .trade_v2_queries
                .complete_token_policy_bootstrap_request(&request.mint)
                .await
            {
                tracing::warn!(
                    error = %error,
                    mint = %request.mint,
                    "Failed to complete token policy bootstrap request"
                );
            }
        }
    }
}

async fn process_bootstrap_request(
    context: &TokenPolicyBootstrapContext,
    token_mint: &str,
) -> Result<(), String> {
    let _ = bootstrap_token_policy_once(context, token_mint).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use chrono::Utc;

    use super::*;

    #[test]
    fn resolve_external_token_policy_metadata_prefers_tracker_when_local_metadata_missing() {
        let tracker_token = SolanaTrackerTokenRecord {
            token_mint: "mint".to_string(),
            name: Some("Wrapped Bitcoin".to_string()),
            symbol: Some("WBTC".to_string()),
            image_url: Some("https://example.com/wbtc.png".to_string()),
            decimals: Some(8),
            price_usd: Some(85_000.0),
            market_cap_usd: Some(1_700_000_000.0),
            price_change_pct_24h: None,
            updated_at_ms: None,
        };

        let (symbol, name, decimals) =
            resolve_external_token_policy_metadata(None, Some(&tracker_token));

        assert_eq!(symbol.as_deref(), Some("WBTC"));
        assert_eq!(name.as_deref(), Some("Wrapped Bitcoin"));
        assert_eq!(decimals, Some(8));
    }

    #[test]
    fn resolve_external_token_policy_metadata_does_not_default_decimals_to_six() {
        let indexed_token = db::IndexedToken {
            id: uuid::Uuid::new_v4(),
            token_mint: "mint".to_string(),
            create_transaction_hash: "tx".to_string(),
            creator_address: "creator".to_string(),
            token_name: "Local Token".to_string(),
            token_symbol: "LOC".to_string(),
            token_uri: "https://example.com/token.json".to_string(),
            virtual_pool_address: None,
            config_address: None,
            escrow_address: None,
            total_supply: rust_decimal::Decimal::ZERO,
            created_at: Utc::now(),
        };

        let (symbol, name, decimals) =
            resolve_external_token_policy_metadata(Some(&indexed_token), None);

        assert_eq!(symbol.as_deref(), Some("LOC"));
        assert_eq!(name.as_deref(), Some("Local Token"));
        assert_eq!(decimals, None);
    }
}
