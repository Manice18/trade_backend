//! User balance API handler.
//!
//! Provides SOL balance and token holdings with PnL data for a user's wallet.

use axum::{
    extract::{Path, Query, State},
    response::Json,
};
use db::TradeV2Queries;
use serde::Deserialize;
use shared::Result;
use tracing::instrument;
use utoipa::IntoParams;

use crate::handlers::wallet_access::ensure_user_owns_wallet;
use crate::middleware::AuthenticatedUser;
use crate::services::user_balance_snapshot::{
    get_cached_or_build_user_balance_snapshot, UserBalanceResponse,
};
use crate::state::AppState;

/// Path parameters for balance endpoint
#[derive(Debug, Deserialize)]
pub struct BalancePath {
    pub wallet_address: String,
}

/// Query parameters for balance endpoint
#[derive(Debug, Default, Deserialize, IntoParams)]
pub struct BalanceQuery {
    /// When true, bypass cached balance data and rebuild a fresh snapshot.
    #[serde(default)]
    pub refresh: bool,
}

/// Get user's balance and token holdings with PnL.
///
/// Returns SOL balance from Solana RPC and token holdings from on-chain
/// token accounts (SPL Token + Token-2022). Includes all positive on-chain
/// balances, with DB-driven metadata and PnL enrichment when available.
///
/// Users can only view their own wallet balance (both embedded and server wallets).
#[utoipa::path(
    get,
    path = "/api/v1/wallets/{wallet_address}/balance",
    params(
        ("wallet_address" = String, Path, description = "User's wallet address (embedded or server)"),
        BalanceQuery,
    ),
    responses(
        (status = 200, description = "User balance with token holdings", body = UserBalanceResponse),
        (status = 401, description = "Unauthorized - missing or invalid JWT"),
        (status = 403, description = "Forbidden - can only view your own wallet balance"),
        (status = 500, description = "Internal server error")
    ),
    security(("bearer_auth" = [])),
    tag = "Wallets"
)]
#[instrument(skip(state, user), fields(wallet = %path.wallet_address, refresh = query.refresh))]
pub async fn get_user_balance(
    State(state): State<AppState>,
    user: AuthenticatedUser,
    Path(path): Path<BalancePath>,
    Query(query): Query<BalanceQuery>,
) -> Result<Json<UserBalanceResponse>> {
    ensure_user_owns_wallet(&user, &path.wallet_address, "balance")?;
    let trade_v2_queries = TradeV2Queries::new(state.db_manager.read_pool().clone());

    let response = get_cached_or_build_user_balance_snapshot(
        user.user_id,
        &path.wallet_address,
        &state.token_indexing_queries,
        &state.trade_indexing_queries,
        &trade_v2_queries,
        state.cache_client.as_deref(),
        state.trading_cache.as_deref(),
        query.refresh,
    )
    .await?;

    Ok(Json(response))
}

#[cfg(test)]
mod tests {
    use super::BalanceQuery;

    #[test]
    fn balance_query_defaults_refresh_to_false() {
        let query: BalanceQuery = serde_json::from_str("{}").expect("query should deserialize");
        assert!(!query.refresh);
    }

    #[test]
    fn balance_query_accepts_refresh_true() {
        let query: BalanceQuery =
            serde_json::from_str(r#"{"refresh":true}"#).expect("query should deserialize");
        assert!(query.refresh);
    }
}
