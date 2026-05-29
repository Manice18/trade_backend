//! Holdings API handlers.
//!
//! Provides PnL data for user token holdings.

use axum::{
    extract::{Path, State},
    response::Json,
};
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use shared::{AppError, Result};
use tracing::instrument;
use utoipa::ToSchema;

use crate::handlers::wallet_access::ensure_user_owns_wallet;
use crate::middleware::AuthenticatedUser;
use crate::services::position_accounting::{
    compute_open_position_metrics, replay_wallet_position_trades,
};
use crate::services::sol_price::get_sol_price_usd;
use crate::services::user_balance_snapshot::{
    decimal_from_u128_scaled, get_onchain_token_balances_by_mint,
};
use crate::state::AppState;

/// Path parameters for holding PnL endpoint
#[derive(Debug, Deserialize)]
pub struct HoldingPnlPath {
    pub wallet_address: String,
    pub token_mint: String,
}

/// PnL response for a user's token holding
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct HoldingPnlResponse {
    /// Current token balance from on-chain token accounts.
    pub token_balance: f64,
    /// Current value in USD
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value_usd: Option<f64>,
    /// Current value in SOL
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value_sol: Option<f64>,
    /// Average remaining cost per token in USD.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avg_cost_usd: Option<f64>,
    /// Total remaining cost basis in USD.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_basis_usd: Option<f64>,
    /// Unrealized PnL in USD for the currently held quantity.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pnl_usd: Option<f64>,
    /// Unrealized PnL percentage for the currently held quantity.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pnl_pct: Option<f64>,
}

/// Get PnL data for a user's token holding.
///
/// Returns profit/loss metrics for a specific token in the user's wallet.
/// Users can only view their own wallet PnL (both embedded and server wallets).
#[utoipa::path(
    get,
    path = "/api/v1/wallets/{wallet_address}/holdings/{token_mint}/pnl",
    params(
        ("wallet_address" = String, Path, description = "User's wallet address (embedded or server)"),
        ("token_mint" = String, Path, description = "Token mint address"),
    ),
    responses(
        (status = 200, description = "PnL data for the holding", body = HoldingPnlResponse),
        (status = 401, description = "Unauthorized - missing or invalid JWT"),
        (status = 403, description = "Forbidden - can only view your own wallet PnL"),
        (status = 404, description = "No trading history found for this wallet/token")
    ),
    security(("bearer_auth" = [])),
    tag = "Wallets"
)]
#[instrument(skip(state, user), fields(wallet = %path.wallet_address, token = %path.token_mint))]
pub async fn get_holding_pnl(
    State(state): State<AppState>,
    user: AuthenticatedUser,
    Path(path): Path<HoldingPnlPath>,
) -> Result<Json<HoldingPnlResponse>> {
    ensure_user_owns_wallet(&user, &path.wallet_address, "PnL")?;

    // Get SOL/USD price from cache (refreshed by background job)
    let sol_usd_price =
        get_sol_price_usd(state.cache_client.as_deref(), "wallet_holdings_pnl").await;

    let trades = state
        .trade_indexing_queries
        .get_wallet_position_trades(&path.wallet_address, std::slice::from_ref(&path.token_mint))
        .await
        .map_err(|e| AppError::Internal(format!("Database error: {e}")))?;
    if trades.is_empty() {
        return Err(AppError::NotFound(format!(
            "No trading history found for wallet {} and token {}",
            path.wallet_address, path.token_mint
        )));
    }

    let replay = replay_wallet_position_trades(
        &trades,
        Decimal::from_f64(sol_usd_price).unwrap_or(Decimal::ZERO),
    );
    let onchain_balances = get_onchain_token_balances_by_mint(&path.wallet_address).await?;
    let token_balance = onchain_balances
        .get(&path.token_mint)
        .and_then(|balance| decimal_from_u128_scaled(balance.amount_raw, balance.decimals))
        .unwrap_or(Decimal::ZERO);
    let current_price_sol = state
        .trade_indexing_queries
        .get_latest_prices_batch(std::slice::from_ref(&path.token_mint), sol_usd_price)
        .await
        .map_err(|e| AppError::Internal(format!("Database error: {e}")))?
        .get(&path.token_mint)
        .map(|(price_sol, _, _)| *price_sol)
        .filter(|price| *price > Decimal::ZERO);
    let open_position = compute_open_position_metrics(
        replay.positions_by_mint.get(&path.token_mint),
        token_balance,
        current_price_sol,
        Decimal::from_f64(sol_usd_price).unwrap_or(Decimal::ZERO),
    );

    let avg_cost_usd = match (open_position.cost_basis_usd, token_balance) {
        (Some(cost_basis_usd), balance) if balance > Decimal::ZERO => {
            Some(cost_basis_usd / balance)
        }
        _ => None,
    };

    Ok(Json(HoldingPnlResponse {
        token_balance: token_balance.to_f64().unwrap_or(0.0),
        value_usd: open_position.value_usd.and_then(|value| value.to_f64()),
        value_sol: open_position.value_sol.and_then(|value| value.to_f64()),
        avg_cost_usd: avg_cost_usd.and_then(|value| value.to_f64()),
        cost_basis_usd: open_position
            .cost_basis_usd
            .and_then(|value| value.to_f64()),
        pnl_usd: open_position.pnl_usd.and_then(|value| value.to_f64()),
        pnl_pct: open_position.pnl_pct.and_then(|value| value.to_f64()),
    }))
}
