//! Wallet portfolio chart API handler.
//!
//! Provides hourly portfolio balance history derived from ClickHouse snapshots.

use axum::{
    extract::{Path, Query},
    response::Json,
};
use serde::Deserialize;
use shared::types::WalletPortfolioChartData;
use shared::{AppError, Result};
use tracing::instrument;
use utoipa::IntoParams;

use crate::handlers::wallet_access::ensure_user_owns_wallet;
use crate::middleware::AuthenticatedUser;
use crate::services::clickhouse::ClickHouseClient;
use crate::services::wallet_portfolio_chart::{
    fetch_wallet_portfolio_chart_data, is_supported_wallet_portfolio_window,
};

/// Path parameters for wallet portfolio chart endpoint
#[derive(Debug, Deserialize)]
pub struct WalletPortfolioChartPath {
    pub wallet_address: String,
}

/// Query parameters for wallet portfolio chart endpoint
#[derive(Debug, Deserialize, IntoParams)]
pub struct WalletPortfolioChartQuery {
    /// Chart window: one of `24h`, `1W`, `1M`, `6M`, or `ALL`
    pub window: String,
}

/// Get the authenticated user's wallet portfolio chart.
///
/// Returns a rolling hourly series derived from the latest stored portfolio snapshots
/// for the authenticated user's combined wallet portfolio.
#[utoipa::path(
    get,
    path = "/api/v1/wallets/{wallet_address}/portfolio-ohlc",
    params(
        ("wallet_address" = String, Path, description = "User's wallet address (embedded or server)"),
        WalletPortfolioChartQuery,
    ),
    responses(
        (status = 200, description = "Wallet portfolio chart series", body = WalletPortfolioChartData),
        (status = 400, description = "Bad request - invalid window"),
        (status = 401, description = "Unauthorized - missing or invalid JWT"),
        (status = 403, description = "Forbidden - can only view your own wallet portfolio chart"),
        (status = 404, description = "No wallet portfolio snapshot found"),
        (status = 503, description = "ClickHouse unavailable")
    ),
    security(("bearer_auth" = [])),
    tag = "Wallets"
)]
#[instrument(skip(user), fields(wallet = %path.wallet_address, window = %query.window))]
pub async fn get_wallet_portfolio_chart(
    user: AuthenticatedUser,
    Path(path): Path<WalletPortfolioChartPath>,
    Query(query): Query<WalletPortfolioChartQuery>,
) -> Result<Json<WalletPortfolioChartData>> {
    ensure_user_owns_wallet(&user, &path.wallet_address, "portfolio chart")?;

    if !is_supported_wallet_portfolio_window(&query.window) {
        return Err(AppError::BadRequest(format!(
            "Invalid window '{}'. Must be one of 24h, 1W, 1M, 6M, ALL",
            query.window
        )));
    }

    let clickhouse = ClickHouseClient::from_env().ok_or_else(|| {
        AppError::ServiceUnavailable(
            "Wallet portfolio chart requires ClickHouse. Set CLICKHOUSE_ENABLED=true and CLICKHOUSE_HTTP_URL."
                .to_string(),
        )
    })?;

    let data = fetch_wallet_portfolio_chart_data(&clickhouse, user.user_id, &query.window)
        .await?
        .ok_or_else(|| AppError::NotFound("Wallet portfolio snapshot not found".to_string()))?;

    Ok(Json(data))
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn auth_user(wallet_address: &str, server_wallet_address: Option<&str>) -> AuthenticatedUser {
        AuthenticatedUser {
            user_id: Uuid::nil(),
            privy_user_id: String::new(),
            wallet_address: wallet_address.to_string(),
            delegation_status: "none".to_string(),
            username: "tester".to_string(),
            server_wallet_id: None,
            server_wallet_address: server_wallet_address.map(ToString::to_string),
        }
    }

    #[tokio::test]
    async fn rejects_foreign_wallet_access() {
        let result = get_wallet_portfolio_chart(
            auth_user("embedded-wallet", Some("server-wallet")),
            Path(WalletPortfolioChartPath {
                wallet_address: "foreign-wallet".to_string(),
            }),
            Query(WalletPortfolioChartQuery {
                window: "24h".to_string(),
            }),
        )
        .await;

        match result.expect_err("foreign wallet should be rejected") {
            AppError::Forbidden(message) => {
                assert_eq!(message, "Can only view your own wallet portfolio chart");
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[tokio::test]
    async fn rejects_invalid_window_before_clickhouse_lookup() {
        let result = get_wallet_portfolio_chart(
            auth_user("embedded-wallet", Some("server-wallet")),
            Path(WalletPortfolioChartPath {
                wallet_address: "embedded-wallet".to_string(),
            }),
            Query(WalletPortfolioChartQuery {
                window: "7D".to_string(),
            }),
        )
        .await;

        match result.expect_err("invalid window should be rejected") {
            AppError::BadRequest(message) => {
                assert!(message.contains("Invalid window '7D'"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }
}
