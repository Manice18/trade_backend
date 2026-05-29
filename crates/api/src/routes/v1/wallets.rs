//! Wallet routes for /api/v1/wallets/*

use crate::handlers::{
    get_holding_pnl, get_user_balance, get_user_transactions, get_wallet_portfolio_chart,
};
use crate::state::AppState;
use axum::{routing::get, Router};

/// Create the wallets router
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/{wallet_address}/balance", get(get_user_balance))
        .route(
            "/{wallet_address}/portfolio-ohlc",
            get(get_wallet_portfolio_chart),
        )
        .route("/{wallet_address}/transactions", get(get_user_transactions))
        .route(
            "/{wallet_address}/holdings/{token_mint}/pnl",
            get(get_holding_pnl),
        )
}
