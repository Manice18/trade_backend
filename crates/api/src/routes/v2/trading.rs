//! Trading routes for /api/v2/trade/*
//!
//! - POST /quote - Canonical quote endpoint
//! - POST /swap - Canonical swap endpoint
//! - GET /{order_id}/status - Canonical order status endpoint

use crate::handlers::trading_hot_path::{
    create_hot_trading_session, get_hot_trading_session, refresh_hot_trading_session,
    revoke_hot_trading_session,
};
use crate::handlers::trading_v2_canonical::{
    get_trade_status_v2, post_trade_quote_v2, swap_handler_v2,
};
use crate::state::AppState;
use axum::{
    routing::{delete, get, post},
    Router,
};

/// Create the trading router (v2)
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/quote", post(post_trade_quote_v2))
        .route("/swap", post(swap_handler_v2))
        .route("/session", post(create_hot_trading_session))
        .route("/session", get(get_hot_trading_session))
        .route("/session", delete(revoke_hot_trading_session))
        .route("/session/refresh", post(refresh_hot_trading_session))
        .route("/{order_id}/status", get(get_trade_status_v2))
}
