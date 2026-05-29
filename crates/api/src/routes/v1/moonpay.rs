//! MoonPay routes
//!
//! Routes for MoonPay fiat-to-crypto on-ramp integration.

use axum::{
    extract::DefaultBodyLimit,
    routing::{get, post},
    Router,
};

use crate::handlers::moonpay::{get_transaction, handle_webhook, sign_url};
use crate::handlers::WEBHOOK_BODY_LIMIT_BYTES;
use crate::state::AppState;

/// Create MoonPay routes
///
/// Available endpoints:
/// - POST /sign-url - Sign a MoonPay widget URL
/// - GET /transaction/:transaction_id - Get transaction status
/// - POST /webhook - Receive MoonPay webhooks
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/sign-url", post(sign_url))
        .route("/transaction/{transaction_id}", get(get_transaction))
        .route(
            "/webhook",
            post(handle_webhook).layer(DefaultBodyLimit::max(WEBHOOK_BODY_LIMIT_BYTES)),
        )
}
