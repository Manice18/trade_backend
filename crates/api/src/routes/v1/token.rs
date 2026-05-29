//! Token analytics and creation routes for /api/v1/token/*

use crate::handlers::{
    claim_token_vesting, create_token, get_creator_trading_fees, get_new_tokens,
    get_token_activity, get_token_analytics, get_token_details, get_token_holders,
    get_token_vesting_info, get_top_traders, get_trending_tokens, get_user_token_account_status,
    initialize_user_token_account, redeem_trading_fees_for_token,
    update_private_stream_token_amount, upload_metadata,
};
use crate::state::AppState;
use axum::{
    routing::{get, post},
    Router,
};

/// Create the token router
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/analytics/{token_mint}", get(get_token_analytics))
        .route("/{token_mint}/details", get(get_token_details))
        .route("/{token_mint}/vesting", get(get_token_vesting_info))
        .route("/{token_mint}/vesting/claim", post(claim_token_vesting))
        .route(
            "/{token_mint}/initialize-account",
            post(initialize_user_token_account),
        )
        .route(
            "/{token_mint}/account-status",
            get(get_user_token_account_status),
        )
        .route("/{token_mint}/holders", get(get_token_holders))
        .route("/{token_mint}/activity", get(get_token_activity))
        .route("/top-traders", get(get_top_traders))
        .route("/trending", get(get_trending_tokens))
        .route("/new", get(get_new_tokens))
        // Server-side IRYS upload - handles image compression and uploads to IRYS
        .route("/upload-metadata", post(upload_metadata))
        // Token creation - requires authentication
        .route("/create", post(create_token))
        // Update private stream base token amount (creator-only on-chain)
        .route(
            "/private-stream/update-amount",
            post(update_private_stream_token_amount),
        )
        // Creator trading fees
        .route("/creator/trading-fees", get(get_creator_trading_fees))
        .route(
            "/{token_mint}/creator/trading-fees/redeem",
            post(redeem_trading_fees_for_token),
        )
}
