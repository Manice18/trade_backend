//! Vanity keypair routes for /api/v1/vanity-keypair/*

use crate::handlers::{
    consume_vanity_keypair, get_vanity_keypair_pool_stats, preview_available_keypairs,
};
use crate::state::AppState;
use axum::{routing::get, Router};

/// Create the vanity keypair router
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/consume", get(consume_vanity_keypair))
        .route("/stats", get(get_vanity_keypair_pool_stats))
        .route("/preview", get(preview_available_keypairs))
}
