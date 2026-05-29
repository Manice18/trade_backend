//! Browse routes for /api/v1/browse/*

use crate::handlers::{
    browse_search, get_browse_tokens, get_hot_hands, get_recommended_creators,
    get_trending_tokens_browse,
};
use crate::state::AppState;
use axum::{routing::get, Router};

/// Create the browse router
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/recommended-creators", get(get_recommended_creators))
        .route("/trending-tokens", get(get_trending_tokens_browse))
        .route("/tokens", get(get_browse_tokens))
        .route("/search", get(browse_search))
        .route("/hot-hands", get(get_hot_hands))
}
