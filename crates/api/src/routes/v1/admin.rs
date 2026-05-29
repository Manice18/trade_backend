//! Admin routes for /api/v1/admin/*

use crate::handlers::{
    delete_home_token_admin, get_token_policy_admin, list_home_tokens_admin,
    update_token_hot_path_admin, upsert_home_token_admin,
};
use crate::state::AppState;
use axum::{
    routing::{delete, get, put},
    Router,
};

/// Create the admin router
pub fn routes() -> Router<AppState> {
    Router::new()
        .route(
            "/trading/token-policies/{mint}",
            get(get_token_policy_admin),
        )
        .route(
            "/trading/token-policies/{mint}/hot-path",
            put(update_token_hot_path_admin),
        )
        .route("/browse/home-tokens", get(list_home_tokens_admin))
        .route(
            "/browse/home-tokens/{mint}",
            put(upsert_home_token_admin).delete(delete_home_token_admin),
        )
}
