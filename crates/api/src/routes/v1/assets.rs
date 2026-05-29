//! Asset routes for /api/v1/assets/*

use crate::handlers::list_assets;
use crate::state::AppState;
use axum::{routing::get, Router};

/// Create the assets router
pub fn routes() -> Router<AppState> {
    Router::new().route("/", get(list_assets))
}
