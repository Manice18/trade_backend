//! Chart data routes for /api/v1/chart/*

use crate::handlers::chart::get_chart_history;
use crate::state::AppState;
use axum::{routing::get, Router};

/// Create the chart router
pub fn routes() -> Router<AppState> {
    Router::new().route("/history", get(get_chart_history))
}
