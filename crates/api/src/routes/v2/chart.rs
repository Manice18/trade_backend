//! Chart routes for /api/v2/chart/*
//!
//! - GET /history - Source-aware chart history with hot/cold routing metadata

use axum::{routing::get, Router};

use crate::handlers::chart_v2::get_chart_history_v2;
use crate::state::AppState;

pub fn routes() -> Router<AppState> {
    Router::new().route("/history", get(get_chart_history_v2))
}
