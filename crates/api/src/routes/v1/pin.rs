//! Mobile PIN authentication routes for /api/v1/pin/*

use crate::handlers::{forgot_pin, get_pin_status, setup_pin, verify_pin};
use crate::state::AppState;
use axum::{
    routing::{get, post},
    Router,
};

/// Create the PIN authentication router
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/status", get(get_pin_status))
        .route("/setup", post(setup_pin))
        .route("/verify", post(verify_pin))
        .route("/forgot", post(forgot_pin))
}
