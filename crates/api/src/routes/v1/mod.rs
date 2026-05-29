//! API Version 1 routes
//!
//! All routes under /api/v1/* are defined here.

mod admin;
mod assets;
mod auth;
mod browse;
mod chart;
mod moonpay;
mod notifications;
mod pin;
mod token;
mod users;
mod vanity;
mod wallets;

use crate::handlers::{get_launchpad_metrics, watchlist_handler};
use crate::state::AppState;
use axum::Router;

/// Create the v1 API router
///
/// This router handles all endpoints under /api/v1/*
pub fn create_v1_router() -> Router<AppState> {
    Router::new()
        .nest("/auth", auth::routes())
        .nest("/assets", assets::routes())
        .nest("/users", users::routes())
        .nest("/user", users::routes())
        .nest("/token", token::routes())
        .nest("/chart", chart::routes())
        .nest("/admin", admin::routes())
        .nest("/vanity-keypair", vanity::routes())
        .nest("/pin", pin::routes())
        .nest("/browse", browse::routes())
        .nest("/moonpay", moonpay::routes())
        .nest("/wallets", wallets::routes())
        .nest("/notifications", notifications::routes())
        .route(
            "/launchpad-metrics",
            axum::routing::get(get_launchpad_metrics),
        )
        .route("/watchlist", axum::routing::get(watchlist_handler))
}
