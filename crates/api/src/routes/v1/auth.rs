//! Authentication routes for /api/v1/auth/*
//!
//! Authentication flow:
//! 1. /connect - Authenticate with Privy token, receive our JWT
//! 2. /me - Validate JWT and get current user (session check)
//! 3. /logout - Invalidate JWT (blacklist)

#[cfg(feature = "dev-auth")]
use crate::handlers::dev_login;
use crate::handlers::{get_current_user, logout, privy_connect};
use crate::state::AppState;
use axum::{
    routing::{get, post},
    Router,
};

/// Create the authentication router
pub fn routes() -> Router<AppState> {
    let router = Router::new()
        // Privy authentication endpoint (login)
        .route("/connect", post(privy_connect))
        // Session validation endpoint
        .route("/me", get(get_current_user))
        // Logout endpoint (invalidate token)
        .route("/logout", post(logout));

    // Add dev-only auth endpoint when feature is enabled
    #[cfg(feature = "dev-auth")]
    let router = router.route("/dev/login", post(dev_login));

    router
}
