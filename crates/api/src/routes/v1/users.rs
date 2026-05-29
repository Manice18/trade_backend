//! User routes for /api/v1/users/*

use crate::handlers::{
    add_watchlist_token,
    block_user,
    check_email_exists,
    deactivate_account,
    delete_account,
    delete_user_by_email,
    export_server_wallet,
    follow_user,
    // Aggregated profile handlers
    get_aggregated_profile,
    get_blocked_users,
    get_following,
    get_my_created_tokens,
    get_notification_settings,
    get_user,
    register_push_token,
    remove_watchlist_token,
    set_featured_token,
    unblock_user,
    unfollow_user,
    unregister_push_token,
    update_avatar,
    update_cover_image,
    update_notification_preference,
    update_notification_settings,
    update_user_profile,
    update_user_status,
    upload_profile_image,
};
use crate::state::AppState;
use axum::{
    extract::DefaultBodyLimit,
    routing::{delete, get, patch, post},
    Router,
};

/// Create the users router
pub fn routes() -> Router<AppState> {
    Router::new()
        // Must be before /{identifier} so "me" is not captured
        .route("/me/created-tokens", get(get_my_created_tokens))
        .route("/{identifier}/export-pvt-key", get(export_server_wallet))
        .route(
            "/{identifier}",
            get(get_user)
                .patch(update_user_profile)
                .delete(delete_account),
        )
        // Aggregated profile endpoint
        .route("/{identifier}/profile", get(get_aggregated_profile))
        .route("/{id}/follow", post(follow_user).delete(unfollow_user))
        .route("/{id}/following", get(get_following))
        .route("/{id}/blocked", get(get_blocked_users))
        .route("/{id}/block", post(block_user))
        .route("/{id}/block/{blocked_user_id}", delete(unblock_user))
        .route("/{id}/status", patch(update_user_status))
        // Account management endpoints
        .route("/{id}/deactivate", post(deactivate_account))
        // Profile update endpoints
        .route(
            "/{id}/notification-preference",
            patch(update_notification_preference),
        )
        .route(
            "/{id}/watchlist",
            post(add_watchlist_token).delete(remove_watchlist_token),
        )
        .route("/{id}/featured-token", patch(set_featured_token))
        .route("/{id}/avatar", patch(update_avatar))
        .route("/{id}/cover-image", patch(update_cover_image))
        // Notification settings & device tokens
        .route(
            "/{id}/notification-settings",
            get(get_notification_settings).patch(update_notification_settings),
        )
        .route(
            "/{id}/push-token",
            post(register_push_token).delete(unregister_push_token),
        )
        // Profile image upload endpoint with 6MB body limit (5MB image + multipart overhead)
        .route(
            "/{id}/profile-image",
            post(upload_profile_image).layer(DefaultBodyLimit::max(6 * 1024 * 1024)),
        )
        // Email-based user endpoints (for testing)
        .route("/email/{email}/exists", get(check_email_exists))
        .route("/email/{email}", delete(delete_user_by_email))
}
