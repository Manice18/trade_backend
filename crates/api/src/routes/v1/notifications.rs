use axum::{
    routing::{get, post},
    Router,
};

use crate::handlers::{
    get_notifications, get_unread_count, mark_notifications_read, send_direct_push_notification,
};
use crate::state::AppState;

/// Routes under /api/v1/notifications
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/", get(get_notifications))
        .route("/read", post(mark_notifications_read))
        .route("/unread-count", get(get_unread_count))
        .route("/direct-push", post(send_direct_push_notification))
}
