use axum::{
    extract::{Path, Query, State},
    response::Json,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::future::Future;
use url::Url;
use utoipa::{IntoParams, ToSchema};
use uuid::Uuid;

use crate::middleware::AuthenticatedUser;
use crate::services::firebase_push::{FirebasePushError, FirebasePushService};
use crate::state::AppState;
use db::{NotificationRecord, UserNotificationSettings};
use shared::{AppError, Result};

/// Single notification item returned to clients.
#[derive(Debug, Serialize, ToSchema)]
pub struct NotificationActorUser {
    pub id: Uuid,
    pub username: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avatar_url: Option<String>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct NotificationItem {
    pub id: Uuid,
    #[serde(rename = "type")]
    pub notification_type: String,
    pub title: String,
    pub body: String,
    pub is_read: bool,
    pub created_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deep_link: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actor_user: Option<NotificationActorUser>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<serde_json::Value>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct NotificationListResponse {
    pub notifications: Vec<NotificationItem>,
    pub total_unread: i64,
    pub has_more: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

#[derive(Debug, Deserialize, IntoParams)]
pub struct NotificationListQuery {
    /// Page number (1-based). Optional when using cursor-based pagination.
    pub page: Option<i64>,
    /// Page size (default 20, max 50).
    pub limit: Option<i64>,
    /// When true, only unread notifications are returned.
    #[serde(default)]
    pub unread_only: Option<bool>,
    /// Optional opaque cursor (created_at|id, base64 encoded) returned in next_cursor.
    pub cursor: Option<String>,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct MarkNotificationsReadRequest {
    /// Specific notification IDs to mark as read.
    #[serde(default)]
    pub notification_ids: Vec<Uuid>,
    /// If true, mark all notifications as read for the user.
    #[serde(default)]
    pub mark_all: bool,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct UnreadCountResponse {
    pub count: i64,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct RegisterPushTokenRequest {
    pub token: String,
    pub platform: String,
    pub token_type: String,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct UnregisterPushTokenRequest {
    pub token: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct NotificationSettingsResponse {
    pub follow: bool,
    pub token_event: bool,
    pub wallet_transaction: bool,
    pub account_update: bool,
    pub system_critical: bool,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct UpdateNotificationSettingsRequest {
    pub follow: bool,
    pub token_event: bool,
    pub wallet_transaction: bool,
    pub account_update: bool,
    pub system_critical: bool,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct DirectPushNotificationRequest {
    pub fcm_token: String,
    pub title: String,
    pub content: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub picture_url: Option<String>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct DirectPushNotificationResponse {
    pub sent: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ValidatedDirectPushNotificationRequest {
    fcm_token: String,
    title: String,
    content: String,
    picture_url: Option<String>,
}

fn encode_cursor(created_at: DateTime<Utc>, id: Uuid) -> String {
    use base64::{engine::general_purpose::STANDARD, Engine};
    STANDARD.encode(format!("{}|{}", created_at.to_rfc3339(), id))
}

fn decode_cursor(cursor: &str) -> Option<(DateTime<Utc>, Uuid)> {
    use base64::{engine::general_purpose::STANDARD, Engine};

    let decoded = STANDARD.decode(cursor).ok()?;
    let s = String::from_utf8(decoded).ok()?;
    let parts: Vec<&str> = s.split('|').collect();
    if parts.len() != 2 {
        return None;
    }
    let ts = DateTime::parse_from_rfc3339(parts[0])
        .ok()?
        .with_timezone(&Utc);
    let id = Uuid::parse_str(parts[1]).ok()?;
    Some((ts, id))
}

fn map_notification_record(
    record: NotificationRecord,
    actor: Option<(Uuid, String, Option<String>)>,
) -> NotificationItem {
    let actor_user = actor.map(|(id, username, avatar_url)| NotificationActorUser {
        id,
        username,
        avatar_url,
    });

    NotificationItem {
        id: record.id,
        notification_type: record.notification_type,
        title: record.title,
        body: record.body,
        is_read: record.is_read,
        created_at: record.created_at,
        deep_link: record.deep_link,
        actor_user,
        metadata: record.metadata,
    }
}

fn map_settings_to_response(settings: UserNotificationSettings) -> NotificationSettingsResponse {
    NotificationSettingsResponse {
        follow: settings.follow,
        token_event: settings.token_event,
        wallet_transaction: settings.wallet_transaction,
        account_update: settings.account_update,
        system_critical: settings.system_critical,
    }
}

fn validate_direct_push_request(
    body: DirectPushNotificationRequest,
) -> Result<ValidatedDirectPushNotificationRequest> {
    let fcm_token = trim_required_field(body.fcm_token, "fcm_token")?;
    let title = trim_required_field(body.title, "title")?;
    let content = trim_required_field(body.content, "content")?;
    let picture_url = match body.picture_url {
        Some(picture_url) => {
            let picture_url = trim_required_field(picture_url, "picture_url")?;
            let parsed = Url::parse(&picture_url).map_err(|_| {
                AppError::BadRequest(
                    "picture_url must be an absolute http or https URL".to_string(),
                )
            })?;
            if !matches!(parsed.scheme(), "http" | "https") {
                return Err(AppError::BadRequest(
                    "picture_url must be an absolute http or https URL".to_string(),
                ));
            }
            Some(picture_url)
        }
        None => None,
    };

    Ok(ValidatedDirectPushNotificationRequest {
        fcm_token,
        title,
        content,
        picture_url,
    })
}

fn trim_required_field(value: String, field_name: &str) -> Result<String> {
    let value = value.trim();
    if value.is_empty() {
        return Err(AppError::BadRequest(format!(
            "{field_name} must not be empty"
        )));
    }
    Ok(value.to_string())
}

fn token_fingerprint(token: &str) -> String {
    let digest = Sha256::digest(token.as_bytes());
    format!("{digest:x}")[..12].to_string()
}

async fn process_direct_push_request<F, Fut>(
    sender_user_id: Uuid,
    body: DirectPushNotificationRequest,
    send: F,
) -> Result<Json<Value>>
where
    F: FnOnce(ValidatedDirectPushNotificationRequest) -> Fut,
    Fut: Future<Output = std::result::Result<(), FirebasePushError>>,
{
    let validated = validate_direct_push_request(body)?;
    let token_fingerprint = token_fingerprint(&validated.fcm_token);

    tracing::info!(
        sender_user_id = %sender_user_id,
        token_fingerprint = %token_fingerprint,
        has_picture_url = validated.picture_url.is_some(),
        "Sending direct push notification"
    );

    send(validated.clone()).await.map_err(|error| {
        tracing::warn!(
            sender_user_id = %sender_user_id,
            token_fingerprint = %token_fingerprint,
            error = %error,
            "Failed to send direct push notification"
        );
        AppError::ServiceUnavailable(format!("Failed to send push notification: {error}"))
    })?;

    tracing::info!(
        sender_user_id = %sender_user_id,
        token_fingerprint = %token_fingerprint,
        "Direct push notification sent"
    );

    Ok(Json(json!(DirectPushNotificationResponse { sent: true })))
}

/// GET /api/v1/notifications
#[utoipa::path(
    get,
    path = "/api/v1/notifications",
    params(NotificationListQuery),
    responses(
        (status = 200, description = "List of notifications", body = NotificationListResponse),
        (status = 401, description = "Unauthorized"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Notifications",
    security(("bearer_auth" = []))
)]
pub async fn get_notifications(
    auth_user: AuthenticatedUser,
    State(state): State<AppState>,
    Query(query): Query<NotificationListQuery>,
) -> Result<Json<Value>> {
    let limit = query.limit.unwrap_or(20).clamp(1, 50);
    let unread_only = query.unread_only.unwrap_or(false);

    // Optional cursor takes precedence over page-based offset.
    let cursor = query.cursor.as_deref().and_then(decode_cursor);

    let (records, has_more, total_unread) = state
        .notification_queries
        .list_notifications(auth_user.user_id, cursor, limit, unread_only)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to fetch notifications: {e}")))?;

    // Load actor user info best-effort for each notification.
    let mut notifications = Vec::with_capacity(records.len());
    for record in records.into_iter() {
        let actor = if let Some(actor_id) = record.actor_user_id {
            match state.user_queries.get_user_by_id(actor_id).await {
                Ok(Some(user)) => Some((user.id, user.username, None)),
                _ => None,
            }
        } else {
            None
        };
        notifications.push(map_notification_record(record, actor));
    }

    let next_cursor = notifications
        .last()
        .map(|n| encode_cursor(n.created_at, n.id));

    Ok(Json(json!(NotificationListResponse {
        notifications,
        total_unread,
        has_more,
        next_cursor,
    })))
}

/// POST /api/v1/notifications/read
#[utoipa::path(
    post,
    path = "/api/v1/notifications/read",
    request_body = MarkNotificationsReadRequest,
    responses(
        (status = 200, description = "Notifications marked as read"),
        (status = 400, description = "Bad request"),
        (status = 401, description = "Unauthorized"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Notifications",
    security(("bearer_auth" = []))
)]
pub async fn mark_notifications_read(
    auth_user: AuthenticatedUser,
    State(state): State<AppState>,
    Json(body): Json<MarkNotificationsReadRequest>,
) -> Result<Json<Value>> {
    if !body.mark_all && body.notification_ids.is_empty() {
        return Err(AppError::BadRequest(
            "Either mark_all must be true or notification_ids must be non-empty".to_string(),
        ));
    }

    if body.mark_all {
        state
            .notification_queries
            .mark_all_read(auth_user.user_id)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to mark notifications read: {e}")))?;
    } else {
        state
            .notification_queries
            .mark_notifications_read(auth_user.user_id, &body.notification_ids)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to mark notifications read: {e}")))?;
    }

    Ok(Json(json!({ "success": true })))
}

/// POST /api/v1/notifications/direct-push
#[utoipa::path(
    post,
    path = "/api/v1/notifications/direct-push",
    request_body = DirectPushNotificationRequest,
    responses(
        (status = 200, description = "Push notification sent", body = DirectPushNotificationResponse),
        (status = 400, description = "Bad request"),
        (status = 401, description = "Unauthorized"),
        (status = 503, description = "Push delivery unavailable")
    ),
    tag = "Notifications",
    security(("bearer_auth" = []))
)]
pub async fn send_direct_push_notification(
    auth_user: AuthenticatedUser,
    Json(body): Json<DirectPushNotificationRequest>,
) -> Result<Json<Value>> {
    process_direct_push_request(auth_user.user_id, body, |validated| async move {
        let push = FirebasePushService::from_env()?;
        push.send_to_token(
            &validated.fcm_token,
            &validated.title,
            &validated.content,
            validated.picture_url.as_deref(),
            None,
            false,
        )
        .await
    })
    .await
}

/// GET /api/v1/notifications/unread-count
#[utoipa::path(
    get,
    path = "/api/v1/notifications/unread-count",
    responses(
        (status = 200, description = "Unread notification count", body = UnreadCountResponse),
        (status = 401, description = "Unauthorized"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Notifications",
    security(("bearer_auth" = []))
)]
pub async fn get_unread_count(
    auth_user: AuthenticatedUser,
    State(state): State<AppState>,
) -> Result<Json<Value>> {
    let count = state
        .notification_queries
        .count_unread(auth_user.user_id)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to fetch unread count: {e}")))?;

    Ok(Json(json!(UnreadCountResponse { count })))
}

/// POST /api/v1/users/{userId}/push-token
#[utoipa::path(
    post,
    path = "/api/v1/users/{userId}/push-token",
    request_body = RegisterPushTokenRequest,
    params(
        ("userId" = Uuid, Path, description = "User ID (must match authenticated user)")
    ),
    responses(
        (status = 200, description = "Push token registered"),
        (status = 400, description = "Bad request"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Notifications",
    security(("bearer_auth" = []))
)]
pub async fn register_push_token(
    auth_user: AuthenticatedUser,
    State(state): State<AppState>,
    Path(user_id): Path<Uuid>,
    Json(body): Json<RegisterPushTokenRequest>,
) -> Result<Json<Value>> {
    if auth_user.user_id != user_id {
        return Err(AppError::Forbidden(
            "Can only register push tokens for the authenticated user".to_string(),
        ));
    }

    if body.token.trim().is_empty() {
        return Err(AppError::BadRequest("Token must not be empty".to_string()));
    }

    // Basic validation – database layer also has CHECK constraints.
    if body.platform != "ios" && body.platform != "android" {
        return Err(AppError::BadRequest(
            "platform must be 'ios' or 'android'".to_string(),
        ));
    }

    if body.token_type != "fcm" {
        return Err(AppError::BadRequest("token_type must be 'fcm'".to_string()));
    }

    state
        .push_device_queries
        .register_device(user_id, &body.token, &body.platform, &body.token_type)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to register push token: {e}")))?;

    Ok(Json(json!({ "registered": true })))
}

/// DELETE /api/v1/users/{userId}/push-token
#[utoipa::path(
    delete,
    path = "/api/v1/users/{userId}/push-token",
    request_body = UnregisterPushTokenRequest,
    params(
        ("userId" = Uuid, Path, description = "User ID (must match authenticated user)")
    ),
    responses(
        (status = 200, description = "Push token unregistered"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Notifications",
    security(("bearer_auth" = []))
)]
pub async fn unregister_push_token(
    auth_user: AuthenticatedUser,
    State(state): State<AppState>,
    Path(user_id): Path<Uuid>,
    Json(body): Json<UnregisterPushTokenRequest>,
) -> Result<Json<Value>> {
    if auth_user.user_id != user_id {
        return Err(AppError::Forbidden(
            "Can only unregister push tokens for the authenticated user".to_string(),
        ));
    }

    state
        .push_device_queries
        .unregister_device(user_id, &body.token)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to unregister push token: {e}")))?;

    Ok(Json(json!({ "unregistered": true })))
}

/// GET /api/v1/users/{userId}/notification-settings
#[utoipa::path(
    get,
    path = "/api/v1/users/{userId}/notification-settings",
    params(
        ("userId" = Uuid, Path, description = "User ID (must match authenticated user)")
    ),
    responses(
        (status = 200, description = "Notification settings", body = NotificationSettingsResponse),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Notifications",
    security(("bearer_auth" = []))
)]
pub async fn get_notification_settings(
    auth_user: AuthenticatedUser,
    State(state): State<AppState>,
    Path(user_id): Path<Uuid>,
) -> Result<Json<Value>> {
    if auth_user.user_id != user_id {
        return Err(AppError::Forbidden(
            "Can only view notification settings for the authenticated user".to_string(),
        ));
    }

    let settings = state
        .notification_settings_queries
        .get_settings(user_id)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to load notification settings: {e}")))?;

    Ok(Json(json!(map_settings_to_response(settings))))
}

/// PATCH /api/v1/users/{userId}/notification-settings
#[utoipa::path(
    patch,
    path = "/api/v1/users/{userId}/notification-settings",
    request_body = UpdateNotificationSettingsRequest,
    params(
        ("userId" = Uuid, Path, description = "User ID (must match authenticated user)")
    ),
    responses(
        (status = 200, description = "Notification settings updated", body = NotificationSettingsResponse),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Notifications",
    security(("bearer_auth" = []))
)]
pub async fn update_notification_settings(
    auth_user: AuthenticatedUser,
    State(state): State<AppState>,
    Path(user_id): Path<Uuid>,
    Json(body): Json<UpdateNotificationSettingsRequest>,
) -> Result<Json<Value>> {
    if auth_user.user_id != user_id {
        return Err(AppError::Forbidden(
            "Can only update notification settings for the authenticated user".to_string(),
        ));
    }

    // Enforce system_critical = true at API level regardless of request body.
    let enforced_system_critical = true;

    let settings = state
        .notification_settings_queries
        .upsert_settings(
            user_id,
            body.follow,
            body.token_event,
            body.wallet_transaction,
            body.account_update,
            enforced_system_critical,
        )
        .await
        .map_err(|e| AppError::Internal(format!("Failed to update notification settings: {e}")))?;

    Ok(Json(json!(map_settings_to_response(settings))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chart_metrics::ChartMetrics;
    use axum::{
        body::Body,
        http::{Request, StatusCode},
        routing::post,
        Router,
    };
    use db::{
        BlockedUsersQueries, BrowseHomeTokenQueries, BrowseQueries, DatabaseManager,
        DevicePinStore, DistributedUserQueries, NotificationQueries,
        NotificationSettingsQueries, PushDeviceQueries, TokenIndexingQueries, TradeIndexingQueries,
        UserMetricsQueries, VanityKeypairQueries, WatchlistQueries,
    };
    use sqlx::postgres::PgPoolOptions;
    use std::sync::{Arc, Mutex, RwLock};
    use tower::ServiceExt;
    use user::UserService;

    fn test_app_state() -> AppState {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgresql://postgres:password@localhost:5432/streamfun")
            .expect("lazy postgres pool");
        let db_manager = DatabaseManager::from_pools(pool.clone(), vec![]);
        let user_queries = DistributedUserQueries::new(db_manager.clone());

        AppState {
            db_manager: db_manager.clone(),
            user_service: UserService::new_distributed(user_queries.clone()),
            user_queries,
            redis_manager: None,
            cache_client: None,
            cache_service: None,
            rate_limiter: None,
            s3_service: None,
            websocket_manager: None,
            token_indexing_queries: TokenIndexingQueries::new(db_manager.clone()),
            trade_indexing_queries: TradeIndexingQueries::new(db_manager.clone()),
            user_metrics_queries: UserMetricsQueries::new(db_manager.clone()),
            watchlist_queries: WatchlistQueries::new(db_manager.clone()),
            browse_home_token_queries: BrowseHomeTokenQueries::new(db_manager.clone()),
            browse_queries: BrowseQueries::new(pool.clone()),
            blocked_users_queries: BlockedUsersQueries::new(db_manager.clone()),
            environment: shared::types::Environment::Local,
            job_metrics_service: None,
            alert_manager: None,
            vanity_keypair_queries: VanityKeypairQueries::new(pool.clone()),
            vanity_keypair_pool: None,
            notification_queries: NotificationQueries::new(db_manager.clone()),
            notification_settings_queries: NotificationSettingsQueries::new(db_manager.clone()),
            push_device_queries: PushDeviceQueries::new(db_manager.clone()),
            notifications_producer: None,
            trading_cache: None,
            device_pin_store: DevicePinStore::new(db_manager.clone()),
            privy_client: None,
            trading_service: None,
            prepared_intent_freshness_tracker: None,
            trade_confirmation_source: None,
            trade_first_seen_source: None,
            local_hot_submit_tx: Arc::new(RwLock::new(None)),
            irys_client: None,
            chart_metrics: Arc::new(ChartMetrics::new()),
            external_live_hub: Arc::new(crate::services::external_live_hub::ExternalLiveHub::new()),
            moonpay_client: None,
        }
    }

    fn test_auth_user() -> AuthenticatedUser {
        AuthenticatedUser {
            user_id: Uuid::new_v4(),
            privy_user_id: "did:privy:test".to_string(),
            wallet_address: "wallet".to_string(),
            delegation_status: "none".to_string(),
            username: "tester".to_string(),
            server_wallet_id: None,
            server_wallet_address: None,
        }
    }

    #[tokio::test]
    async fn direct_push_success_uses_trimmed_values() {
        let sent = Arc::new(Mutex::new(None));
        let sent_clone = sent.clone();

        let response = process_direct_push_request(
            test_auth_user().user_id,
            DirectPushNotificationRequest {
                fcm_token: "  device-token  ".to_string(),
                title: "  Launch  ".to_string(),
                content: "  Token is live  ".to_string(),
                picture_url: Some("  https://cdn.example.com/push.png  ".to_string()),
            },
            move |validated| {
                let sent_clone = sent_clone.clone();
                async move {
                    *sent_clone.lock().expect("lock") = Some(validated);
                    Ok(())
                }
            },
        )
        .await
        .expect("direct push succeeds");

        assert_eq!(response.0["sent"], true);
        assert_eq!(
            sent.lock().expect("lock").clone(),
            Some(ValidatedDirectPushNotificationRequest {
                fcm_token: "device-token".to_string(),
                title: "Launch".to_string(),
                content: "Token is live".to_string(),
                picture_url: Some("https://cdn.example.com/push.png".to_string()),
            })
        );
    }

    #[tokio::test]
    async fn direct_push_rejects_empty_fcm_token() {
        let error = process_direct_push_request(
            test_auth_user().user_id,
            DirectPushNotificationRequest {
                fcm_token: "   ".to_string(),
                title: "Launch".to_string(),
                content: "Body".to_string(),
                picture_url: None,
            },
            |_| async { Ok(()) },
        )
        .await
        .expect_err("empty token should fail");

        assert!(
            matches!(error, AppError::BadRequest(message) if message == "fcm_token must not be empty")
        );
    }

    #[tokio::test]
    async fn direct_push_rejects_empty_title() {
        let error = process_direct_push_request(
            test_auth_user().user_id,
            DirectPushNotificationRequest {
                fcm_token: "device-token".to_string(),
                title: "   ".to_string(),
                content: "Body".to_string(),
                picture_url: None,
            },
            |_| async { Ok(()) },
        )
        .await
        .expect_err("empty title should fail");

        assert!(
            matches!(error, AppError::BadRequest(message) if message == "title must not be empty")
        );
    }

    #[tokio::test]
    async fn direct_push_rejects_empty_content() {
        let error = process_direct_push_request(
            test_auth_user().user_id,
            DirectPushNotificationRequest {
                fcm_token: "device-token".to_string(),
                title: "Launch".to_string(),
                content: "   ".to_string(),
                picture_url: None,
            },
            |_| async { Ok(()) },
        )
        .await
        .expect_err("empty content should fail");

        assert!(
            matches!(error, AppError::BadRequest(message) if message == "content must not be empty")
        );
    }

    #[tokio::test]
    async fn direct_push_rejects_invalid_picture_url() {
        let error = process_direct_push_request(
            test_auth_user().user_id,
            DirectPushNotificationRequest {
                fcm_token: "device-token".to_string(),
                title: "Launch".to_string(),
                content: "Body".to_string(),
                picture_url: Some("/relative/path.png".to_string()),
            },
            |_| async { Ok(()) },
        )
        .await
        .expect_err("invalid picture_url should fail");

        assert!(
            matches!(error, AppError::BadRequest(message) if message == "picture_url must be an absolute http or https URL")
        );
    }

    #[tokio::test]
    async fn direct_push_maps_sender_failures_to_service_unavailable() {
        let error = process_direct_push_request(
            test_auth_user().user_id,
            DirectPushNotificationRequest {
                fcm_token: "device-token".to_string(),
                title: "Launch".to_string(),
                content: "Body".to_string(),
                picture_url: None,
            },
            |_| async {
                Err(FirebasePushError::Configuration(
                    "missing firebase credentials".to_string(),
                ))
            },
        )
        .await
        .expect_err("firebase failures should map to 503");

        assert!(
            matches!(error, AppError::ServiceUnavailable(message) if message.contains("Failed to send push notification"))
        );
    }

    #[tokio::test]
    async fn direct_push_route_requires_authentication() {
        let app = Router::new()
            .route("/direct-push", post(send_direct_push_notification))
            .with_state(test_app_state());
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/direct-push")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"fcm_token":"token","title":"Launch","content":"Body"}"#,
                    ))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }
}
