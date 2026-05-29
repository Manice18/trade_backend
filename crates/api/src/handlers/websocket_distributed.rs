use axum::{
    extract::{ws::WebSocketUpgrade, Query, State},
    http::{HeaderMap, StatusCode},
    response::Response,
};
use serde::Deserialize;
use uuid::Uuid;

use crate::handlers::ws_auth::resolve_ws_user_id;
use crate::state::AppState;

#[derive(Debug, Deserialize)]
pub struct WebSocketQuery {
    pub token: Option<String>,
}

fn resolve_notifications_auth_user(headers: &HeaderMap, query: &WebSocketQuery) -> Option<Uuid> {
    resolve_ws_user_id(headers, query.token.as_deref())
}

/// WebSocket handler for user notifications using distributed architecture.
pub async fn distributed_notifications_websocket_handler(
    ws: WebSocketUpgrade,
    headers: HeaderMap,
    Query(query): Query<WebSocketQuery>,
    State(state): State<AppState>,
) -> Response {
    tracing::info!("New distributed WebSocket connection for notifications");

    let Some(websocket_manager) = state.websocket_manager.clone() else {
        tracing::warn!("WebSocket manager not initialized; rejecting notifications WebSocket");
        return Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .body("WebSockets are not enabled".into())
            .unwrap();
    };

    let Some(user_id) = resolve_notifications_auth_user(&headers, &query) else {
        tracing::warn!("Missing or invalid auth for notifications WebSocket");
        return Response::builder()
            .status(StatusCode::UNAUTHORIZED)
            .body("Authentication required".into())
            .unwrap();
    };

    let cache_service = state.cache_service.clone();
    let user_queries = state.user_queries.clone();

    let user_exists = if let Some(cache_service) = cache_service {
        match cache_service
            .session_store
            .get_user_session::<serde_json::Value>(&user_id.to_string())
            .await
        {
            Ok(Some(_)) => true,
            Ok(None) => match user_queries.get_user_by_id(user_id).await {
                Ok(Some(_)) => true,
                Ok(None) => false,
                Err(e) => {
                    tracing::error!(
                        user_id = %user_id,
                        error = %e,
                        "Database error checking user"
                    );
                    return Response::builder()
                        .status(StatusCode::INTERNAL_SERVER_ERROR)
                        .body("Internal server error".into())
                        .unwrap();
                }
            },
            Err(e) => {
                tracing::warn!(
                    user_id = %user_id,
                    error = %e,
                    "Cache error checking user, falling back to database"
                );
                match user_queries.get_user_by_id(user_id).await {
                    Ok(Some(_)) => true,
                    Ok(None) => false,
                    Err(db_err) => {
                        tracing::error!(
                            user_id = %user_id,
                            error = %db_err,
                            "Database error checking user after cache failure"
                        );
                        return Response::builder()
                            .status(StatusCode::INTERNAL_SERVER_ERROR)
                            .body("Internal server error".into())
                            .unwrap();
                    }
                }
            }
        }
    } else {
        match user_queries.get_user_by_id(user_id).await {
            Ok(Some(_)) => true,
            Ok(None) => false,
            Err(e) => {
                tracing::error!(
                    user_id = %user_id,
                    error = %e,
                    "Database error checking user"
                );
                return Response::builder()
                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                    .body("Internal server error".into())
                    .unwrap();
            }
        }
    };

    if !user_exists {
        tracing::warn!(user_id = %user_id, "User not found for notifications WebSocket connection");
        return Response::builder()
            .status(StatusCode::UNAUTHORIZED)
            .body("User not found".into())
            .unwrap();
    }

    ws.on_upgrade(move |socket| async move {
        if let Err(e) = websocket_manager
            .register_user_notifications_connection(user_id, socket)
            .await
        {
            tracing::error!(user_id = %user_id, error = %e, "Failed to register notifications WebSocket connection");
        }
    })
}
