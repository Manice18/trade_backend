use axum::{extract::State, response::Json, Extension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use shared::{pagination::PaginationHelper, AppError, CorrelationId, Result};
use utoipa::{IntoParams, ToSchema};
use uuid::Uuid;

use crate::middleware::AuthenticatedUser;
use crate::state::AppState;

/// Query parameters for watchlist endpoint
#[derive(Debug, Deserialize, IntoParams)]
pub struct WatchlistQuery {
    /// Action to perform: "add", "remove", or "list"
    pub action: String,

    /// Token mint address (required for add/remove)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_mint: Option<String>,

    /// Number of items per page (for list action, default 20, max 100)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<i64>,

    /// Pagination cursor (for list action)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

/// Watchlist token item in response
#[derive(Debug, Serialize, ToSchema)]
pub struct WatchlistTokenItem {
    pub token_mint: String,
    pub token_name: Option<String>,
    pub token_symbol: Option<String>,
    pub creator_address: Option<String>,
    pub virtual_pool_address: Option<String>,
    pub added_at: chrono::DateTime<chrono::Utc>,
}

/// Watchlist endpoint handler
#[utoipa::path(
    get,
    path = "/api/v1/watchlist",
    params(WatchlistQuery),
    responses(
        (status = 200, description = "Action completed successfully", body = Value),
        (status = 400, description = "Invalid request parameters"),
        (status = 401, description = "Unauthorized"),
        (status = 404, description = "Token not found in watchlist (for remove action)"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Watchlist",
    security(("bearer_auth" = []))
)]
pub async fn watchlist_handler(
    authenticated_user: AuthenticatedUser,
    State(state): State<AppState>,
    axum::extract::Query(query): axum::extract::Query<WatchlistQuery>,
    correlation_id: Option<Extension<CorrelationId>>,
) -> Result<Json<Value>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(Uuid::new_v4);

    let user_id = authenticated_user.user_id;

    match query.action.as_str() {
        "add" => {
            let token_mint = query.token_mint.ok_or_else(|| {
                AppError::BadRequest("token_mint is required for add action".to_string())
            })?;

            tracing::info!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                token_mint = %token_mint,
                "Adding token to watchlist"
            );

            match state
                .watchlist_queries
                .add_token(user_id, &token_mint)
                .await
            {
                Ok(_) => {}
                Err(e) => {
                    tracing::error!(
                        correlation_id = %correlation_id,
                        error = %e,
                        "Failed to add token to watchlist"
                    );
                    return Err(AppError::Internal(format!(
                        "Failed to add to watchlist: {e}"
                    )));
                }
            }

            Ok(Json(json!({
                "message": "Token added to watchlist",
                "token_mint": token_mint,
                "correlation_id": correlation_id
            })))
        }

        "remove" => {
            let token_mint = query.token_mint.ok_or_else(|| {
                AppError::BadRequest("token_mint is required for remove action".to_string())
            })?;

            tracing::info!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                token_mint = %token_mint,
                "Removing token from watchlist"
            );

            let removed = match state
                .watchlist_queries
                .remove_token(user_id, &token_mint)
                .await
            {
                Ok(removed) => removed,
                Err(e) => {
                    tracing::error!(
                        correlation_id = %correlation_id,
                        error = %e,
                        "Failed to remove token from watchlist"
                    );
                    return Err(AppError::Internal(format!(
                        "Failed to remove from watchlist: {e}"
                    )));
                }
            };

            if !removed {
                return Err(AppError::NotFound(
                    "Token not found in watchlist".to_string(),
                ));
            }

            Ok(Json(json!({
                "message": "Token removed from watchlist",
                "token_mint": token_mint,
                "correlation_id": correlation_id
            })))
        }

        "list" => {
            let limit = query.limit.unwrap_or(20).clamp(1, 100);

            let cursor = PaginationHelper::parse_composite_cursor(query.cursor.clone());

            tracing::info!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                limit = limit,
                has_cursor = cursor.is_some(),
                "Fetching watchlist"
            );

            let (items, has_more, total_count) = match state
                .watchlist_queries
                .get_watchlist(user_id, cursor, limit)
                .await
            {
                Ok(result) => result,
                Err(e) => {
                    tracing::error!(
                        correlation_id = %correlation_id,
                        error = %e,
                        "Failed to fetch watchlist"
                    );
                    return Err(AppError::Internal(format!(
                        "Failed to fetch watchlist: {e}"
                    )));
                }
            };

            let watchlist_items: Vec<WatchlistTokenItem> = items
                .iter()
                .map(|item| WatchlistTokenItem {
                    token_mint: item.token_mint.clone(),
                    token_name: item.token_name.clone(),
                    token_symbol: item.token_symbol.clone(),
                    creator_address: item.creator_address.clone(),
                    virtual_pool_address: item.virtual_pool_address.clone(),
                    added_at: item.added_at,
                })
                .collect();

            let next_cursor = if has_more && !items.is_empty() {
                let last = items.last().unwrap();
                Some(PaginationHelper::create_composite_cursor(
                    last.added_at,
                    last.id,
                ))
            } else {
                None
            };

            Ok(Json(json!({
                "watchlist": watchlist_items,
                "count": watchlist_items.len(),
                "total_count": total_count,
                "has_more": has_more,
                "next_cursor": next_cursor,
                "correlation_id": correlation_id
            })))
        }

        _ => Err(AppError::BadRequest(format!(
            "Invalid action '{}'. Must be 'add', 'remove', or 'list'",
            query.action
        ))),
    }
}
