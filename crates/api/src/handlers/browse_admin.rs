use axum::{
    extract::{Path, State},
    response::Json,
    Extension,
};
use db::{TradeV2Queries, UpsertTokenPolicyParams, VirtualPoolQueries};
use serde::{Deserialize, Serialize};
use serde_json::json;
use shared::{AppError, CorrelationId, Result};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::handlers::admin::require_admin;
use crate::middleware::AuthenticatedUser;
use crate::state::AppState;

#[derive(Debug, Serialize, ToSchema)]
pub struct AdminHomeTokenItem {
    pub token_mint: String,
    pub display_name: String,
    pub position: i64,
    pub updated_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct AdminHomeTokensResponse {
    pub tokens: Vec<AdminHomeTokenItem>,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct UpsertHomeTokenRequest {
    pub display_name: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct AdminHomeTokenMutationResponse {
    pub token: AdminHomeTokenItem,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct DeleteHomeTokenResponse {
    pub token_mint: String,
    pub removed: bool,
}

fn normalize_display_name(display_name: &str) -> Result<String> {
    let value = display_name.trim();
    if value.is_empty() {
        return Err(AppError::BadRequest(
            "display_name must not be empty".to_string(),
        ));
    }

    Ok(value.to_string())
}

fn validate_token_mint(token_mint: &str) -> Result<()> {
    let value = token_mint.trim();
    if value.is_empty() {
        return Err(AppError::BadRequest(
            "token mint must not be empty".to_string(),
        ));
    }
    if value.len() > 44 {
        return Err(AppError::BadRequest(
            "token mint must be at most 44 characters".to_string(),
        ));
    }
    Ok(())
}

fn to_item(token: db::BrowseHomeToken) -> AdminHomeTokenItem {
    AdminHomeTokenItem {
        token_mint: token.token_mint,
        display_name: token.display_name,
        position: token.position,
        updated_at: token.updated_at,
    }
}

#[utoipa::path(
    get,
    path = "/api/v1/admin/browse/home-tokens",
    responses(
        (status = 200, description = "Active curated home tokens", body = AdminHomeTokensResponse),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden - admin access required")
    ),
    tag = "Admin",
    security(("bearer_auth" = []))
)]
pub async fn list_home_tokens_admin(
    authenticated_user: AuthenticatedUser,
    State(state): State<AppState>,
    correlation_id: Option<Extension<CorrelationId>>,
) -> Result<Json<AdminHomeTokensResponse>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(Uuid::new_v4);
    require_admin(&state, authenticated_user.user_id, correlation_id).await?;

    let tokens = state
        .browse_home_token_queries
        .list_all_active()
        .await
        .map_err(|e| AppError::Internal(format!("Failed to list home tokens: {e}")))?;

    Ok(Json(AdminHomeTokensResponse {
        tokens: tokens.into_iter().map(to_item).collect(),
    }))
}

#[utoipa::path(
    put,
    path = "/api/v1/admin/browse/home-tokens/{mint}",
    request_body = UpsertHomeTokenRequest,
    responses(
        (status = 200, description = "Curated home token upserted", body = AdminHomeTokenMutationResponse),
        (status = 400, description = "Invalid request"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden - admin access required")
    ),
    params(
        ("mint" = String, Path, description = "Token mint")
    ),
    tag = "Admin",
    security(("bearer_auth" = []))
)]
pub async fn upsert_home_token_admin(
    authenticated_user: AuthenticatedUser,
    State(state): State<AppState>,
    correlation_id: Option<Extension<CorrelationId>>,
    Path(mint): Path<String>,
    Json(request): Json<UpsertHomeTokenRequest>,
) -> Result<Json<AdminHomeTokenMutationResponse>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(Uuid::new_v4);
    require_admin(&state, authenticated_user.user_id, correlation_id).await?;

    let mint = mint.trim().to_string();
    validate_token_mint(&mint)?;
    let display_name = normalize_display_name(&request.display_name)?;

    let token = state
        .browse_home_token_queries
        .upsert_active(&mint, &display_name, authenticated_user.user_id)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to upsert home token: {e}")))?;

    let read_trade_v2_queries = TradeV2Queries::new(state.db_manager.read_pool().clone());
    let write_trade_v2_queries = TradeV2Queries::new(state.db_manager.write_pool().clone());
    let pool_queries = VirtualPoolQueries::new(state.db_manager.read_pool().clone());
    let pool_exists = pool_queries
        .get_pool_by_token(&mint)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to read virtual pool: {e}")))?
        .is_some();

    if !pool_exists {
        if let Some(existing_policy) = read_trade_v2_queries
            .get_token_policy(&mint)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to fetch token policy: {e}")))?
        {
            if existing_policy.tradability_status != "active" {
                write_trade_v2_queries
                    .upsert_token_policy_status(&mint, "active", None)
                    .await
                    .map_err(|e| {
                        AppError::Internal(format!("Failed to update token status: {e}"))
                    })?;
            }
            write_trade_v2_queries
                .set_token_policy_home_feed_hot(&mint, true)
                .await
                .map_err(|e| {
                    AppError::Internal(format!("Failed to enable home feed hot path: {e}"))
                })?;
        } else {
            let token_metadata = state
                .token_indexing_queries
                .get_token_by_mint(&mint)
                .await
                .map_err(|e| AppError::Internal(format!("Failed to load token metadata: {e}")))?;

            let mut risk_flags = vec!["home_feed_admin"];
            if token_metadata.is_none() {
                risk_flags.push("unverified_metadata");
            }

            write_trade_v2_queries
                .upsert_token_policy(UpsertTokenPolicyParams {
                    mint: mint.clone(),
                    symbol: token_metadata
                        .as_ref()
                        .map(|value| value.token_symbol.clone()),
                    name: token_metadata
                        .as_ref()
                        .map(|value| value.token_name.clone()),
                    decimals: Some(6),
                    image_url: token_metadata.as_ref().map(|value| value.token_uri.clone()),
                    tradability_status: "active".to_string(),
                    unsupported_reason: None,
                    risk_flags: json!(risk_flags),
                    provider_flags: json!({
                        "pump_stm": false,
                        "jupiter": true,
                    }),
                    market_mode: "external_spl".to_string(),
                    launchpad_source: None,
                    execution_provider: "jupiter".to_string(),
                    data_provider: "tracker_stream".to_string(),
                    execution_tier: "hot".to_string(),
                    data_tier: "hot".to_string(),
                    read_provider: "fallback".to_string(),
                    read_tier: "hot".to_string(),
                    primary_pair_id: Some(mint.clone()),
                    home_feed_hot: true,
                    manual_hot_override: None,
                    manual_override_updated_at: None,
                    is_hot: true,
                    source: "home_feed_admin".to_string(),
                })
                .await
                .map_err(|e| {
                    AppError::Internal(format!("Failed to create home token policy: {e}"))
                })?;

            write_trade_v2_queries
                .enqueue_token_policy_bootstrap_request(&mint)
                .await
                .map_err(|e| {
                    AppError::Internal(format!("Failed to enqueue token bootstrap request: {e}"))
                })?;
        }
    }

    Ok(Json(AdminHomeTokenMutationResponse {
        token: to_item(token),
    }))
}

#[utoipa::path(
    delete,
    path = "/api/v1/admin/browse/home-tokens/{mint}",
    responses(
        (status = 200, description = "Curated home token removed", body = DeleteHomeTokenResponse),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden - admin access required"),
        (status = 404, description = "Token not found")
    ),
    params(
        ("mint" = String, Path, description = "Token mint")
    ),
    tag = "Admin",
    security(("bearer_auth" = []))
)]
pub async fn delete_home_token_admin(
    authenticated_user: AuthenticatedUser,
    State(state): State<AppState>,
    correlation_id: Option<Extension<CorrelationId>>,
    Path(mint): Path<String>,
) -> Result<Json<DeleteHomeTokenResponse>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(Uuid::new_v4);
    require_admin(&state, authenticated_user.user_id, correlation_id).await?;

    let mint = mint.trim().to_string();
    validate_token_mint(&mint)?;

    let removed = state
        .browse_home_token_queries
        .deactivate(&mint, authenticated_user.user_id)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to remove home token: {e}")))?;

    if removed.is_none() {
        return Err(AppError::NotFound(format!("Home token {mint} not found")));
    }

    let read_trade_v2_queries = TradeV2Queries::new(state.db_manager.read_pool().clone());
    let write_trade_v2_queries = TradeV2Queries::new(state.db_manager.write_pool().clone());
    if let Some(policy) = read_trade_v2_queries
        .get_token_policy(&mint)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to fetch token policy: {e}")))?
    {
        if policy.market_mode == "external_spl" {
            write_trade_v2_queries
                .set_token_policy_home_feed_hot(&mint, false)
                .await
                .map_err(|e| {
                    AppError::Internal(format!("Failed to disable home feed hot path: {e}"))
                })?;
        }
    }

    Ok(Json(DeleteHomeTokenResponse {
        token_mint: mint,
        removed: true,
    }))
}
