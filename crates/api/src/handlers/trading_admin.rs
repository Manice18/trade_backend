use axum::{
    extract::{Path, State},
    response::Json,
    Extension,
};
use chrono::Utc;
use db::{TradeV2Queries, UpsertTokenPolicyParams, VirtualPoolQueries};
use serde::{Deserialize, Serialize};
use serde_json::json;
use shared::{AppError, CorrelationId, Result};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::handlers::admin::require_admin;
use crate::middleware::AuthenticatedUser;
use crate::services::token_market::{
    build_market_profile, majors_allowlist_from_env, manual_override_mode,
    owned_read_majors_allowlist_from_env, profile_supported_on_current_cluster,
};
use crate::state::AppState;

#[derive(Debug, Clone, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum HotPathMode {
    Hot,
    Cold,
    Default,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct UpdateTokenHotPathRequest {
    pub mode: HotPathMode,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct AdminTokenPolicyProfileResponse {
    pub mint: String,
    pub market_mode: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub launchpad_source: Option<String>,
    pub execution_provider: String,
    pub data_provider: String,
    pub execution_tier: String,
    pub data_tier: String,
    pub read_provider: String,
    pub read_tier: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub primary_pair_id: Option<String>,
    pub is_hot: bool,
    pub override_mode: String,
    pub supported_on_current_cluster: bool,
}

fn current_cluster_is_devnet() -> bool {
    std::env::var("IS_DEVNET")
        .map(|value| value.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

fn response_from_profile(
    mint: &str,
    profile: crate::services::token_market::TokenMarketProfile,
    override_mode: &str,
) -> AdminTokenPolicyProfileResponse {
    let supported_on_current_cluster =
        profile_supported_on_current_cluster(&profile, current_cluster_is_devnet());

    AdminTokenPolicyProfileResponse {
        mint: mint.to_string(),
        market_mode: profile.market_mode,
        launchpad_source: profile.launchpad_source,
        execution_provider: profile.execution_provider,
        data_provider: profile.data_provider,
        execution_tier: profile.execution_tier,
        data_tier: profile.data_tier,
        read_provider: profile.read_provider,
        read_tier: profile.read_tier,
        primary_pair_id: profile.primary_pair_id,
        is_hot: profile.is_hot_compat,
        override_mode: override_mode.to_string(),
        supported_on_current_cluster,
    }
}

#[utoipa::path(
    get,
    path = "/api/v1/admin/trading/token-policies/{mint}",
    responses(
        (status = 200, description = "Effective token routing profile", body = AdminTokenPolicyProfileResponse),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden - admin access required"),
        (status = 404, description = "Token policy not found")
    ),
    params(
        ("mint" = String, Path, description = "Token mint")
    ),
    tag = "Admin",
    security(("bearer_auth" = []))
)]
pub async fn get_token_policy_admin(
    authenticated_user: AuthenticatedUser,
    State(state): State<AppState>,
    correlation_id: Option<Extension<CorrelationId>>,
    Path(mint): Path<String>,
) -> Result<Json<AdminTokenPolicyProfileResponse>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(Uuid::new_v4);
    require_admin(&state, authenticated_user.user_id, correlation_id).await?;

    let trade_v2_queries = TradeV2Queries::new(state.db_manager.read_pool().clone());
    let pool_queries = VirtualPoolQueries::new(state.db_manager.read_pool().clone());
    let policy = trade_v2_queries
        .get_token_policy(&mint)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to fetch token policy: {e}")))?;
    let pool_exists = pool_queries
        .get_pool_by_token(&mint)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to read virtual pool: {e}")))?
        .is_some();

    if policy.is_none() && !pool_exists {
        return Err(AppError::NotFound(format!("Token policy {mint} not found")));
    }

    let profile = build_market_profile(
        policy.as_ref(),
        pool_exists,
        &majors_allowlist_from_env(),
        &owned_read_majors_allowlist_from_env(),
        &mint,
    );
    let override_mode = manual_override_mode(policy.as_ref());

    Ok(Json(response_from_profile(&mint, profile, override_mode)))
}

#[utoipa::path(
    put,
    path = "/api/v1/admin/trading/token-policies/{mint}/hot-path",
    request_body = UpdateTokenHotPathRequest,
    responses(
        (status = 200, description = "Updated effective token routing profile", body = AdminTokenPolicyProfileResponse),
        (status = 400, description = "Invalid request"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden - admin access required"),
        (status = 404, description = "Token policy not found")
    ),
    params(
        ("mint" = String, Path, description = "Token mint")
    ),
    tag = "Admin",
    security(("bearer_auth" = []))
)]
pub async fn update_token_hot_path_admin(
    authenticated_user: AuthenticatedUser,
    State(state): State<AppState>,
    correlation_id: Option<Extension<CorrelationId>>,
    Path(mint): Path<String>,
    Json(request): Json<UpdateTokenHotPathRequest>,
) -> Result<Json<AdminTokenPolicyProfileResponse>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(Uuid::new_v4);
    require_admin(&state, authenticated_user.user_id, correlation_id).await?;

    let read_trade_v2_queries = TradeV2Queries::new(state.db_manager.read_pool().clone());
    let write_trade_v2_queries = TradeV2Queries::new(state.db_manager.write_pool().clone());
    let pool_queries = VirtualPoolQueries::new(state.db_manager.read_pool().clone());
    let pool_exists = pool_queries
        .get_pool_by_token(&mint)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to read virtual pool: {e}")))?
        .is_some();
    if pool_exists {
        return Err(AppError::Conflict(
            "stream.fun tokens are permanently native/internal and ignore manual hot-path overrides"
                .to_string(),
        ));
    }

    let existing_policy = read_trade_v2_queries
        .get_token_policy(&mint)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to fetch token policy: {e}")))?;

    let override_value = match request.mode {
        HotPathMode::Hot => Some(true),
        HotPathMode::Cold => Some(false),
        HotPathMode::Default => None,
    };

    let policy = if let Some(existing_policy) = existing_policy {
        if existing_policy.market_mode == "stream_native" {
            return Err(AppError::Conflict(
                "stream.fun tokens are permanently native/internal and ignore manual hot-path overrides"
                    .to_string(),
            ));
        }

        if existing_policy.market_mode != "external_spl" {
            return Err(AppError::BadRequest(format!(
                "manual hot-path override is only supported for external_spl tokens, got {}",
                existing_policy.market_mode
            )));
        }

        write_trade_v2_queries
            .set_token_policy_manual_override(&mint, override_value)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to update token policy: {e}")))?
            .ok_or_else(|| AppError::NotFound(format!("Token policy {mint} not found")))?
    } else {
        if matches!(request.mode, HotPathMode::Default) {
            return Err(AppError::NotFound(format!("Token policy {mint} not found")));
        }

        let token_metadata = state
            .token_indexing_queries
            .get_token_by_mint(&mint)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to load token metadata: {e}")))?;
        let policy = write_trade_v2_queries
            .upsert_token_policy(UpsertTokenPolicyParams {
                mint: mint.clone(),
                symbol: token_metadata
                    .as_ref()
                    .map(|value| value.token_symbol.clone()),
                name: token_metadata
                    .as_ref()
                    .map(|value| value.token_name.clone()),
                decimals: None,
                image_url: token_metadata.as_ref().map(|value| value.token_uri.clone()),
                tradability_status: "active".to_string(),
                unsupported_reason: None,
                risk_flags: json!(["manual_override"]),
                provider_flags: json!({
                    "pump_stm": false,
                    "jupiter": true,
                }),
                market_mode: "external_spl".to_string(),
                launchpad_source: None,
                execution_provider: "jupiter".to_string(),
                data_provider: "tracker_http".to_string(),
                execution_tier: "cold".to_string(),
                data_tier: "cold".to_string(),
                read_provider: "fallback".to_string(),
                read_tier: "cold".to_string(),
                primary_pair_id: Some(mint.clone()),
                home_feed_hot: false,
                manual_hot_override: override_value,
                manual_override_updated_at: Some(Utc::now()),
                is_hot: false,
                source: "manual_override".to_string(),
            })
            .await
            .map_err(|e| AppError::Internal(format!("Failed to create token policy: {e}")))?;
        policy
    };

    let profile = build_market_profile(
        Some(&policy),
        false,
        &majors_allowlist_from_env(),
        &owned_read_majors_allowlist_from_env(),
        &mint,
    );
    let override_mode = manual_override_mode(Some(&policy));

    Ok(Json(response_from_profile(&mint, profile, override_mode)))
}
