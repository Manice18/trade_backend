use axum::{
    extract::{Path, Query, State},
    response::Json,
};
use chrono::{DateTime, Utc};
use futures::future::join_all;
use reqwest::Client;
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use utoipa::{IntoParams, ToSchema};
use uuid::Uuid;

use crate::middleware::{AuthenticatedUser, OptionalAuthenticatedUser};
use crate::services::sol_price::get_sol_price_usd;
use crate::state::AppState;
use db::token_indexing::TokenHeadlineMetrics;
use shared::{AppError, CorrelationId, Result};
use solana_sdk::pubkey::Pubkey;
use std::str::FromStr;
use token_trading::client::SolanaClient;

const EXPORT_WALLET_RATE_LIMIT_KEY: &str = "export_wallet_daily";
const EXPORT_WALLET_DAILY_LIMIT_ENV: &str = "EXPORT_WALLET_DAILY_LIMIT";
const EXPORT_WALLET_DAILY_LIMIT_DEFAULT: i64 = 10;
const EXPORT_WALLET_RATE_LIMIT_WINDOW_SECS: u64 = 86_400;
const EXPORT_WALLET_CONSENT_TOKEN: &str = "EXPORT_MY_WALLET";

fn export_wallet_daily_limit() -> i64 {
    std::env::var(EXPORT_WALLET_DAILY_LIMIT_ENV)
        .ok()
        .and_then(|value| value.parse::<i64>().ok())
        .filter(|limit| *limit > 0)
        .unwrap_or(EXPORT_WALLET_DAILY_LIMIT_DEFAULT)
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub struct UpdateUserProfileRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bio: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub twitter: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instagram: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub show_in_home_feed: Option<bool>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct LaunchedTokenItem {
    pub token_mint: String,
    pub token_name: String,
    pub token_symbol: String,
    pub image_url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub virtual_pool_address: Option<String>,
    pub created_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_cap: Option<f64>,
}

/// Creator-owned token option for stream focus token picker (UI: image, name/symbol, market cap, mint).
#[derive(Debug, Serialize, ToSchema)]
pub struct CreatorTokenOption {
    pub token_mint: String,
    pub token_name: String,
    pub token_symbol: String,
    pub image_url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_cap_usd: Option<f64>,
}

#[derive(Debug, Deserialize, IntoParams, ToSchema)]
pub struct UserQuery {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tokens_cursor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tokens_limit: Option<i64>,
}

/// Request body for updating user account status.
#[derive(Debug, Deserialize, ToSchema)]
pub struct UpdateUserStatusRequest {
    /// Desired account status: "active" or "disabled".
    pub status: String,
}

#[derive(Debug, Deserialize, IntoParams, ToSchema)]
pub struct ExportWalletQuery {
    /// Must be true to explicitly confirm wallet export.
    pub consent: bool,
    /// Explicit verification phrase to reduce accidental exports.
    pub consent_token: String,
    /// HPKE public key used by Privy to encrypt the exported key material.
    pub recipient_public_key: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ExportWalletResponse {
    pub wallet_id: String,
    pub wallet_address: String,
    /// HPKE AEAD ciphertext of the private key (ChaCha20-Poly1305).
    pub ciphertext: String,
    /// HPKE encapsulated key (`enc`): sender's ephemeral P-256 public key.
    /// Required together with `ciphertext` to decrypt using DHKEM(P-256, HKDF-SHA256).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enc: Option<String>,
    pub exported_at: DateTime<Utc>,
}

/// PATCH /api/v1/users/{id}/status
///
/// Disable or re-activate the authenticated user's account.
#[utoipa::path(
    patch,
    path = "/api/v1/users/{id}/status",
    request_body = UpdateUserStatusRequest,
    params(
        ("id" = Uuid, Path, description = "User ID (must match authenticated user)")
    ),
    responses(
        (status = 200, description = "Account status updated", body = Value),
        (status = 400, description = "Invalid status value"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden - cannot modify another user's status"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Users",
    security(
        ("bearer_auth" = [])
    )
)]
pub async fn update_user_status(
    auth_user: AuthenticatedUser,
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    axum::Json(body): axum::Json<UpdateUserStatusRequest>,
) -> Result<Json<Value>> {
    // Ensure the authenticated user is modifying their own account
    if auth_user.user_id != id {
        return Err(AppError::Forbidden(
            "You can only update your own account status".to_string(),
        ));
    }

    let status = body.status.to_lowercase();
    if status != "active" && status != "disabled" {
        return Err(AppError::BadRequest(
            "Status must be 'active' or 'disabled'".to_string(),
        ));
    }

    state
        .user_queries
        .update_account_status(id, &status)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to update account status: {e}")))?;

    let message = if status == "disabled" {
        "Account disabled successfully"
    } else {
        "Account activated successfully"
    };

    Ok(Json(json!({ "message": message })))
}

/// GET /api/v1/users/me/created-tokens
///
/// Returns creator-owned tokens for the authenticated user (stream focus token picker).
/// If the user has no created tokens, returns an empty list.
/// Response includes: token_mint, token image (token_uri), name, symbol, market_cap_usd.
#[utoipa::path(
    get,
    path = "/api/v1/users/me/created-tokens",
    responses(
        (status = 200, description = "List of creator-owned tokens for picker", body = Vec<CreatorTokenOption>),
        (status = 401, description = "Unauthorized"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Users",
    security(
        ("bearer_auth" = [])
    )
)]
pub async fn get_my_created_tokens(
    authenticated_user: AuthenticatedUser,
    State(state): State<AppState>,
) -> Result<Json<Value>> {
    let user = state
        .user_queries
        .get_user_by_id(authenticated_user.user_id)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to load user: {e}")))?
        .ok_or_else(|| AppError::NotFound("User not found".to_string()))?;

    let wallet = user
        .wallet_address
        .as_ref()
        .or(user.server_wallet_address.as_ref());

    let tokens = if let Some(wallet) = wallet {
        let limit = 200i64;
        match state
            .token_indexing_queries
            .get_tokens_by_creator_paginated(wallet, None, limit)
            .await
        {
            Ok((tokens, _)) => {
                if tokens.is_empty() {
                    // Try server wallet if different
                    if let Some(server_wallet) = &user.server_wallet_address {
                        if user.wallet_address.as_ref() != Some(server_wallet) {
                            state
                                .token_indexing_queries
                                .get_tokens_by_creator_paginated(server_wallet, None, limit)
                                .await
                                .map(|(t, _)| t)
                                .unwrap_or_default()
                        } else {
                            tokens
                        }
                    } else {
                        tokens
                    }
                } else {
                    tokens
                }
            }
            Err(_) => Vec::new(),
        }
    } else {
        Vec::new()
    };

    if tokens.is_empty() {
        return Ok(Json(json!({ "data": [] })));
    }

    let token_mints: Vec<String> = tokens.iter().map(|t| t.token_mint.clone()).collect();
    let sol_price = match &state.cache_client {
        Some(cache) => cache
            .get::<f64>("solana:price")
            .await
            .ok()
            .flatten()
            .unwrap_or(140.0),
        None => 140.0,
    };
    let prices = state
        .trade_indexing_queries
        .get_latest_prices_batch(&token_mints, sol_price)
        .await
        .unwrap_or_default();

    let data: Vec<CreatorTokenOption> = tokens
        .into_iter()
        .map(|t| {
            let market_cap_usd = prices
                .get(&t.token_mint)
                .and_then(|(_, _usd, mc)| mc.to_f64().map(|mc_sol| mc_sol * sol_price));
            CreatorTokenOption {
                token_mint: t.token_mint,
                token_name: t.token_name,
                token_symbol: t.token_symbol,
                image_url: t.token_uri,
                market_cap_usd,
            }
        })
        .collect();

    Ok(Json(json!({ "data": data })))
}

#[utoipa::path(
    get,
    path = "/api/v1/user/{identifier}/export-pvt-key",
    params(
        ("identifier" = String, Path, description = "User ID (UUID) or username"),
        ExportWalletQuery
    ),
    responses(
        (status = 200, description = "Server wallet exported", body = ExportWalletResponse),
        (status = 400, description = "Invalid consent or request"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden - can only export own wallet"),
        (status = 404, description = "Server wallet not found"),
        (status = 429, description = "Rate limit exceeded"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Users",
    security(
        ("bearer_auth" = [])
    )
)]
pub async fn export_server_wallet(
    authenticated_user: AuthenticatedUser,
    State(state): State<AppState>,
    Path(identifier): Path<String>,
    Query(query): Query<ExportWalletQuery>,
    correlation_id: Option<axum::Extension<CorrelationId>>,
) -> Result<Json<ExportWalletResponse>> {
    let daily_limit = export_wallet_daily_limit();
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(uuid::Uuid::new_v4);

    // Explicit user acknowledgement to avoid accidental exports.
    if !query.consent || query.consent_token != EXPORT_WALLET_CONSENT_TOKEN {
        return Err(AppError::BadRequest(
            "Missing explicit consent. Provide consent=true and consent_token=EXPORT_MY_WALLET"
                .to_string(),
        ));
    }
    if query.recipient_public_key.trim().is_empty() {
        return Err(AppError::BadRequest(
            "recipient_public_key is required for wallet export".to_string(),
        ));
    }

    // Authorization: user can only export their own server wallet credentials.
    let identifier_matches_user = Uuid::parse_str(&identifier)
        .map(|id| id == authenticated_user.user_id)
        .unwrap_or_else(|_| identifier.eq_ignore_ascii_case(&authenticated_user.username));
    if !identifier_matches_user {
        return Err(AppError::Forbidden(
            "You can only export your own server wallet".to_string(),
        ));
    }

    let wallet_id = authenticated_user.server_wallet_id.clone().ok_or_else(|| {
        AppError::NotFound("Server wallet is not configured for this user".to_string())
    })?;
    let wallet_address = authenticated_user
        .server_wallet_address
        .clone()
        .ok_or_else(|| {
            AppError::NotFound("Server wallet address is not configured for this user".to_string())
        })?;

    // Per-user daily limit for sensitive secret exports.
    if let Some(cache_service) = &state.cache_service {
        let rate_limit_result = cache_service
            .rate_limit_store
            .check_and_increment(
                &authenticated_user.user_id.to_string(),
                EXPORT_WALLET_RATE_LIMIT_KEY,
                daily_limit,
                EXPORT_WALLET_RATE_LIMIT_WINDOW_SECS,
            )
            .await
            .map_err(|e| AppError::Internal(format!("Failed to check export rate limit: {e}")))?;

        if !rate_limit_result.allowed {
            tracing::warn!(
                correlation_id = %correlation_id,
                user_id = %authenticated_user.user_id,
                wallet_id = %wallet_id,
                current_count = rate_limit_result.current_count,
                limit = daily_limit,
                "Wallet export denied due to rate limit"
            );
            return Err(AppError::TooManyRequests(format!(
                "Rate limit exceeded. You can export up to {daily_limit} times per day."
            )));
        }
    }

    let privy_client = state
        .privy_client
        .as_ref()
        .ok_or_else(|| AppError::Internal("Privy client is not configured".to_string()))?;

    tracing::info!(
        correlation_id = %correlation_id,
        user_id = %authenticated_user.user_id,
        wallet_id = %wallet_id,
        wallet_address = %wallet_address,
        recipient_public_key_len = query.recipient_public_key.len(),
        "Attempting server wallet export via Privy"
    );

    let hpke_result = privy_client
        .export_server_wallet_private_key(&wallet_id, &query.recipient_public_key)
        .await
        .map_err(|e| {
            tracing::error!(
                correlation_id = %correlation_id,
                user_id = %authenticated_user.user_id,
                wallet_id = %wallet_id,
                wallet_address = %wallet_address,
                privy_error = %e,
                privy_error_debug = ?e,
                "Privy wallet export failed"
            );
            match e {
                privy::PrivyError::UserNotFound(_) => {
                    AppError::NotFound("Server wallet not found in Privy".to_string())
                }
                privy::PrivyError::RateLimited {
                    retry_after_seconds,
                } => AppError::TooManyRequests(format!(
                    "Privy rate limit exceeded. Retry after {retry_after_seconds}s"
                )),
                _ => AppError::Internal(format!("Failed to export wallet from Privy: {e}")),
            }
        })?;

    tracing::info!(
        correlation_id = %correlation_id,
        user_id = %authenticated_user.user_id,
        wallet_id = %wallet_id,
        wallet_address = %wallet_address,
        has_enc = hpke_result.enc.is_some(),
        "Server wallet exported successfully"
    );

    Ok(Json(ExportWalletResponse {
        wallet_id,
        wallet_address,
        ciphertext: hpke_result.ciphertext,
        enc: hpke_result.enc,
        exported_at: Utc::now(),
    }))
}

#[utoipa::path(
    get,
    path = "/api/v1/users/{identifier}",
    params(
        ("identifier" = String, Path, description = "User ID (UUID) or username"),
        UserQuery
    ),
    responses(
        (status = 200, description = "User profile retrieved", body = Value),
        (status = 404, description = "User not found"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Users"
)]
pub async fn get_user(
    State(state): State<AppState>,
    Path(identifier): Path<String>,
    Query(query): Query<UserQuery>,
    correlation_id: Option<axum::Extension<CorrelationId>>,
) -> Result<Json<Value>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(uuid::Uuid::new_v4);

    // Normalize pagination parameters
    let tokens_cursor_str = query.tokens_cursor.as_deref().unwrap_or("");
    let tokens_limit = query.tokens_limit.unwrap_or(10).clamp(1, 50);

    // Determine if identifier is UUID or username
    let user_id = match Uuid::parse_str(&identifier) {
        Ok(uuid) => {
            tracing::debug!(
                correlation_id = %correlation_id,
                uuid = %uuid,
                "Identifier parsed as UUID"
            );
            uuid
        }
        Err(_) => {
            tracing::debug!(
                correlation_id = %correlation_id,
                username = %identifier,
                "Identifier treated as username, resolving to UUID"
            );

            // Check cache first
            if let Some(cache_service) = &state.cache_service {
                if let Ok(Some(cached_id)) =
                    cache_service.get_user_id_by_username(&identifier).await
                {
                    tracing::debug!(
                        correlation_id = %correlation_id,
                        username = %identifier,
                        user_id = %cached_id,
                        "Username→UUID resolved from cache"
                    );
                    cached_id
                } else {
                    // Cache miss - query database
                    match state.user_service.get_user_by_username(&identifier).await {
                        Ok(Some(user)) => {
                            let user_id = user.id;
                            // Populate cache for future requests
                            let _ = cache_service
                                .cache_username_to_user_id(&identifier, user_id)
                                .await;
                            tracing::debug!(
                                correlation_id = %correlation_id,
                                username = %identifier,
                                user_id = %user_id,
                                "Username→UUID resolved from database and cached"
                            );
                            user_id
                        }
                        Ok(None) => {
                            tracing::warn!(
                                correlation_id = %correlation_id,
                                username = %identifier,
                                "User not found by username"
                            );
                            return Err(AppError::NotFound(format!(
                                "User '{identifier}' not found"
                            )));
                        }
                        Err(e) => {
                            tracing::error!(
                                correlation_id = %correlation_id,
                                username = %identifier,
                                error = %e,
                                "Failed to lookup user by username"
                            );
                            return Err(AppError::Internal(format!("Failed to get user: {e}")));
                        }
                    }
                }
            } else {
                // No cache service - direct database lookup
                match state.user_service.get_user_by_username(&identifier).await {
                    Ok(Some(user)) => {
                        tracing::debug!(
                            correlation_id = %correlation_id,
                            username = %identifier,
                            user_id = %user.id,
                            "Username→UUID resolved from database (no cache)"
                        );
                        user.id
                    }
                    Ok(None) => {
                        tracing::warn!(
                            correlation_id = %correlation_id,
                            username = %identifier,
                            "User not found by username"
                        );
                        return Err(AppError::NotFound(format!("User '{identifier}' not found")));
                    }
                    Err(e) => {
                        tracing::error!(
                            correlation_id = %correlation_id,
                            username = %identifier,
                            error = %e,
                            "Failed to lookup user by username"
                        );
                        return Err(AppError::Internal(format!("Failed to get user: {e}")));
                    }
                }
            }
        }
    };

    tracing::info!(
        correlation_id = %correlation_id,
        user_id = %user_id,
        "Getting user profile"
    );

    // 1. Check if account is disabled or soft-deleted (before cache to avoid returning cached data)
    if state
        .user_queries
        .is_account_disabled(user_id)
        .await
        .unwrap_or(false)
    {
        tracing::info!(
            correlation_id = %correlation_id,
            user_id = %user_id,
            "User account is disabled, returning 404"
        );
        return Err(AppError::NotFound("User not found".to_string()));
    }
    if state
        .user_queries
        .is_user_soft_deleted(user_id)
        .await
        .ok()
        .and_then(|o| o)
        .unwrap_or(false)
    {
        tracing::info!(
            correlation_id = %correlation_id,
            user_id = %user_id,
            "User is soft-deleted, returning 404"
        );
        return Err(AppError::NotFound("User not found".to_string()));
    }

    // 2. Check cache
    if let Some(cache_service) = &state.cache_service {
        if let Ok(Some(cached_response)) = cache_service
            .get_cached_user_profile_response(user_id, tokens_cursor_str, tokens_limit)
            .await
        {
            tracing::info!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                "Returning cached user profile"
            );
            return Ok(Json(cached_response));
        }
    }

    // 3. Cache miss - fetch from database
    let user = match state.user_service.get_user_by_id(user_id).await {
        Ok(Some(user)) => user,
        Ok(None) => {
            tracing::warn!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                "User not found"
            );
            return Err(AppError::NotFound("User not found".to_string()));
        }
        Err(e) => {
            tracing::error!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                error = %e,
                "Failed to get user"
            );
            return Err(AppError::Internal(format!("Failed to get user: {e}")));
        }
    };

    // 4. Fetch profile (with on-demand creation)
    let mut profile = state
        .user_queries
        .get_user_profile(user_id)
        .await
        .ok()
        .flatten();

    if profile.is_none() {
        tracing::info!(
            correlation_id = %correlation_id,
            user_id = %user_id,
            "Creating default profile for existing user"
        );

        let _ = sqlx::query(
            r#"
            INSERT INTO user_profiles (user_id, bio, location, twitter, instagram, follower_count, created_at, updated_at)
            VALUES ($1, NULL, NULL, NULL, NULL, 0, NOW(), NOW())
            ON CONFLICT (user_id) DO NOTHING
            "#,
        )
        .bind(user_id)
        .execute(state.db_manager.write_pool())
        .await;

        profile = state
            .user_queries
            .get_user_profile(user_id)
            .await
            .ok()
            .flatten();
    }

    let mut creator_addresses: Vec<String> = Vec::new();
    if let Some(server_wallet_address) = user.server_wallet_address.clone() {
        creator_addresses.push(server_wallet_address);
    }
    if let Some(wallet_address) = user.wallet_address.clone() {
        if !creator_addresses
            .iter()
            .any(|address| address == &wallet_address)
        {
            creator_addresses.push(wallet_address);
        }
    }

    let (tokens_result, token_count_result) = tokio::join!(
        async {
            if creator_addresses.is_empty() {
                Ok((Vec::new(), false))
            } else {
                let cursor = shared::pagination::PaginationHelper::parse_composite_cursor(
                    query.tokens_cursor.clone(),
                );
                state
                    .token_indexing_queries
                    .get_tokens_by_creators_paginated(&creator_addresses, cursor, tokens_limit)
                    .await
            }
        },
        // Total tokens count
        async {
            if creator_addresses.is_empty() {
                Ok(0)
            } else {
                state
                    .token_indexing_queries
                    .count_tokens_by_creators(&creator_addresses)
                    .await
            }
        }
    );

    // Evaluate total tokens count
    let total_launched_tokens = match token_count_result {
        Ok(count) => count.max(0),
        Err(e) => {
            tracing::warn!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                error = %e,
                "Failed to count launched tokens for user"
            );
            0
        }
    };

    // 7. Process tokens
    let (launched_tokens, has_more_tokens, next_tokens_cursor) = match tokens_result {
        Ok((tokens, has_more)) => {
            let token_mints: Vec<String> = tokens
                .iter()
                .map(|token| token.token_mint.clone())
                .collect();

            // Fetch headline metrics for all tokens in batch
            let metrics_map: HashMap<String, TokenHeadlineMetrics> = if !token_mints.is_empty() {
                match state
                    .trade_indexing_queries
                    .get_token_headline_metrics(&token_mints)
                    .await
                {
                    Ok(metrics) => {
                        // Build HashMap for O(1) lookup
                        metrics
                            .into_iter()
                            .map(|metric| (metric.token_mint.clone(), metric))
                            .collect()
                    }
                    Err(e) => {
                        tracing::warn!(
                            correlation_id = %correlation_id,
                            user_id = %user_id,
                            error = %e,
                            "Failed to fetch token headline metrics for user profile"
                        );
                        HashMap::new()
                    }
                }
            } else {
                HashMap::new()
            };

            // Get SOL/USD price for conversion
            let sol_usd_price =
                get_sol_price_usd(state.cache_client.as_deref(), "users_profile_tokens").await;

            // Fetch token images in batch
            let image_map = if !tokens.is_empty() {
                let http_client = Client::builder()
                    .timeout(std::time::Duration::from_secs(5))
                    .build()
                    .unwrap_or_else(|_| Client::new());

                let metadata_requests: Vec<(String, String)> = tokens
                    .iter()
                    .map(|token| (token.token_mint.clone(), token.token_uri.clone()))
                    .collect();

                let fetches = metadata_requests
                    .into_iter()
                    .map(|(token_mint, metadata_uri)| {
                        let client = http_client.clone();
                        async move {
                            let image_url = match client.get(&metadata_uri).send().await {
                                Ok(response) => match response.text().await {
                                    Ok(body) => match serde_json::from_str::<Value>(&body) {
                                        Ok(json) => json
                                            .get("image")
                                            .and_then(|v| v.as_str())
                                            .map(|s| s.to_string()),
                                        Err(_) => None,
                                    },
                                    Err(_) => None,
                                },
                                Err(_) => None,
                            };
                            (
                                token_mint,
                                image_url.unwrap_or_else(|| metadata_uri.clone()),
                            )
                        }
                    });

                let results = join_all(fetches).await;
                results.into_iter().collect::<HashMap<String, String>>()
            } else {
                HashMap::new()
            };

            let tokens_payload: Vec<LaunchedTokenItem> = tokens
                .iter()
                .map(|token| {
                    let metrics = metrics_map.get(&token.token_mint);

                    // Calculate USD price from SOL price
                    let price = metrics
                        .and_then(|m| m.current_price_in_sol)
                        .and_then(|p| p.to_f64())
                        .map(|price_sol| price_sol * sol_usd_price);

                    let market_cap = metrics.and_then(|m| m.market_cap).and_then(|m| m.to_f64());

                    let image_url = image_map
                        .get(&token.token_mint)
                        .cloned()
                        .unwrap_or_else(|| token.token_uri.clone());

                    LaunchedTokenItem {
                        token_mint: token.token_mint.clone(),
                        token_name: token.token_name.clone(),
                        token_symbol: token.token_symbol.clone(),
                        image_url,
                        virtual_pool_address: token.virtual_pool_address.clone(),
                        created_at: token.created_at,
                        price,
                        market_cap,
                    }
                })
                .collect();

            let next_cursor = if has_more && !tokens.is_empty() {
                let last = tokens.last().unwrap();
                Some(
                    shared::pagination::PaginationHelper::create_composite_cursor(
                        last.created_at,
                        last.id,
                    ),
                )
            } else {
                None
            };

            (tokens_payload, has_more, next_cursor)
        }
        Err(e) => {
            tracing::warn!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                error = %e,
                "Failed to fetch launched tokens"
            );
            (Vec::new(), false, None)
        }
    };

    let response = json!({
        "user": user,
        "profile": profile,
        "launched_tokens": {
            "tokens": launched_tokens,
            "count": total_launched_tokens as usize,
            "has_more": has_more_tokens,
            "next_cursor": next_tokens_cursor,
        },
        "correlation_id": correlation_id
    });

    // 9. Cache the response (15 minute TTL)
    if let Some(cache_service) = &state.cache_service {
        if let Err(e) = cache_service
            .cache_user_profile_response(user_id, tokens_cursor_str, tokens_limit, &response, 900)
            .await
        {
            tracing::warn!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                error = %e,
                "Failed to cache user profile response"
            );
        }
    }

    tracing::info!(
        correlation_id = %correlation_id,
        user_id = %user_id,
        token_count = launched_tokens.len(),
        "User profile retrieved"
    );

    Ok(Json(response))
}

#[utoipa::path(
    post,
    path = "/api/v1/users/{id}/follow",
    params(
        ("id" = uuid::Uuid, Path, description = "User ID to follow")
    ),
    responses(
        (status = 200, description = "User followed successfully", body = Value),
        (status = 400, description = "Bad request"),
        (status = 404, description = "User not found"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Users",
    security(
        ("bearer_auth" = [])
    )
)]
pub async fn follow_user(
    authenticated_user: crate::middleware::AuthenticatedUser,
    State(state): State<AppState>,
    Path(following_id): Path<Uuid>,
    correlation_id: Option<axum::Extension<CorrelationId>>,
) -> Result<Json<Value>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(uuid::Uuid::new_v4);

    let follower_id = authenticated_user.user_id;

    tracing::info!(
        correlation_id = %correlation_id,
        follower_id = %follower_id,
        following_id = %following_id,
        "Following user"
    );

    if follower_id == following_id {
        return Err(AppError::BadRequest("Cannot follow yourself".to_string()));
    }

    match state.user_service.get_user_by_id(following_id).await {
        Ok(Some(_)) => {
            match state
                .user_service
                .follow_user(follower_id, following_id)
                .await
            {
                Ok(_) => {
                    tracing::info!(
                        correlation_id = %correlation_id,
                        follower_id = %follower_id,
                        following_id = %following_id,
                        "User followed successfully"
                    );

                    // Fire-and-forget follow notification event so the followed user is notified.
                    if let Some(producer) = &state.notifications_producer {
                        let follower_id = follower_id;
                        let followed_id = following_id;

                        tokio::spawn({
                            let producer = producer.clone();
                            async move {
                                if let Err(e) = producer.send_follow(follower_id, followed_id).await
                                {
                                    tracing::warn!(
                                        ?e,
                                        follower_id = %follower_id,
                                        followed_id = %followed_id,
                                        "Failed to produce follow notification event"
                                    );
                                }
                            }
                        });
                    }

                    Ok(Json(json!({
                        "message": "User followed successfully",
                        "follower_id": follower_id,
                        "following_id": following_id,
                        "correlation_id": correlation_id
                    })))
                }
                Err(e) => {
                    tracing::error!(
                        correlation_id = %correlation_id,
                        error = %e,
                        "Failed to follow user"
                    );

                    Err(AppError::Internal(format!("Failed to follow user: {e}")))
                }
            }
        }
        Ok(None) => {
            tracing::warn!(
                correlation_id = %correlation_id,
                following_id = %following_id,
                "User to follow not found"
            );

            Err(AppError::NotFound(format!("User {following_id} not found")))
        }
        Err(e) => {
            tracing::error!(
                correlation_id = %correlation_id,
                error = %e,
                "Failed to check user existence"
            );

            Err(AppError::Internal(format!("Failed to check user: {e}")))
        }
    }
}

#[utoipa::path(
    delete,
    path = "/api/v1/users/{id}/follow",
    params(
        ("id" = uuid::Uuid, Path, description = "User ID to unfollow")
    ),
    responses(
        (status = 200, description = "User unfollowed successfully", body = Value),
        (status = 400, description = "Bad request"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Users",
    security(
        ("bearer_auth" = [])
    )
)]
pub async fn unfollow_user(
    authenticated_user: crate::middleware::AuthenticatedUser,
    State(state): State<AppState>,
    Path(following_id): Path<Uuid>,
    correlation_id: Option<axum::Extension<CorrelationId>>,
) -> Result<Json<Value>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(uuid::Uuid::new_v4);

    let follower_id = authenticated_user.user_id;

    tracing::info!(
        correlation_id = %correlation_id,
        follower_id = %follower_id,
        following_id = %following_id,
        "Unfollowing user"
    );

    match state
        .user_service
        .unfollow_user(follower_id, following_id)
        .await
    {
        Ok(_) => {
            tracing::info!(
                correlation_id = %correlation_id,
                follower_id = %follower_id,
                following_id = %following_id,
                "User unfollowed successfully"
            );

            Ok(Json(json!({
                "message": "User unfollowed successfully",
                "follower_id": follower_id,
                "following_id": following_id,
                "correlation_id": correlation_id
            })))
        }
        Err(e) => {
            tracing::error!(
                correlation_id = %correlation_id,
                error = %e,
                "Failed to unfollow user"
            );

            Err(AppError::Internal(format!("Failed to unfollow user: {e}")))
        }
    }
}

// =============================================================================
// Blocked users
// =============================================================================

#[derive(Debug, Serialize, ToSchema)]
pub struct BlockedUserItem {
    #[serde(rename = "user_id")]
    pub user_id: String,
    pub username: String,
    #[serde(rename = "avatar_url", skip_serializing_if = "Option::is_none")]
    pub avatar_url: Option<String>,
    #[serde(rename = "blocked_at")]
    pub blocked_at: DateTime<Utc>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct BlockedUsersListResponse {
    #[serde(rename = "blocked_users")]
    pub blocked_users: Vec<BlockedUserItem>,
    pub total: usize,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct BlockUserRequest {
    #[serde(rename = "blocked_user_id")]
    pub blocked_user_id: Uuid,
}

#[utoipa::path(
    get,
    path = "/api/v1/users/{id}/blocked",
    params(("id" = Uuid, Path, description = "User ID (must match authenticated user)")),
    responses(
        (status = 200, description = "List of blocked users", body = BlockedUsersListResponse),
        (status = 403, description = "Forbidden - can only list own blocked users"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Users",
    security(("bearer_auth" = []))
)]
pub async fn get_blocked_users(
    authenticated_user: crate::middleware::AuthenticatedUser,
    State(state): State<AppState>,
    Path(user_id): Path<Uuid>,
) -> Result<Json<BlockedUsersListResponse>> {
    if authenticated_user.user_id != user_id {
        return Err(AppError::Forbidden(
            "You can only list your own blocked users".into(),
        ));
    }

    let records = state
        .blocked_users_queries
        .list_blocked(user_id)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to list blocked users: {e}")))?;

    let blocked_users = records
        .into_iter()
        .map(|r| BlockedUserItem {
            user_id: r.user_id.to_string(),
            username: r.username,
            avatar_url: r.avatar_url,
            blocked_at: r.blocked_at,
        })
        .collect::<Vec<_>>();
    let total = blocked_users.len();

    Ok(Json(BlockedUsersListResponse {
        blocked_users,
        total,
    }))
}

#[utoipa::path(
    post,
    path = "/api/v1/users/{id}/block",
    params(("id" = Uuid, Path, description = "User ID (must match authenticated user)")),
    request_body = BlockUserRequest,
    responses(
        (status = 200, description = "User blocked", body = Value),
        (status = 400, description = "Cannot block yourself"),
        (status = 403, description = "Forbidden - can only block on behalf of self"),
        (status = 404, description = "User to block not found"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Users",
    security(("bearer_auth" = []))
)]
pub async fn block_user(
    authenticated_user: crate::middleware::AuthenticatedUser,
    State(state): State<AppState>,
    Path(user_id): Path<Uuid>,
    Json(body): Json<BlockUserRequest>,
) -> Result<Json<Value>> {
    if authenticated_user.user_id != user_id {
        return Err(AppError::Forbidden(
            "You can only block users for your own account".into(),
        ));
    }
    if user_id == body.blocked_user_id {
        return Err(AppError::BadRequest("Cannot block yourself".to_string()));
    }

    // Ensure target user exists
    match state
        .user_service
        .get_user_by_id(body.blocked_user_id)
        .await
    {
        Ok(Some(_)) => {}
        Ok(None) => return Err(AppError::NotFound("User not found".to_string())),
        Err(e) => return Err(AppError::Internal(format!("Failed to check user: {e}"))),
    }

    state
        .blocked_users_queries
        .block(user_id, body.blocked_user_id)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to block user: {e}")))?;

    Ok(Json(json!({ "message": "User blocked" })))
}

#[utoipa::path(
    delete,
    path = "/api/v1/users/{id}/block/{blocked_user_id}",
    params(
        ("id" = Uuid, Path, description = "User ID (must match authenticated user)"),
        ("blocked_user_id" = Uuid, Path, description = "User ID to unblock")
    ),
    responses(
        (status = 200, description = "User unblocked", body = Value),
        (status = 403, description = "Forbidden - can only unblock for own account"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Users",
    security(("bearer_auth" = []))
)]
pub async fn unblock_user(
    authenticated_user: crate::middleware::AuthenticatedUser,
    State(state): State<AppState>,
    Path((user_id, blocked_user_id)): Path<(Uuid, Uuid)>,
) -> Result<Json<Value>> {
    if authenticated_user.user_id != user_id {
        return Err(AppError::Forbidden(
            "You can only unblock users for your own account".into(),
        ));
    }

    state
        .blocked_users_queries
        .unblock(user_id, blocked_user_id)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to unblock user: {e}")))?;

    Ok(Json(json!({ "message": "User unblocked" })))
}

#[utoipa::path(
    get,
    path = "/api/v1/users/{id}/following",
    params(
        ("id" = uuid::Uuid, Path, description = "User ID")
    ),
    responses(
        (status = 200, description = "Following retrieved", body = Value),
        (status = 500, description = "Internal server error")
    ),
    tag = "Users"
)]
pub async fn get_following(
    State(state): State<AppState>,
    Path(user_id): Path<Uuid>,
    correlation_id: Option<axum::Extension<CorrelationId>>,
) -> Result<Json<Value>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(uuid::Uuid::new_v4);

    tracing::info!(
        correlation_id = %correlation_id,
        user_id = %user_id,
        "Getting following"
    );

    match state.user_service.get_following(user_id).await {
        Ok(following) => {
            tracing::info!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                count = following.len(),
                "Retrieved following"
            );

            // Exclude email addresses for privacy
            let following_data: Vec<Value> = following
                .into_iter()
                .map(|user| {
                    json!({
                        "id": user.id,
                        "username": user.username,
                        "wallet_address": user.wallet_address,
                    })
                })
                .collect();

            Ok(Json(json!({
                "following": following_data,
                "count": following_data.len(),
                "correlation_id": correlation_id
            })))
        }
        Err(e) => {
            tracing::error!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                error = %e,
                "Failed to get following"
            );

            Err(AppError::Internal(format!("Failed to get following: {e}")))
        }
    }
}

#[utoipa::path(
    patch,
    path = "/api/v1/users/{id}",
    params(
        ("id" = uuid::Uuid, Path, description = "User ID")
    ),
    request_body = UpdateUserProfileRequest,
    responses(
        (status = 200, description = "Profile updated successfully", body = Value),
        (status = 400, description = "Bad request - validation failed"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden - can only update own profile"),
        (status = 404, description = "User not found"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Users",
    security(
        ("bearer_auth" = [])
    )
)]
pub async fn update_user_profile(
    authenticated_user: crate::middleware::AuthenticatedUser,
    State(state): State<AppState>,
    Path(user_id): Path<Uuid>,
    correlation_id: Option<axum::Extension<CorrelationId>>,
    Json(payload): Json<UpdateUserProfileRequest>,
) -> Result<Json<Value>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(uuid::Uuid::new_v4);

    tracing::info!(
        correlation_id = %correlation_id,
        user_id = %user_id,
        authenticated_user_id = %authenticated_user.user_id,
        "Updating user profile"
    );

    // Authorization: users can only update their own profile
    if authenticated_user.user_id != user_id {
        tracing::warn!(
            correlation_id = %correlation_id,
            authenticated_user_id = %authenticated_user.user_id,
            target_user_id = %user_id,
            "Unauthorized profile update attempt"
        );
        return Err(AppError::Forbidden(
            "You can only update your own profile".to_string(),
        ));
    }

    // Validate field lengths
    if let Some(ref bio) = payload.bio {
        if bio.len() > 500 {
            return Err(AppError::Validation(
                "Bio must not exceed 500 characters".to_string(),
            ));
        }
    }

    if let Some(ref location) = payload.location {
        if location.len() > 50 {
            return Err(AppError::Validation(
                "Location must not exceed 50 characters".to_string(),
            ));
        }
    }

    if let Some(ref twitter) = payload.twitter {
        if twitter.len() > 50 {
            return Err(AppError::Validation(
                "Twitter handle must not exceed 50 characters".to_string(),
            ));
        }
    }

    if let Some(ref instagram) = payload.instagram {
        if instagram.len() > 50 {
            return Err(AppError::Validation(
                "Instagram handle must not exceed 50 characters".to_string(),
            ));
        }
    }

    // Validate username if provided
    if let Some(ref username) = payload.username {
        // Length validation
        if username.is_empty() {
            return Err(AppError::Validation("Username cannot be empty".to_string()));
        }

        if username.len() > 50 {
            return Err(AppError::Validation(
                "Username must not exceed 50 characters".to_string(),
            ));
        }

        // Format validation (alphanumeric, underscores, hyphens)
        let username_regex = regex::Regex::new(r"^[a-zA-Z0-9_-]+$").unwrap();
        if !username_regex.is_match(username) {
            return Err(AppError::Validation(
                "Username can only contain letters, numbers, underscores, and hyphens".to_string(),
            ));
        }

        // Reserved username check
        let reserved_usernames = ["admin", "system", "api", "null", "undefined"];
        if reserved_usernames.contains(&username.to_lowercase().as_str()) {
            return Err(AppError::Validation(
                "This username is reserved and cannot be used".to_string(),
            ));
        }
    }

    // Check if user exists
    match state.user_service.get_user_by_id(user_id).await {
        Ok(None) => {
            tracing::warn!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                "User not found"
            );
            return Err(AppError::NotFound(format!("User {user_id} not found")));
        }
        Err(e) => {
            tracing::error!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                error = %e,
                "Failed to check user existence"
            );
            return Err(AppError::Internal(format!(
                "Failed to check user existence: {e}"
            )));
        }
        Ok(Some(_)) => {
            // User exists, proceed with update
        }
    }

    // Update user and profile (atomic transaction)
    match state
        .user_queries
        .update_user_and_profile(
            user_id,
            payload.username.as_deref(),
            payload.bio.as_deref(),
            payload.location.as_deref(),
            payload.twitter.as_deref(),
            payload.instagram.as_deref(),
            payload.show_in_home_feed,
        )
        .await
    {
        Ok((user, profile)) => {
            // Invalidate cached user profile responses
            if let Some(cache_service) = &state.cache_service {
                if let Err(e) = cache_service
                    .profile_cache
                    .invalidate_for_user(user_id)
                    .await
                {
                    tracing::warn!(
                        correlation_id = %correlation_id,
                        user_id = %user_id,
                        error = %e,
                        "Failed to invalidate user profile cache after update"
                    );
                }

            }

            tracing::info!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                username_updated = payload.username.is_some(),
                "User profile updated successfully"
            );

            Ok(Json(json!({
                "user": user,
                "profile": profile,
                "correlation_id": correlation_id
            })))
        }
        Err(e) => {
            let error_msg = e.to_string();
            if error_msg.contains("already taken") {
                tracing::warn!(
                    correlation_id = %correlation_id,
                    user_id = %user_id,
                    username = ?payload.username,
                    "Username uniqueness conflict"
                );

                return Err(AppError::Validation(
                    "This username is already taken".to_string(),
                ));
            }

            tracing::error!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                error = %e,
                "Failed to update user profile"
            );

            Err(AppError::Internal(format!(
                "Failed to update user profile: {e}"
            )))
        }
    }
}

/// Response for email existence check
#[derive(Debug, Serialize, ToSchema)]
pub struct EmailExistsResponse {
    pub exists: bool,
    pub correlation_id: Uuid,
}

/// Response for user deletion
#[derive(Debug, Serialize, ToSchema)]
pub struct DeleteUserResponse {
    pub deleted: bool,
    pub correlation_id: Uuid,
}

#[utoipa::path(
    get,
    path = "/api/v1/users/email/{email}/exists",
    params(
        ("email" = String, Path, description = "Email address to check")
    ),
    responses(
        (status = 200, description = "Email existence check result", body = EmailExistsResponse),
        (status = 500, description = "Internal server error")
    ),
    tag = "Users"
)]
pub async fn check_email_exists(
    State(state): State<AppState>,
    Path(email): Path<String>,
    correlation_id: Option<axum::Extension<CorrelationId>>,
) -> Result<Json<Value>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(uuid::Uuid::new_v4);

    tracing::info!(
        correlation_id = %correlation_id,
        email = %email,
        "Checking if email exists"
    );

    match state.user_queries.get_user_by_email(&email).await {
        Ok(user) => {
            let exists = user.is_some();
            tracing::info!(
                correlation_id = %correlation_id,
                email = %email,
                exists = exists,
                "Email existence check completed"
            );

            Ok(Json(json!({
                "exists": exists,
                "correlation_id": correlation_id
            })))
        }
        Err(e) => {
            tracing::error!(
                correlation_id = %correlation_id,
                email = %email,
                error = %e,
                "Failed to check email existence"
            );

            Err(AppError::Internal(format!(
                "Failed to check email existence: {e}"
            )))
        }
    }
}

#[utoipa::path(
    delete,
    path = "/api/v1/users/email/{email}",
    params(
        ("email" = String, Path, description = "Email address of user to delete")
    ),
    responses(
        (status = 200, description = "User deleted successfully", body = DeleteUserResponse),
        (status = 404, description = "Endpoint not available in production or user not found"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Users"
)]
pub async fn delete_user_by_email(
    State(state): State<AppState>,
    Path(email): Path<String>,
    correlation_id: Option<axum::Extension<CorrelationId>>,
) -> Result<Json<Value>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(uuid::Uuid::new_v4);

    // Only allow in local/staging environments
    let is_test_env = state.environment.is_staging() || state.environment.is_local();
    if !is_test_env {
        tracing::warn!(
            correlation_id = %correlation_id,
            email = %email,
            environment = ?state.environment,
            "Delete user endpoint called in production environment"
        );
        return Err(AppError::NotFound(
            "This endpoint is not available in production".to_string(),
        ));
    }

    tracing::info!(
        correlation_id = %correlation_id,
        email = %email,
        "Deleting user by email (test environment)"
    );

    match state.user_queries.hard_delete_user_by_email(&email).await {
        Ok(deleted) => {
            if deleted {
                tracing::info!(
                    correlation_id = %correlation_id,
                    email = %email,
                    "User deleted successfully"
                );
            } else {
                tracing::info!(
                    correlation_id = %correlation_id,
                    email = %email,
                    "No user found with this email to delete"
                );
            }

            Ok(Json(json!({
                "deleted": deleted,
                "correlation_id": correlation_id
            })))
        }
        Err(e) => {
            tracing::error!(
                correlation_id = %correlation_id,
                email = %email,
                error = %e,
                "Failed to delete user"
            );

            Err(AppError::Internal(format!("Failed to delete user: {e}")))
        }
    }
}

/// Response for account deactivation
#[derive(Debug, Serialize, ToSchema)]
pub struct DeactivateAccountResponse {
    pub message: String,
    pub user_id: Uuid,
    pub deactivated_at: DateTime<Utc>,
    pub correlation_id: Uuid,
}

/// Query params for DELETE /api/v1/users/{id}
#[derive(Debug, Deserialize, IntoParams, ToSchema)]
pub struct DeleteAccountQuery {
    /// If true, permanently delete now (Privy + DB). If false or omitted, soft delete (30-day cooling).
    #[serde(default)]
    pub immediate: Option<bool>,
}

/// Response for account deletion (soft or hard)
#[derive(Debug, Serialize, ToSchema)]
pub struct DeleteAccountResponse {
    pub message: String,
    pub user_id: Uuid,
    pub correlation_id: Uuid,
}

/// Returns true if the given wallet has no SOL and no token balance (safe to delete).
async fn is_server_wallet_empty(state: &AppState, wallet_address: &str) -> Result<bool> {
    let pubkey = Pubkey::from_str(wallet_address)
        .map_err(|e| AppError::Internal(format!("Invalid server wallet address: {e}")))?;
    let client = SolanaClient::from_env();
    let sol_lamports = client.get_sol_balance(&pubkey).await.map_err(|e| {
        tracing::warn!(wallet = %wallet_address, error = %e, "Failed to fetch SOL balance");
        AppError::Internal("Failed to fetch wallet balance".to_string())
    })?;
    if sol_lamports > 0 {
        return Ok(false);
    }
    let holdings = state
        .user_metrics_queries
        .get_wallet_all_holdings_with_pnl(wallet_address)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to fetch holdings: {e}")))?;
    let has_balance = holdings
        .into_iter()
        .any(|h| h.net_balance.to_f64().unwrap_or(0.0) > 0.0);
    Ok(!has_balance)
}

/// JWT claims for TTL calculation
#[derive(Debug, Deserialize)]
struct JwtClaimsForTtl {
    exp: i64,
}

/// Calculate remaining TTL from JWT token
fn calculate_token_ttl_for_blacklist(token: &str) -> Option<u64> {
    let parts: Vec<&str> = token.split('.').collect();
    if parts.len() != 3 {
        return None;
    }

    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    let payload = URL_SAFE_NO_PAD.decode(parts[1]).ok()?;
    let claims: JwtClaimsForTtl = serde_json::from_slice(&payload).ok()?;

    let now = Utc::now().timestamp();
    let remaining = claims.exp - now;

    if remaining > 0 {
        Some(remaining as u64)
    } else {
        Some(1) // Token already expired, minimal TTL
    }
}

#[utoipa::path(
    post,
    path = "/api/v1/users/{id}/deactivate",
    params(
        ("id" = uuid::Uuid, Path, description = "User ID to deactivate")
    ),
    responses(
        (status = 200, description = "Account deactivated successfully", body = DeactivateAccountResponse),
        (status = 401, description = "Unauthorized - no valid token"),
        (status = 403, description = "Forbidden - can only deactivate own account"),
        (status = 404, description = "User not found"),
        (status = 409, description = "Conflict - account already deactivated"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Users",
    security(
        ("bearer_auth" = [])
    )
)]
pub async fn deactivate_account(
    authenticated_user: crate::middleware::AuthenticatedUser,
    State(state): State<AppState>,
    Path(user_id): Path<Uuid>,
    correlation_id: Option<axum::Extension<CorrelationId>>,
    headers: axum::http::HeaderMap,
) -> Result<Json<DeactivateAccountResponse>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(uuid::Uuid::new_v4);

    tracing::info!(
        correlation_id = %correlation_id,
        user_id = %user_id,
        authenticated_user_id = %authenticated_user.user_id,
        "Deactivating user account"
    );

    // Authorization: users can only deactivate their own account
    if authenticated_user.user_id != user_id {
        tracing::warn!(
            correlation_id = %correlation_id,
            authenticated_user_id = %authenticated_user.user_id,
            target_user_id = %user_id,
            "Unauthorized account deactivation attempt"
        );
        return Err(AppError::Forbidden(
            "You can only deactivate your own account".to_string(),
        ));
    }

    // Check if user is already deactivated
    match state.user_queries.is_user_soft_deleted(user_id).await {
        Ok(Some(true)) => {
            tracing::warn!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                "Account already deactivated"
            );
            return Err(AppError::Conflict(
                "Account is already deactivated".to_string(),
            ));
        }
        Ok(Some(false)) => {
            // User exists and is not deleted, proceed
        }
        Ok(None) => {
            tracing::warn!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                "User not found"
            );
            return Err(AppError::NotFound(format!("User {user_id} not found")));
        }
        Err(e) => {
            tracing::error!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                error = %e,
                "Failed to check user status"
            );
            return Err(AppError::Internal(format!(
                "Failed to check user status: {e}"
            )));
        }
    }

    // Soft delete the user
    let deactivated_at = match state.user_queries.soft_delete_user(user_id).await {
        Ok(Some(timestamp)) => timestamp,
        Ok(None) => {
            // This shouldn't happen since we checked above, but handle gracefully
            tracing::warn!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                "User not found or already deactivated during soft delete"
            );
            return Err(AppError::Conflict(
                "Account is already deactivated".to_string(),
            ));
        }
        Err(e) => {
            tracing::error!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                error = %e,
                "Failed to deactivate account"
            );
            return Err(AppError::Internal(format!(
                "Failed to deactivate account: {e}"
            )));
        }
    };

    // Blacklist the current JWT token
    if let Some(ref cache_service) = state.cache_service {
        // Extract raw token from Authorization header
        if let Some(auth_header) = headers.get(axum::http::header::AUTHORIZATION) {
            if let Ok(auth_str) = auth_header.to_str() {
                if let Some(token) = auth_str.strip_prefix("Bearer ") {
                    let ttl_secs = calculate_token_ttl_for_blacklist(token).unwrap_or(86400);
                    if let Err(e) = cache_service
                        .jwt_blacklist
                        .add_to_blacklist(token, ttl_secs)
                        .await
                    {
                        tracing::warn!(
                            correlation_id = %correlation_id,
                            user_id = %user_id,
                            error = %e,
                            "Failed to blacklist JWT token after deactivation"
                        );
                    }
                }
            }
        }

        // Invalidate profile cache
        if let Err(e) = cache_service
            .profile_cache
            .invalidate_for_user(user_id)
            .await
        {
            tracing::warn!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                error = %e,
                "Failed to invalidate profile cache after deactivation"
            );
        }
    }

    tracing::info!(
        correlation_id = %correlation_id,
        user_id = %user_id,
        deactivated_at = %deactivated_at,
        "Account deactivated successfully"
    );

    Ok(Json(DeactivateAccountResponse {
        message: "Account deactivated successfully".to_string(),
        user_id,
        deactivated_at,
        correlation_id,
    }))
}

#[utoipa::path(
    delete,
    path = "/api/v1/users/{id}",
    params(
        ("id" = uuid::Uuid, Path, description = "User ID (must match authenticated user)"),
        DeleteAccountQuery
    ),
    responses(
        (status = 200, description = "Account scheduled for deletion (soft) or deleted permanently (hard)", body = DeleteAccountResponse),
        (status = 400, description = "Server wallet has balance - empty or transfer first"),
        (status = 401, description = "Unauthorized - no valid token"),
        (status = 403, description = "Forbidden - can only delete own account"),
        (status = 404, description = "User not found"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Users",
    security(
        ("bearer_auth" = [])
    )
)]
pub async fn delete_account(
    authenticated_user: crate::middleware::AuthenticatedUser,
    State(state): State<AppState>,
    Path(identifier): Path<String>,
    Query(query): Query<DeleteAccountQuery>,
    correlation_id: Option<axum::Extension<CorrelationId>>,
    headers: axum::http::HeaderMap,
) -> Result<Json<DeleteAccountResponse>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(uuid::Uuid::new_v4);

    let user_id = Uuid::parse_str(&identifier)
        .map_err(|_| AppError::BadRequest("Invalid user id. Expected UUID.".to_string()))?;

    if authenticated_user.user_id != user_id {
        return Err(AppError::Forbidden(
            "You can only delete your own account".to_string(),
        ));
    }

    // Require server wallet to be empty (if user has one)
    if let Some(ref server_wallet) = authenticated_user.server_wallet_address {
        let empty = is_server_wallet_empty(&state, server_wallet).await?;
        if !empty {
            tracing::info!(
                correlation_id = %correlation_id,
                user_id = %user_id,
                "Delete rejected: server wallet has balance"
            );
            return Err(AppError::BadRequest(
                "Empty or transfer your wallet balance first".to_string(),
            ));
        }
    }

    let immediate = query.immediate.unwrap_or(false);

    if immediate {
        // Hard delete: Privy + our DB
        let privy_user_id = authenticated_user.privy_user_id.trim();
        if !privy_user_id.is_empty() {
            if let Some(ref privy_client) = state.privy_client {
                match privy_client.delete_user(privy_user_id).await {
                    Ok(()) => {}
                    Err(privy::PrivyError::UserNotFound(_)) => {
                        tracing::debug!(user_id = %user_id, "Privy user already gone")
                    }
                    Err(e) => {
                        tracing::error!(
                            correlation_id = %correlation_id,
                            user_id = %user_id,
                            error = %e,
                            "Privy delete user failed"
                        );
                        return Err(AppError::Internal(format!(
                            "Failed to delete account with identity provider: {e}"
                        )));
                    }
                }
            }
        }

        match state.user_queries.hard_delete_user_by_id(user_id).await {
            Ok(true) => {}
            Ok(false) => {
                return Err(AppError::NotFound(format!("User {user_id} not found")));
            }
            Err(e) => {
                return Err(AppError::Internal(format!("Failed to delete account: {e}")));
            }
        }

        if let Some(ref cache_service) = state.cache_service {
            if let Some(auth_header) = headers.get(axum::http::header::AUTHORIZATION) {
                if let Ok(auth_str) = auth_header.to_str() {
                    if let Some(token) = auth_str.strip_prefix("Bearer ") {
                        let ttl_secs = calculate_token_ttl_for_blacklist(token).unwrap_or(86400);
                        let _ = cache_service
                            .jwt_blacklist
                            .add_to_blacklist(token, ttl_secs)
                            .await;
                    }
                }
            }
            let _ = cache_service
                .profile_cache
                .invalidate_for_user(user_id)
                .await;
        }

        tracing::info!(
            correlation_id = %correlation_id,
            user_id = %user_id,
            "Account deleted permanently"
        );

        return Ok(Json(DeleteAccountResponse {
            message: "Account deleted permanently".to_string(),
            user_id,
            correlation_id,
        }));
    }

    // Soft delete (30-day cooling period)
    match state.user_queries.soft_delete_user(user_id).await {
        Ok(Some(_)) => {}
        Ok(None) => {
            return Err(AppError::NotFound(format!("User {user_id} not found")));
        }
        Err(e) => {
            return Err(AppError::Internal(format!(
                "Failed to schedule deletion: {e}"
            )));
        }
    }

    tracing::info!(
        correlation_id = %correlation_id,
        user_id = %user_id,
        "Account scheduled for deletion (soft)"
    );

    Ok(Json(DeleteAccountResponse {
        message: "Account scheduled for deletion".to_string(),
        user_id,
        correlation_id,
    }))
}

/// Request body for watchlist add/remove actions
#[derive(Debug, Deserialize, ToSchema)]
pub struct WatchlistTokenRequest {
    pub token_mint: String,
}

/// Response body for watchlist add/remove actions
#[derive(Debug, Serialize, ToSchema)]
pub struct WatchlistActionResponse {
    pub message: String,
    pub token_mint: String,
}

#[utoipa::path(
    post,
    path = "/api/v1/users/{id}/watchlist",
    params(("id" = Uuid, Path, description = "User ID (must match authenticated user)")),
    request_body = WatchlistTokenRequest,
    responses(
        (status = 200, description = "Token added to watchlist", body = WatchlistActionResponse),
        (status = 400, description = "Invalid request"),
        (status = 403, description = "Forbidden - can only manage your own watchlist"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Users",
    security(("bearer_auth" = []))
)]
pub async fn add_watchlist_token(
    authenticated_user: AuthenticatedUser,
    State(state): State<AppState>,
    Path(user_id): Path<Uuid>,
    correlation_id: Option<axum::Extension<CorrelationId>>,
    Json(body): Json<WatchlistTokenRequest>,
) -> Result<Json<WatchlistActionResponse>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(uuid::Uuid::new_v4);

    if authenticated_user.user_id != user_id {
        return Err(AppError::Forbidden(
            "You can only manage your own watchlist".to_string(),
        ));
    }

    let token_mint = body.token_mint.trim().to_string();
    if token_mint.is_empty() {
        return Err(AppError::BadRequest(
            "token_mint cannot be empty".to_string(),
        ));
    }

    tracing::info!(
        correlation_id = %correlation_id,
        user_id = %user_id,
        token_mint = %token_mint,
        "Adding token to watchlist"
    );

    state
        .watchlist_queries
        .add_token(user_id, &token_mint)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to add to watchlist: {e}")))?;

    Ok(Json(WatchlistActionResponse {
        message: "Token added to watchlist".to_string(),
        token_mint,
    }))
}

#[utoipa::path(
    delete,
    path = "/api/v1/users/{id}/watchlist",
    params(("id" = Uuid, Path, description = "User ID (must match authenticated user)")),
    request_body = WatchlistTokenRequest,
    responses(
        (status = 200, description = "Token removed from watchlist", body = WatchlistActionResponse),
        (status = 400, description = "Invalid request"),
        (status = 403, description = "Forbidden - can only manage your own watchlist"),
        (status = 404, description = "Token not found in watchlist"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Users",
    security(("bearer_auth" = []))
)]
pub async fn remove_watchlist_token(
    authenticated_user: AuthenticatedUser,
    State(state): State<AppState>,
    Path(user_id): Path<Uuid>,
    correlation_id: Option<axum::Extension<CorrelationId>>,
    Json(body): Json<WatchlistTokenRequest>,
) -> Result<Json<WatchlistActionResponse>> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(uuid::Uuid::new_v4);

    if authenticated_user.user_id != user_id {
        return Err(AppError::Forbidden(
            "You can only manage your own watchlist".to_string(),
        ));
    }

    let token_mint = body.token_mint.trim().to_string();
    if token_mint.is_empty() {
        return Err(AppError::BadRequest(
            "token_mint cannot be empty".to_string(),
        ));
    }

    tracing::info!(
        correlation_id = %correlation_id,
        user_id = %user_id,
        token_mint = %token_mint,
        "Removing token from watchlist"
    );

    let removed = state
        .watchlist_queries
        .remove_token(user_id, &token_mint)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to remove from watchlist: {e}")))?;

    if !removed {
        return Err(AppError::NotFound(
            "Token not found in watchlist".to_string(),
        ));
    }

    Ok(Json(WatchlistActionResponse {
        message: "Token removed from watchlist".to_string(),
        token_mint,
    }))
}
