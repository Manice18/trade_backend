//! Wallet authentication handlers using Privy.
//!
//! This module provides authentication endpoints:
//! - `/api/v1/auth/connect` - Privy-based authentication (login)
//! - `/api/v1/auth/me` - Get current user (session validation)
//! - `/api/v1/auth/logout` - Logout (invalidate token)

use axum::{
    extract::State,
    http::{header, HeaderMap},
    response::Json,
    Extension,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::middleware::AuthenticatedUser;
use crate::state::AppState;
use shared::{AppError, CorrelationId, Result};
use user::create_jwt_token;

/// Request for Privy authentication
#[derive(Debug, Deserialize, ToSchema)]
pub struct PrivyConnectRequest {
    /// Privy access token from frontend
    pub access_token: String,
    /// Optional username for new users
    pub username: Option<String>,
    /// Platform code for new user registration
    pub platform_code: Option<String>,
}

/// Response from Privy authentication
#[derive(Debug, Serialize, ToSchema)]
pub struct PrivyConnectResponse {
    /// JWT token for API authentication (used for WebSocket connections)
    pub token: String,
    /// User information
    pub user: shared::types::User,
    /// Whether this is a new user registration
    pub is_new_user: bool,
    /// User's Solana wallet address
    pub wallet_address: String,
    /// Delegation status: "none", "pending", or "active"
    pub delegation_status: String,
    /// Request correlation ID
    pub correlation_id: Uuid,
}

/// POST /api/v1/auth/connect
///
/// Authenticate user via Privy access token. Creates new user if not exists.
#[utoipa::path(
    post,
    path = "/api/v1/auth/connect",
    request_body = PrivyConnectRequest,
    responses(
        (status = 200, description = "Authentication successful", body = PrivyConnectResponse),
        (status = 400, description = "Invalid request"),
        (status = 401, description = "Invalid or expired token"),
        (status = 503, description = "Privy service unavailable")
    ),
    tag = "Authentication"
)]
pub async fn privy_connect(
    State(state): State<AppState>,
    Extension(correlation_id): Extension<CorrelationId>,
    Json(request): Json<PrivyConnectRequest>,
) -> Result<Json<PrivyConnectResponse>> {
    let correlation_id = correlation_id.inner();

    // Ensure Privy client is available
    let privy_client = state
        .privy_client
        .as_ref()
        .ok_or_else(|| AppError::Internal("Privy authentication not configured".into()))?;

    // 1. Verify Privy access token
    let claims = privy_client
        .verify_access_token(&request.access_token)
        .await
        .map_err(|e| {
            tracing::warn!(
                correlation_id = %correlation_id,
                error = %e,
                "Privy token verification failed"
            );
            match e {
                privy::PrivyError::InvalidToken(_) => {
                    AppError::Unauthorized("Invalid access token".into())
                }
                privy::PrivyError::TokenExpired => {
                    AppError::Unauthorized("Access token expired".into())
                }
                _ => AppError::Internal(format!("Token verification failed: {e}")),
            }
        })?;

    tracing::info!(
        correlation_id = %correlation_id,
        privy_user_id = %claims.sub,
        "Privy token verified successfully"
    );

    // 2. Get full user info from Privy (includes wallet + delegation status)
    let privy_user = privy_client.get_user(&claims.sub).await.map_err(|e| {
        tracing::error!(
            correlation_id = %correlation_id,
            privy_user_id = %claims.sub,
            error = %e,
            "Failed to get Privy user info"
        );
        AppError::Internal(format!("Failed to get user info: {e}"))
    })?;

    // Log Privy user details for debugging (debug level for production)
    tracing::debug!(
        correlation_id = %correlation_id,
        privy_user_id = %claims.sub,
        linked_accounts_count = privy_user.linked_accounts.len(),
        account_types = ?privy_user.linked_accounts.iter().map(|a| &a.account_type).collect::<Vec<_>>(),
        "Privy user fetched - checking linked accounts"
    );

    // Log each non-wallet account for debugging email extraction
    for account in &privy_user.linked_accounts {
        if account.account_type != "wallet" {
            tracing::debug!(
                correlation_id = %correlation_id,
                account_type = %account.account_type,
                address = ?account.address,
                email_field = ?account.email,
                "Privy linked account (non-wallet)"
            );
        }
    }

    // 3. Get wallet address - create if missing
    let wallet_address = match privy_user.embedded_wallet() {
        Some(wallet) => wallet
            .address
            .clone()
            .ok_or_else(|| AppError::BadRequest("Wallet has no address".into()))?,
        None => {
            // No embedded wallet - create one via Privy Server Wallets API
            tracing::info!(
                correlation_id = %correlation_id,
                privy_user_id = %claims.sub,
                "No embedded wallet found, creating one"
            );

            privy_client.create_wallet(&claims.sub).await.map_err(|e| {
                tracing::error!(
                    correlation_id = %correlation_id,
                    privy_user_id = %claims.sub,
                    error = %e,
                    "Failed to create embedded wallet"
                );
                match e {
                    privy::PrivyError::RateLimited {
                        retry_after_seconds,
                    } => AppError::ServiceUnavailable(format!(
                        "Service busy. Please retry after {retry_after_seconds} seconds"
                    )),
                    privy::PrivyError::UserNotFound(_) => {
                        AppError::BadRequest("Invalid Privy user".into())
                    }
                    _ => AppError::Internal("Failed to create wallet".into()),
                }
            })?
        }
    };

    let delegation_status = if privy_user.is_delegated() {
        "active"
    } else {
        "none"
    };

    // Extract email from Privy user's linked accounts
    let user_email = privy_user.email().map(|e| e.to_string());

    tracing::info!(
        correlation_id = %correlation_id,
        privy_user_id = %claims.sub,
        wallet_address = %wallet_address,
        delegation_status = %delegation_status,
        has_email = user_email.is_some(),
        "Wallet info ready"
    );

    // 4. Check if user exists in our database (active or soft-deleted for reactivation)
    let (user, is_new_user) = match state
        .user_queries
        .get_user_by_privy_id(&claims.sub)
        .await
        .map_err(|e| AppError::Internal(format!("Database error: {e}")))?
    {
        Some(existing_user) => {
            tracing::info!(
                correlation_id = %correlation_id,
                user_id = %existing_user.id,
                "Found existing user, syncing from Privy"
            );

            // Update delegation status and sync email/wallet from Privy
            let updated = state
                .user_queries
                .update_user_delegation(
                    existing_user.id,
                    delegation_status,
                    user_email.as_deref(),
                    Some(&wallet_address),
                )
                .await
                .map_err(|e| AppError::Internal(format!("Failed to update user: {e}")))?;

            // Reactivate account on successful login if it was disabled.
            if let Err(e) = state.user_queries.reactivate_account(updated.id).await {
                tracing::warn!(
                    correlation_id = %correlation_id,
                    user_id = %updated.id,
                    error = %e,
                    "Failed to reactivate account status during login"
                );
            }

            (updated, false)
        }
        None => {
            // Not found as active user: try soft-deleted (reactivate within cooling period)
            if let Some(soft_deleted_user) = state
                .user_queries
                .get_user_by_privy_id_include_deleted(&claims.sub)
                .await
                .map_err(|e| AppError::Internal(format!("Database error: {e}")))?
            {
                tracing::info!(
                    correlation_id = %correlation_id,
                    user_id = %soft_deleted_user.id,
                    "Reactivating soft-deleted user on login (within cooling period)"
                );

                state
                    .user_queries
                    .clear_soft_deleted_at(soft_deleted_user.id)
                    .await
                    .map_err(|e| {
                        AppError::Internal(format!("Failed to reactivate account: {e}"))
                    })?;

                let updated = state
                    .user_queries
                    .get_user_by_id(soft_deleted_user.id)
                    .await
                    .map_err(|e| AppError::Internal(format!("Database error: {e}")))?
                    .ok_or_else(|| {
                        AppError::Internal("User not found after reactivation".to_string())
                    })?;

                let updated = state
                    .user_queries
                    .update_user_delegation(
                        updated.id,
                        delegation_status,
                        user_email.as_deref(),
                        Some(&wallet_address),
                    )
                    .await
                    .map_err(|e| AppError::Internal(format!("Failed to update user: {e}")))?;

                if let Err(e) = state.user_queries.reactivate_account(updated.id).await {
                    tracing::warn!(
                        correlation_id = %correlation_id,
                        user_id = %updated.id,
                        error = %e,
                        "Failed to reactivate account status during login"
                    );
                }

                (updated, false)
            } else {
                tracing::info!(
                    correlation_id = %correlation_id,
                    privy_user_id = %claims.sub,
                    "Creating new user from Privy authentication"
                );

                // Validate platform code if required
                let platform_code_id =
                    validate_platform_code(&state, &request.platform_code).await?;

                let new_user = state
                    .user_queries
                    .create_privy_user(
                        &claims.sub,
                        &wallet_address,
                        request.username.as_deref(),
                        user_email.as_deref(),
                        delegation_status,
                        platform_code_id,
                        None,
                        None,
                    )
                    .await
                    .map_err(|e| AppError::Internal(format!("Failed to create user: {e}")))?;

                tracing::info!(
                    correlation_id = %correlation_id,
                    user_id = %new_user.id,
                    "New user created successfully"
                );

                (new_user, true)
            }
        }
    };

    // 5. Create server wallet if user doesn't have one (for trading)
    let user = if user.server_wallet_id.is_none() {
        tracing::info!(
            correlation_id = %correlation_id,
            user_id = %user.id,
            "User has no server wallet, creating one"
        );

        match privy_client.create_server_wallet_for_user(&claims.sub).await {
            Ok(server_wallet) => {
                tracing::info!(
                    correlation_id = %correlation_id,
                    user_id = %user.id,
                    server_wallet_id = %server_wallet.id,
                    server_wallet_address = %server_wallet.address,
                    "Server wallet created successfully"
                );

                // Update user record with server wallet
                match state
                    .user_queries
                    .update_user_server_wallet(user.id, &server_wallet.id, &server_wallet.address)
                    .await
                {
                    Ok(updated_user) => {
                        if updated_user.server_wallet_id.as_deref() != Some(&server_wallet.id)
                            || updated_user.server_wallet_address.as_deref()
                                != Some(&server_wallet.address)
                        {
                            tracing::warn!(
                                correlation_id = %correlation_id,
                                user_id = %user.id,
                                created_server_wallet_id = %server_wallet.id,
                                created_server_wallet_address = %server_wallet.address,
                                persisted_server_wallet_id = ?updated_user.server_wallet_id,
                                persisted_server_wallet_address = ?updated_user.server_wallet_address,
                                "Created server wallet was not persisted (likely concurrent assignment); using existing persisted wallet"
                            );
                        }
                        updated_user
                    }
                    Err(e) => {
                        tracing::error!(
                            correlation_id = %correlation_id,
                            user_id = %user.id,
                            error = %e,
                            "Failed to save server wallet to database"
                        );
                        // Continue with original user - they can retry on next login
                        user
                    }
                }
            }
            Err(e) => {
                tracing::error!(
                    correlation_id = %correlation_id,
                    user_id = %user.id,
                    error = %e,
                    "Failed to create server wallet"
                );
                // Continue without server wallet - user can retry on next login
                user
            }
        }
    } else {
        user
    };

    // 6. Log delegation event if active (for backward compat)
    if delegation_status == "active" {
        if let Err(e) = state
            .user_queries
            .log_delegation_event(
                user.id,
                if is_new_user { "granted" } else { "refreshed" },
                Some(&wallet_address),
                None,
            )
            .await
        {
            tracing::warn!(
                correlation_id = %correlation_id,
                error = %e,
                "Failed to log delegation event"
            );
        }
    }

    // 7. Generate JWT token for WebSocket authentication
    let token = create_jwt_token(&user.id.to_string()).map_err(|e| {
        tracing::error!(
            correlation_id = %correlation_id,
            error = %e,
            "Failed to generate JWT token"
        );
        AppError::Internal("Failed to generate authentication token".into())
    })?;

    Ok(Json(PrivyConnectResponse {
        token,
        user,
        is_new_user,
        wallet_address,
        delegation_status: delegation_status.to_string(),
        correlation_id,
    }))
}

/// Validate and consume platform code if required
async fn validate_platform_code(
    state: &AppState,
    platform_code: &Option<String>,
) -> Result<Option<Uuid>> {
    let require_codes = std::env::var("REQUIRE_PLATFORM_CODE")
        .unwrap_or_else(|_| "false".to_string())
        .to_lowercase()
        == "true";

    match platform_code {
        Some(code) if !code.is_empty() => {
            let _ = (state, code);
            return Err(AppError::BadRequest(
                "Platform access codes are not supported on the trade backend".into(),
            ));
        }
        _ if require_codes => Err(AppError::BadRequest(
            "Platform code is required for new user registration".into(),
        )),
        _ => Ok(None),
    }
}

// =============================================================================
// GET /api/v1/auth/me - Session validation endpoint
// =============================================================================

/// Response from /auth/me endpoint (minimal user data)
#[derive(Debug, Serialize, ToSchema)]
pub struct MeResponse {
    /// Minimal user information
    pub user: MeUser,
    /// Request correlation ID
    pub correlation_id: Uuid,
}

/// Minimal user data for session validation
#[derive(Debug, Serialize, ToSchema)]
pub struct MeUser {
    /// User ID
    pub id: Uuid,
    /// Username
    pub username: String,
    /// Wallet address
    pub wallet_address: String,
}

/// GET /api/v1/auth/me
///
/// Validate JWT token and return current user information.
/// Use this endpoint on app launch to check if the session is still valid.
#[utoipa::path(
    get,
    path = "/api/v1/auth/me",
    responses(
        (status = 200, description = "Session valid", body = MeResponse),
        (status = 401, description = "Invalid or expired token")
    ),
    tag = "Authentication",
    security(("bearer_auth" = []))
)]
pub async fn get_current_user(
    authenticated_user: AuthenticatedUser,
    Extension(correlation_id): Extension<CorrelationId>,
) -> Result<Json<MeResponse>> {
    let correlation_id = correlation_id.inner();

    tracing::debug!(
        correlation_id = %correlation_id,
        user_id = %authenticated_user.user_id,
        "Session validated for user"
    );

    Ok(Json(MeResponse {
        user: MeUser {
            id: authenticated_user.user_id,
            username: authenticated_user.username,
            wallet_address: authenticated_user.wallet_address,
        },
        correlation_id,
    }))
}

// =============================================================================
// POST /api/v1/auth/logout - Logout endpoint
// =============================================================================

/// Response from /auth/logout endpoint
#[derive(Debug, Serialize, ToSchema)]
pub struct LogoutResponse {
    /// Success message
    pub message: String,
    /// Request correlation ID
    pub correlation_id: Uuid,
}

/// JWT claims structure for extracting expiry
#[derive(Debug, Deserialize)]
struct JwtClaims {
    exp: i64,
}

/// POST /api/v1/auth/logout
///
/// Invalidate the current JWT token by adding it to a blacklist.
/// The token will be rejected on subsequent requests until it expires naturally.
#[utoipa::path(
    post,
    path = "/api/v1/auth/logout",
    responses(
        (status = 200, description = "Logged out successfully", body = LogoutResponse),
        (status = 401, description = "Invalid or expired token"),
        (status = 503, description = "Failed to invalidate token")
    ),
    tag = "Authentication",
    security(("bearer_auth" = []))
)]
pub async fn logout(
    authenticated_user: AuthenticatedUser,
    State(state): State<AppState>,
    Extension(correlation_id): Extension<CorrelationId>,
    headers: HeaderMap,
) -> Result<Json<LogoutResponse>> {
    let correlation_id = correlation_id.inner();

    // Extract the token from Authorization header
    let auth_header = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| AppError::Unauthorized("Missing Authorization header".into()))?;

    let token = auth_header
        .strip_prefix("Bearer ")
        .ok_or_else(|| AppError::Unauthorized("Invalid Authorization header format".into()))?;

    // Calculate remaining TTL from token expiry
    let ttl_secs = calculate_token_ttl(token).unwrap_or(86400); // Default to 24h if can't parse

    // Add token to blacklist
    if let Some(ref cache_service) = state.cache_service {
        cache_service
            .jwt_blacklist
            .add_to_blacklist(token, ttl_secs)
            .await
            .map_err(|e| {
                tracing::error!(
                    correlation_id = %correlation_id,
                    error = %e,
                    "Failed to add token to blacklist"
                );
                AppError::ServiceUnavailable(
                    "Authentication service temporarily unavailable".into(),
                )
            })?;

        tracing::info!(
            correlation_id = %correlation_id,
            user_id = %authenticated_user.user_id,
            ttl_secs = ttl_secs,
            "User logged out, token blacklisted"
        );
    } else {
        tracing::error!(
            correlation_id = %correlation_id,
            user_id = %authenticated_user.user_id,
            "Cache service not available; refusing logout without blacklist persistence"
        );
        return Err(AppError::ServiceUnavailable(
            "Authentication service temporarily unavailable".into(),
        ));
    }

    Ok(Json(LogoutResponse {
        message: "Logged out successfully".to_string(),
        correlation_id,
    }))
}

/// Calculate remaining TTL from JWT token
fn calculate_token_ttl(token: &str) -> Option<u64> {
    // Parse JWT payload directly without full verification
    // The token is already validated by middleware, so this is safe
    let parts: Vec<&str> = token.split('.').collect();
    if parts.len() != 3 {
        return None;
    }

    // Decode the payload (second part) using base64
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    let payload = URL_SAFE_NO_PAD.decode(parts[1]).ok()?;
    let claims: JwtClaims = serde_json::from_slice(&payload).ok()?;

    let now = Utc::now().timestamp();
    let remaining = claims.exp - now;

    if remaining > 0 {
        Some(remaining as u64)
    } else {
        // Token already expired, use minimal TTL
        Some(60)
    }
}
