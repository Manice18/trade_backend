//! Authentication middleware using our JWT tokens.
//!
//! This module provides extractors for authenticated requests:
//! - `AuthenticatedUser` - Requires valid JWT token
//! - `OptionalAuthenticatedUser` - Optional authentication
//! - `TradingUser` - Requires valid token AND server wallet (for trading)
//! - `DelegatedUser` - DEPRECATED: Use `TradingUser` instead

use axum::{
    extract::{FromRef, FromRequestParts},
    http::{header, request::Parts, StatusCode},
};
use uuid::Uuid;

use crate::state::AppState;

fn blacklist_check_rejection<E: std::fmt::Display>(
    result: std::result::Result<bool, E>,
) -> Option<(StatusCode, String)> {
    match result {
        Ok(true) => Some((
            StatusCode::UNAUTHORIZED,
            "Token has been revoked. Please log in again.".to_string(),
        )),
        Ok(false) => None,
        Err(e) => {
            tracing::error!(
                error = %e,
                "Failed to check JWT blacklist; denying authenticated request"
            );
            Some((
                StatusCode::SERVICE_UNAVAILABLE,
                "Authentication service temporarily unavailable".to_string(),
            ))
        }
    }
}

/// Authenticated user extracted from JWT token.
///
/// Use this extractor for endpoints that require authentication.
#[derive(Debug, Clone)]
pub struct AuthenticatedUser {
    /// Internal user ID (UUID)
    pub user_id: Uuid,
    /// Privy user ID (e.g., "did:privy:abc123") - may be empty for legacy users
    #[allow(dead_code)]
    pub privy_user_id: String,
    /// User's Solana wallet address (embedded wallet)
    pub wallet_address: String,
    /// Delegation status: "none", "pending", or "active"
    #[allow(dead_code)]
    pub delegation_status: String,
    /// Username
    pub username: String,
    /// Server wallet ID for trading (app-owned, no delegation needed)
    pub server_wallet_id: Option<String>,
    /// Server wallet address (Solana base58)
    pub server_wallet_address: Option<String>,
}

impl AuthenticatedUser {
    /// Check if user has granted wallet delegation
    #[allow(dead_code)]
    pub fn is_delegated(&self) -> bool {
        self.delegation_status == "active"
    }
}

impl<S> FromRequestParts<S> for AuthenticatedUser
where
    S: Send + Sync,
    AppState: FromRef<S>,
{
    type Rejection = (StatusCode, String);

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let state = AppState::from_ref(state);

        // Extract Bearer token from Authorization header
        let auth_header = parts
            .headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| {
                (
                    StatusCode::UNAUTHORIZED,
                    "Missing Authorization header".to_string(),
                )
            })?;

        if !auth_header.starts_with("Bearer ") {
            return Err((
                StatusCode::UNAUTHORIZED,
                "Invalid Authorization header format. Expected 'Bearer <token>'".to_string(),
            ));
        }

        let token = &auth_header[7..];

        // Check if token is blacklisted (logout)
        if let Some(ref cache_service) = state.cache_service {
            if let Some(rejection) =
                blacklist_check_rejection(cache_service.jwt_blacklist.is_blacklisted(token).await)
            {
                if rejection.0 == StatusCode::UNAUTHORIZED {
                    tracing::debug!("Token is blacklisted (user logged out)");
                }
                return Err(rejection);
            }
        }

        // Validate JWT and extract user_id
        let user_id_str = user::validate_jwt_token(token).map_err(|e| {
            tracing::debug!(error = %e, "JWT validation failed");
            (
                StatusCode::UNAUTHORIZED,
                "Invalid or expired token".to_string(),
            )
        })?;

        let user_id = Uuid::parse_str(&user_id_str).map_err(|e| {
            tracing::error!(error = %e, user_id = %user_id_str, "Invalid user ID in JWT");
            (StatusCode::UNAUTHORIZED, "Invalid token claims".to_string())
        })?;

        // Look up user by ID
        let user = state
            .user_queries
            .get_user_by_id(user_id)
            .await
            .map_err(|e| {
                tracing::error!(error = %e, "Database error during user lookup");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Internal server error".to_string(),
                )
            })?
            .ok_or_else(|| {
                tracing::debug!(user_id = %user_id, "User not found for ID in JWT");
                (
                    StatusCode::UNAUTHORIZED,
                    "User not found. Please log in again.".to_string(),
                )
            })?;

        Ok(AuthenticatedUser {
            user_id: user.id,
            privy_user_id: user.privy_user_id.unwrap_or_default(),
            wallet_address: user.wallet_address.unwrap_or_default(),
            delegation_status: user.delegation_status.unwrap_or_else(|| "none".to_string()),
            username: user.username,
            server_wallet_id: user.server_wallet_id,
            server_wallet_address: user.server_wallet_address,
        })
    }
}

/// Optional authentication - doesn't fail if no token is provided.
///
/// Use this for endpoints that have different behavior for authenticated
/// vs unauthenticated users.
#[derive(Debug, Clone)]
pub struct OptionalAuthenticatedUser(pub Option<AuthenticatedUser>);

impl<S> FromRequestParts<S> for OptionalAuthenticatedUser
where
    S: Send + Sync,
    AppState: FromRef<S>,
{
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match AuthenticatedUser::from_request_parts(parts, state).await {
            Ok(user) => Ok(OptionalAuthenticatedUser(Some(user))),
            Err(_) => Ok(OptionalAuthenticatedUser(None)),
        }
    }
}

/// Authenticated user with server wallet for trading.
///
/// Use this extractor for endpoints that execute trades via server wallet.
/// Returns 403 Forbidden if the user doesn't have a server wallet set up.
#[derive(Debug, Clone)]
pub struct TradingUser(pub AuthenticatedUser);

impl std::ops::Deref for TradingUser {
    type Target = AuthenticatedUser;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<S> FromRequestParts<S> for TradingUser
where
    S: Send + Sync,
    AppState: FromRef<S>,
{
    type Rejection = (StatusCode, String);

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let user = AuthenticatedUser::from_request_parts(parts, state).await?;

        if user.server_wallet_id.is_none() {
            tracing::debug!(
                user_id = %user.user_id,
                "User has no server wallet - action requires server wallet"
            );
            return Err((
                StatusCode::FORBIDDEN,
                "Trading requires a server wallet. Please re-authenticate.".to_string(),
            ));
        }

        Ok(TradingUser(user))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blacklist_check_rejection_handles_blacklisted_tokens() {
        let rejection = blacklist_check_rejection::<&str>(Ok(true));
        assert_eq!(
            rejection,
            Some((
                StatusCode::UNAUTHORIZED,
                "Token has been revoked. Please log in again.".to_string()
            ))
        );
    }

    #[test]
    fn blacklist_check_rejection_handles_backend_failures() {
        let rejection = blacklist_check_rejection::<&str>(Err("redis unavailable"));
        assert_eq!(
            rejection,
            Some((
                StatusCode::SERVICE_UNAVAILABLE,
                "Authentication service temporarily unavailable".to_string()
            ))
        );
    }
}
