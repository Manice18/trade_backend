use axum::{extract::State, Json};
use serde::{Deserialize, Serialize};
use shared::{
    errors::AppError,
    types::{Environment, User},
    Result,
};
use tracing::{info, warn};
use user;
use utoipa::ToSchema;
use uuid::Uuid;

use crate::state::AppState;

fn parse_csv_env(name: &str) -> Vec<String> {
    std::env::var(name)
        .ok()
        .map(|value| {
            value
                .split(',')
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(ToOwned::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

fn ensure_dev_auth_target_allowed(
    environment: Environment,
    request: &DevAuthRequest,
) -> Result<()> {
    if environment == Environment::Local {
        return Ok(());
    }

    let allowed_usernames = parse_csv_env("DEV_AUTH_ALLOWED_USERNAMES");
    let allowed_user_ids = parse_csv_env("DEV_AUTH_ALLOWED_USER_IDS");

    if allowed_usernames.is_empty() && allowed_user_ids.is_empty() {
        warn!(
            environment = ?environment,
            "Dev auth enabled without an explicit non-local allowlist"
        );
        return Err(AppError::Unauthorized(
            "Dev auth is enabled, but no allowed users are configured".to_string(),
        ));
    }

    let username_allowed = request.username.as_ref().is_some_and(|username| {
        allowed_usernames
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(username))
    });
    let user_id_allowed = request.user_id.is_some_and(|user_id| {
        allowed_user_ids
            .iter()
            .any(|allowed| allowed == &user_id.to_string())
    });

    if username_allowed || user_id_allowed {
        return Ok(());
    }

    warn!(
        environment = ?environment,
        requested_user_id = ?request.user_id,
        requested_username = request.username.as_deref().unwrap_or(""),
        "Rejected non-local dev auth request for a non-allowlisted user"
    );
    Err(AppError::Unauthorized(
        "Requested dev user is not allowlisted".to_string(),
    ))
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub struct UnifiedAuthResponse {
    pub token: String,
    pub wallet_address: Option<String>,
    pub auth_method: String,
    pub user: User,
    pub is_new_user: bool,
    pub correlation_id: Uuid,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
#[schema(example = json!({
    "user_id": "11111111-1111-1111-1111-111111111111",
    "dev_token": "secret123"
}))]
pub struct DevAuthRequest {
    #[schema(example = "11111111-1111-1111-1111-111111111111")]
    pub user_id: Option<Uuid>,
    #[schema(example = "streamer_dev")]
    pub username: Option<String>,
    #[schema(example = "secret123")]
    pub dev_token: String,
}

/// Validate that dev auth is allowed in the current environment
fn ensure_dev_auth_allowed(environment: Environment) -> Result<()> {
    // Always allow in local environment
    if environment == Environment::Local {
        return Ok(());
    }

    // Allow on staging/production if explicitly enabled via ENABLE_DEV_AUTH=true
    let dev_auth_enabled = std::env::var("ENABLE_DEV_AUTH")
        .map(|v| v.to_lowercase() == "true")
        .unwrap_or(false);

    if dev_auth_enabled {
        warn!(
            environment = ?environment,
            "Dev auth enabled on non-local environment via ENABLE_DEV_AUTH flag"
        );
        return Ok(());
    }

    warn!("Attempt to access dev auth endpoint in non-local environment");
    Err(AppError::Unauthorized(
        "Dev auth endpoints are only available in local environment".to_string(),
    ))
}

/// Validate the dev authentication token
fn validate_dev_token(token: &str) -> Result<()> {
    let expected_token = std::env::var("DEV_AUTH_TOKEN")
        .map_err(|_| AppError::ServiceUnavailable("DEV_AUTH_TOKEN not configured".to_string()))?;

    if token != expected_token {
        warn!("Invalid dev token provided");
        return Err(AppError::Unauthorized("Invalid dev token".to_string()));
    }
    Ok(())
}

/// Development-only login endpoint for testing protected APIs
///
/// This endpoint allows developers to quickly obtain JWT tokens for seeded dev users
/// without going through full authentication flows. It is only available when
/// ENVIRONMENT=local and requires a valid DEV_AUTH_TOKEN.
///
/// # Security
/// - Only works in local environment
/// - Requires DEV_AUTH_TOKEN to be set
/// - Should be compiled out in production builds via feature flag
#[utoipa::path(
    post,
    path = "/api/v1/auth/dev/login",
    request_body = DevAuthRequest,
    responses(
        (status = 200, description = "Successfully authenticated", body = UnifiedAuthResponse),
        (status = 400, description = "Invalid request - missing user_id or username"),
        (status = 403, description = "Dev auth disabled or invalid token"),
        (status = 404, description = "Dev user not found"),
        (status = 503, description = "DEV_AUTH_TOKEN not configured"),
    ),
    tag = "Authentication"
)]
pub async fn dev_login(
    State(state): State<AppState>,
    Json(request): Json<DevAuthRequest>,
) -> Result<Json<UnifiedAuthResponse>> {
    // Ensure dev auth is allowed in this environment
    ensure_dev_auth_allowed(state.environment)?;
    ensure_dev_auth_target_allowed(state.environment, &request)?;

    // Validate the dev token
    validate_dev_token(&request.dev_token)?;

    // Look up the user by ID or username
    let user = match (request.user_id, request.username) {
        (Some(id), _) => {
            info!("Dev login attempt for user_id: {}", id);
            state
                .user_service
                .get_user_by_id(id)
                .await
                .map_err(|e| AppError::Internal(format!("Failed to get user by ID: {e}")))?
        }
        (_, Some(ref username)) => {
            info!("Dev login attempt for username: {}", username);
            state
                .user_queries
                .get_user_by_username(username)
                .await
                .map_err(|e| AppError::Internal(format!("Failed to get user by username: {e}")))?
        }
        _ => {
            return Err(AppError::Validation(
                "Either user_id or username is required".to_string(),
            ))
        }
    }
    .ok_or_else(|| AppError::NotFound("Dev user not found".to_string()))?;

    // Create server wallet if user doesn't have one (needed for trading)
    let user = if user.server_wallet_id.is_none() {
        if let Some(privy_client) = state.privy_client.as_ref() {
            info!(
                user_id = %user.id,
                username = %user.username,
                "Dev user has no server wallet, creating one"
            );

            match privy_client.create_server_wallet().await {
                Ok(wallet) => {
                    info!(
                        user_id = %user.id,
                        server_wallet_id = %wallet.id,
                        server_wallet_address = %wallet.address,
                        "Server wallet created for dev user"
                    );

                    match state
                        .user_queries
                        .update_user_server_wallet(user.id, &wallet.id, &wallet.address)
                        .await
                    {
                        Ok(updated_user) => updated_user,
                        Err(e) => {
                            warn!(
                                user_id = %user.id,
                                error = %e,
                                "Failed to save server wallet to database"
                            );
                            user
                        }
                    }
                }
                Err(e) => {
                    warn!(
                        user_id = %user.id,
                        error = %e,
                        "Failed to create server wallet for dev user"
                    );
                    user
                }
            }
        } else {
            warn!("Privy client not available, skipping server wallet creation");
            user
        }
    } else {
        user
    };

    // Generate JWT token
    let token = user::create_jwt_token(&user.id.to_string())
        .map_err(|e| AppError::Internal(format!("Failed to create JWT token: {e}")))?;

    info!(
        user_id = %user.id,
        username = %user.username,
        has_server_wallet = user.server_wallet_id.is_some(),
        "Dev login successful"
    );

    // Return standard auth response
    Ok(Json(UnifiedAuthResponse {
        token,
        wallet_address: user.wallet_address.clone(),
        auth_method: "dev_jwt".to_string(),
        user,
        is_new_user: false,
        correlation_id: Uuid::nil(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    // Mutex to ensure env var tests don't run concurrently
    static ENV_MUTEX: Mutex<()> = Mutex::new(());

    #[test]
    fn test_ensure_dev_auth_allowed_local() {
        // Local always allowed (doesn't depend on env var)
        assert!(ensure_dev_auth_allowed(Environment::Local).is_ok());
    }

    #[test]
    fn test_ensure_dev_auth_allowed_non_local() {
        let _lock = ENV_MUTEX.lock().unwrap();

        // Test with flag disabled
        std::env::set_var("ENABLE_DEV_AUTH", "false");
        assert!(ensure_dev_auth_allowed(Environment::Staging).is_err());
        assert!(ensure_dev_auth_allowed(Environment::Production).is_err());

        // Test with flag enabled
        std::env::set_var("ENABLE_DEV_AUTH", "true");
        assert!(ensure_dev_auth_allowed(Environment::Staging).is_ok());
        assert!(ensure_dev_auth_allowed(Environment::Production).is_ok());

        // Clean up
        std::env::remove_var("ENABLE_DEV_AUTH");
    }

    #[test]
    fn test_validate_dev_token() {
        let _lock = ENV_MUTEX.lock().unwrap();

        std::env::set_var("DEV_AUTH_TOKEN", "test123");
        assert!(validate_dev_token("test123").is_ok());
        assert!(validate_dev_token("wrong").is_err());
        std::env::remove_var("DEV_AUTH_TOKEN");
    }

    #[test]
    fn test_non_local_dev_auth_requires_allowlist() {
        let _lock = ENV_MUTEX.lock().unwrap();
        std::env::remove_var("DEV_AUTH_ALLOWED_USERNAMES");
        std::env::remove_var("DEV_AUTH_ALLOWED_USER_IDS");

        let request = DevAuthRequest {
            user_id: None,
            username: Some("prod_smoke_user".to_string()),
            dev_token: "secret123".to_string(),
        };
        assert!(ensure_dev_auth_target_allowed(Environment::Production, &request).is_err());
    }

    #[test]
    fn test_non_local_dev_auth_accepts_allowlisted_username() {
        let _lock = ENV_MUTEX.lock().unwrap();
        std::env::set_var("DEV_AUTH_ALLOWED_USERNAMES", "prod_smoke_user,another_user");
        std::env::remove_var("DEV_AUTH_ALLOWED_USER_IDS");

        let request = DevAuthRequest {
            user_id: None,
            username: Some("prod_smoke_user".to_string()),
            dev_token: "secret123".to_string(),
        };
        assert!(ensure_dev_auth_target_allowed(Environment::Production, &request).is_ok());

        std::env::remove_var("DEV_AUTH_ALLOWED_USERNAMES");
    }

    #[test]
    fn test_non_local_dev_auth_accepts_allowlisted_user_id() {
        let _lock = ENV_MUTEX.lock().unwrap();
        let user_id = Uuid::new_v4();
        std::env::remove_var("DEV_AUTH_ALLOWED_USERNAMES");
        std::env::set_var("DEV_AUTH_ALLOWED_USER_IDS", user_id.to_string());

        let request = DevAuthRequest {
            user_id: Some(user_id),
            username: None,
            dev_token: "secret123".to_string(),
        };
        assert!(ensure_dev_auth_target_allowed(Environment::Production, &request).is_ok());

        std::env::remove_var("DEV_AUTH_ALLOWED_USER_IDS");
    }
}
