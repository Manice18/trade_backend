use shared::{AppError, Result};
use uuid::Uuid;

use crate::state::AppState;
use shared::types::Environment;

const ADMIN_PUBLIC_ENV: &str = "ADMIN_PUBLIC_IN_STAGING";

/// Check if the user is an admin or if admin access is allowed in staging.
pub async fn require_admin(state: &AppState, user_id: Uuid, correlation_id: Uuid) -> Result<()> {
    let admin_public = admin_public_in_staging();
    require_admin_with_check(
        state.environment,
        admin_public,
        user_id,
        correlation_id,
        |user_id| state.user_queries.is_user_admin(user_id),
    )
    .await
}

fn admin_public_in_staging() -> bool {
    std::env::var(ADMIN_PUBLIC_ENV)
        .unwrap_or_else(|_| "false".to_string())
        .to_lowercase()
        == "true"
}

async fn require_admin_with_check<F, Fut, E>(
    environment: Environment,
    admin_public: bool,
    user_id: Uuid,
    correlation_id: Uuid,
    check_admin: F,
) -> Result<()>
where
    F: FnOnce(Uuid) -> Fut,
    Fut: std::future::Future<Output = std::result::Result<bool, E>>,
    E: std::fmt::Display,
{
    let is_staging = environment.is_staging() || environment.is_local();
    if is_staging && admin_public {
        tracing::debug!(
            correlation_id = %correlation_id,
            user_id = %user_id,
            "Admin access granted (staging mode with ADMIN_PUBLIC_IN_STAGING=true)"
        );
        return Ok(());
    }

    if environment.is_production() && admin_public {
        tracing::error!(
            correlation_id = %correlation_id,
            environment = %environment,
            "ADMIN_PUBLIC_IN_STAGING set in production; ignoring"
        );
    }

    let is_admin = check_admin(user_id).await.map_err(|e| {
        tracing::error!(
            correlation_id = %correlation_id,
            error = %e,
            "Failed to check admin status"
        );
        AppError::Internal("Failed to verify admin status".to_string())
    })?;

    if !is_admin {
        tracing::warn!(
            correlation_id = %correlation_id,
            user_id = %user_id,
            "Non-admin user attempted to access admin endpoint"
        );
        return Err(AppError::Forbidden("Admin access required".to_string()));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn allows_admin_public_in_staging() {
        let user_id = Uuid::new_v4();
        let correlation_id = Uuid::new_v4();

        let result = require_admin_with_check(
            Environment::Staging,
            true,
            user_id,
            correlation_id,
            |_| async { Ok::<bool, &'static str>(false) },
        )
        .await;

        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn production_does_not_bypass_admin_check() {
        let user_id = Uuid::new_v4();
        let correlation_id = Uuid::new_v4();

        let result = require_admin_with_check(
            Environment::Production,
            true,
            user_id,
            correlation_id,
            |_| async { Ok::<bool, &'static str>(false) },
        )
        .await;

        assert!(matches!(result, Err(AppError::Forbidden(_))));
    }

    #[tokio::test]
    async fn non_admin_forbidden_without_override() {
        let user_id = Uuid::new_v4();
        let correlation_id = Uuid::new_v4();

        let result = require_admin_with_check(
            Environment::Staging,
            false,
            user_id,
            correlation_id,
            |_| async { Ok::<bool, &'static str>(false) },
        )
        .await;

        assert!(matches!(result, Err(AppError::Forbidden(_))));
    }
}
