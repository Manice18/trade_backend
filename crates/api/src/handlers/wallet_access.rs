use shared::{AppError, Result};

use crate::middleware::AuthenticatedUser;

pub(crate) fn ensure_user_owns_wallet(
    user: &AuthenticatedUser,
    wallet_address: &str,
    resource_name: &str,
) -> Result<()> {
    let wallet_lower = wallet_address.to_lowercase();
    let user_embedded_wallet = user.wallet_address.to_lowercase();
    let user_server_wallet = user
        .server_wallet_address
        .as_ref()
        .map(|w| w.to_lowercase())
        .unwrap_or_default();

    if wallet_lower == user_embedded_wallet || wallet_lower == user_server_wallet {
        return Ok(());
    }

    Err(AppError::Forbidden(format!(
        "Can only view your own wallet {resource_name}"
    )))
}

pub(crate) fn preferred_balance_wallet_address(user: &AuthenticatedUser) -> &str {
    user.server_wallet_address
        .as_deref()
        .filter(|wallet| !wallet.is_empty())
        .unwrap_or(&user.wallet_address)
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn auth_user(wallet_address: &str, server_wallet_address: Option<&str>) -> AuthenticatedUser {
        AuthenticatedUser {
            user_id: Uuid::nil(),
            privy_user_id: String::new(),
            wallet_address: wallet_address.to_string(),
            delegation_status: "none".to_string(),
            username: "tester".to_string(),
            server_wallet_id: None,
            server_wallet_address: server_wallet_address.map(ToString::to_string),
        }
    }

    #[test]
    fn allows_embedded_wallet_access() {
        let user = auth_user("EmbeddedWallet", Some("ServerWallet"));
        assert!(ensure_user_owns_wallet(&user, "embeddedwallet", "balance").is_ok());
    }

    #[test]
    fn allows_server_wallet_access() {
        let user = auth_user("EmbeddedWallet", Some("ServerWallet"));
        assert!(ensure_user_owns_wallet(&user, "serverwallet", "portfolio chart").is_ok());
    }

    #[test]
    fn rejects_foreign_wallet_access() {
        let user = auth_user("EmbeddedWallet", Some("ServerWallet"));
        let err = ensure_user_owns_wallet(&user, "OtherWallet", "transactions")
            .expect_err("foreign wallet should be rejected");

        match err {
            AppError::Forbidden(message) => {
                assert_eq!(message, "Can only view your own wallet transactions");
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn preferred_balance_wallet_prefers_server_wallet() {
        let user = auth_user("EmbeddedWallet", Some("ServerWallet"));
        assert_eq!(preferred_balance_wallet_address(&user), "ServerWallet");
    }

    #[test]
    fn preferred_balance_wallet_falls_back_to_embedded_wallet() {
        let user = auth_user("EmbeddedWallet", None);
        assert_eq!(preferred_balance_wallet_address(&user), "EmbeddedWallet");
    }
}
