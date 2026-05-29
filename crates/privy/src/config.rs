//! Configuration for the Privy client.

use crate::PrivyError;

/// Configuration for connecting to Privy API.
#[derive(Debug, Clone)]
pub struct PrivyConfig {
    /// Privy application ID
    pub app_id: String,

    /// Privy application secret
    pub app_secret: String,

    /// Privy API base URL (default: https://api.privy.io)
    pub api_url: String,

    /// Optional custom JWKS URL (default: https://auth.privy.io/api/v1/apps/{app_id}/jwks.json)
    /// Useful for testing with a mock JWKS server
    pub jwks_url: Option<String>,

    /// Optional P-256 private key for authorization signing (with "wallet-auth:" prefix)
    /// Set via PRIVY_AUTHORIZATION_KEY
    pub authorization_key: Option<String>,

    /// ID of the authorization key registered in the Privy dashboard.
    /// When set, every server wallet created with `create_server_wallet_for_user` will
    /// include this key as an authorized signer, enabling server-side export.
    /// Set via PRIVY_AUTHORIZATION_KEY_ID
    pub authorization_key_id: Option<String>,

    /// Request timeout in seconds (default: 30)
    pub timeout_seconds: u64,

    /// Enable mock signing for local testing (returns fake signatures)
    /// Set via PRIVY_MOCK_SIGNING=true
    pub mock_signing: bool,
}

impl PrivyConfig {
    /// Load configuration from environment variables.
    ///
    /// Required env vars:
    /// - `PRIVY_APP_ID`: Your Privy application ID
    /// - `PRIVY_APP_SECRET`: Your Privy application secret
    ///
    /// Optional env vars:
    /// - `PRIVY_API_URL`: API base URL (default: https://api.privy.io)
    /// - `PRIVY_JWKS_URL`: Custom JWKS URL for testing (default: https://auth.privy.io/api/v1/apps/{app_id}/jwks.json)
    /// - `PRIVY_AUTHORIZATION_KEY`: P-256 private key PEM for signed requests
    /// - `PRIVY_TIMEOUT_SECONDS`: Request timeout (default: 30)
    pub fn from_env() -> Result<Self, PrivyError> {
        let app_id = std::env::var("PRIVY_APP_ID").map_err(|_| {
            PrivyError::Configuration("PRIVY_APP_ID environment variable not set".into())
        })?;

        if app_id.is_empty() {
            return Err(PrivyError::Configuration(
                "PRIVY_APP_ID cannot be empty".into(),
            ));
        }

        let app_secret = std::env::var("PRIVY_APP_SECRET").map_err(|_| {
            PrivyError::Configuration("PRIVY_APP_SECRET environment variable not set".into())
        })?;

        if app_secret.is_empty() {
            return Err(PrivyError::Configuration(
                "PRIVY_APP_SECRET cannot be empty".into(),
            ));
        }

        let api_url =
            std::env::var("PRIVY_API_URL").unwrap_or_else(|_| "https://api.privy.io".into());

        let jwks_url = std::env::var("PRIVY_JWKS_URL").ok();

        let authorization_key = std::env::var("PRIVY_AUTHORIZATION_KEY").ok();
        let authorization_key_id = std::env::var("PRIVY_AUTHORIZATION_KEY_ID").ok();

        let timeout_seconds = std::env::var("PRIVY_TIMEOUT_SECONDS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(30);

        let mock_signing = std::env::var("PRIVY_MOCK_SIGNING")
            .map(|v| v.to_lowercase() == "true" || v == "1")
            .unwrap_or(false);

        Ok(Self {
            app_id,
            app_secret,
            api_url,
            jwks_url,
            authorization_key,
            authorization_key_id,
            timeout_seconds,
            mock_signing,
        })
    }

    /// Create a new config with the given app ID and secret.
    ///
    /// Uses default values for other settings.
    pub fn new(app_id: impl Into<String>, app_secret: impl Into<String>) -> Self {
        Self {
            app_id: app_id.into(),
            app_secret: app_secret.into(),
            api_url: "https://api.privy.io".into(),
            jwks_url: None,
            authorization_key: None,
            authorization_key_id: None,
            timeout_seconds: 30,
            mock_signing: false,
        }
    }

    /// Enable mock signing for local testing
    pub fn with_mock_signing(mut self, enabled: bool) -> Self {
        self.mock_signing = enabled;
        self
    }

    /// Set the API URL (for testing or custom deployments)
    pub fn with_api_url(mut self, url: impl Into<String>) -> Self {
        self.api_url = url.into();
        self
    }

    /// Set a custom JWKS URL (for testing with mock servers)
    pub fn with_jwks_url(mut self, url: impl Into<String>) -> Self {
        self.jwks_url = Some(url.into());
        self
    }

    /// Set the authorization key for signed requests
    pub fn with_authorization_key(mut self, key: impl Into<String>) -> Self {
        self.authorization_key = Some(key.into());
        self
    }

    /// Set the request timeout
    pub fn with_timeout(mut self, seconds: u64) -> Self {
        self.timeout_seconds = seconds;
        self
    }

    /// Get the JWKS URL, using custom if set or the default Privy URL
    pub fn jwks_url(&self) -> String {
        self.jwks_url.clone().unwrap_or_else(|| {
            format!(
                "https://auth.privy.io/api/v1/apps/{}/jwks.json",
                self.app_id
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_config_new() {
        let config = PrivyConfig::new("app123", "secret456");
        assert_eq!(config.app_id, "app123");
        assert_eq!(config.app_secret, "secret456");
        assert_eq!(config.api_url, "https://api.privy.io");
        assert!(config.jwks_url.is_none());
        assert!(config.authorization_key.is_none());
        assert_eq!(config.timeout_seconds, 30);
        assert!(!config.mock_signing);
    }

    #[test]
    fn test_config_builder() {
        let config = PrivyConfig::new("app", "secret")
            .with_api_url("https://custom.privy.io")
            .with_jwks_url("https://mock.test/jwks.json")
            .with_authorization_key("key")
            .with_timeout(60);

        assert_eq!(config.api_url, "https://custom.privy.io");
        assert_eq!(config.jwks_url, Some("https://mock.test/jwks.json".into()));
        assert_eq!(config.authorization_key, Some("key".into()));
        assert_eq!(config.timeout_seconds, 60);
    }

    #[test]
    fn test_jwks_url_default() {
        let config = PrivyConfig::new("my-app-id", "secret");
        assert_eq!(
            config.jwks_url(),
            "https://auth.privy.io/api/v1/apps/my-app-id/jwks.json"
        );
    }

    #[test]
    fn test_jwks_url_custom() {
        let config =
            PrivyConfig::new("my-app-id", "secret").with_jwks_url("https://mock.test/jwks.json");
        assert_eq!(config.jwks_url(), "https://mock.test/jwks.json");
    }
}
