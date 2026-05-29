//! Error types for Privy API operations.

use thiserror::Error;

/// Errors that can occur when interacting with the Privy API.
#[derive(Debug, Error)]
pub enum PrivyError {
    /// Privy API returned an error response
    #[error("Privy API error (status {status}): {message}")]
    ApiError {
        /// HTTP status code
        status: u16,
        /// Error message from API
        message: String,
    },

    /// Access token is invalid or malformed
    #[error("Invalid access token: {0}")]
    InvalidToken(String),

    /// Access token has expired
    #[error("Access token expired")]
    TokenExpired,

    /// Token verification failed
    #[error("Token verification failed: {0}")]
    VerificationFailed(String),

    /// User not found in Privy
    #[error("User not found: {0}")]
    UserNotFound(String),

    /// Wallet has not been delegated by user
    #[error("Wallet not delegated for user: {0}")]
    WalletNotDelegated(String),

    /// User has no embedded wallet
    #[error("No embedded wallet found for user")]
    NoEmbeddedWallet,

    /// Invalid request parameters
    #[error("Invalid request: {0}")]
    InvalidRequest(String),

    /// Transaction or message signing failed
    #[error("Signing failed: {0}")]
    SigningFailed(String),

    /// Network/HTTP error
    #[error("Network error: {0}")]
    Network(#[from] reqwest::Error),

    /// Configuration error (missing env vars, etc.)
    #[error("Configuration error: {0}")]
    Configuration(String),

    /// JSON parsing error
    #[error("JSON parsing error: {0}")]
    Json(#[from] serde_json::Error),

    /// Rate limited by Privy API
    #[error("Rate limited - retry after {retry_after_seconds}s")]
    RateLimited {
        /// Seconds to wait before retrying
        retry_after_seconds: u64,
    },
}

impl PrivyError {
    /// Check if this error is potentially transient and could succeed on retry
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            PrivyError::Network(_) | PrivyError::RateLimited { .. }
        )
    }

    /// Check if this is an authentication error
    pub fn is_auth_error(&self) -> bool {
        matches!(
            self,
            PrivyError::InvalidToken(_)
                | PrivyError::TokenExpired
                | PrivyError::VerificationFailed(_)
        )
    }

    /// Get HTTP status code equivalent for this error
    pub fn http_status(&self) -> u16 {
        match self {
            PrivyError::InvalidToken(_) => 401,
            PrivyError::TokenExpired => 401,
            PrivyError::VerificationFailed(_) => 401,
            PrivyError::UserNotFound(_) => 404,
            PrivyError::WalletNotDelegated(_) => 403,
            PrivyError::NoEmbeddedWallet => 400,
            PrivyError::InvalidRequest(_) => 400,
            PrivyError::SigningFailed(_) => 500,
            PrivyError::Network(_) => 502,
            PrivyError::Configuration(_) => 500,
            PrivyError::Json(_) => 500,
            PrivyError::RateLimited { .. } => 429,
            PrivyError::ApiError { status, .. } => *status,
        }
    }
}

/// Result type alias for Privy operations
pub type Result<T> = std::result::Result<T, PrivyError>;
