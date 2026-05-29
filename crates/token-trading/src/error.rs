//! Error types for trading operations.

use thiserror::Error;

/// Trading operation errors
#[derive(Debug, Error)]
pub enum TradingError {
    /// Invalid trade request
    #[error("Invalid request: {0}")]
    InvalidRequest(String),

    /// Invalid amount specified
    #[error("Invalid amount: {0}")]
    InvalidAmount(String),

    /// Token not found
    #[error("Token not found: {0}")]
    TokenNotFound(String),

    /// Insufficient balance
    #[error("Insufficient balance: {0}")]
    InsufficientBalance(String),

    /// Slippage exceeded (detailed)
    #[error("Slippage exceeded: expected {expected}, got {actual}")]
    SlippageExceededDetail { expected: String, actual: String },

    /// Slippage exceeded (simple message)
    #[error("Slippage exceeded: {0}")]
    SlippageExceeded(String),

    /// Transaction simulation failed
    #[error("Simulation failed: {0}")]
    SimulationFailed(String),

    /// Transaction failed
    #[error("Transaction failed: {0}")]
    TransactionFailed(String),

    /// RPC error
    #[error("RPC error: {0}")]
    RpcError(String),

    /// Transaction expired
    #[error("Transaction expired")]
    TransactionExpired,

    /// Pool not found
    #[error("Pool not found for token: {0}")]
    PoolNotFound(String),

    /// Pool exists but is not valid for the active cluster or current state
    #[error("Pool unavailable: {0}")]
    PoolUnavailable(String),

    /// Service temporarily unavailable
    #[error("Service unavailable: {0}")]
    ServiceUnavailable(String),

    /// Rate limited by external service (with retry time)
    #[error("Rate limited - retry after {retry_after_seconds}s")]
    RateLimitedRetry {
        /// Seconds to wait before retrying
        retry_after_seconds: u64,
    },

    /// Rate limited by external service (simple message)
    #[error("Rate limited: {0}")]
    RateLimited(String),

    /// Signing operation failed
    #[error("Signing failed: {0}")]
    SigningFailed(String),

    /// Internal error
    #[error("Internal error: {0}")]
    Internal(String),
}

impl TradingError {
    /// Get the error code for API responses
    pub fn error_code(&self) -> &'static str {
        match self {
            TradingError::InvalidRequest(_) => "INVALID_REQUEST",
            TradingError::InvalidAmount(_) => "INVALID_AMOUNT",
            TradingError::TokenNotFound(_) => "TOKEN_NOT_FOUND",
            TradingError::InsufficientBalance(_) => "INSUFFICIENT_BALANCE",
            TradingError::SlippageExceededDetail { .. } => "SLIPPAGE_EXCEEDED",
            TradingError::SlippageExceeded(_) => "SLIPPAGE_EXCEEDED",
            TradingError::SimulationFailed(_) => "SIMULATION_FAILED",
            TradingError::TransactionFailed(_) => "TRANSACTION_FAILED",
            TradingError::RpcError(_) => "RPC_ERROR",
            TradingError::TransactionExpired => "TRANSACTION_EXPIRED",
            TradingError::PoolNotFound(_) => "POOL_NOT_FOUND",
            TradingError::PoolUnavailable(_) => "POOL_UNAVAILABLE",
            TradingError::ServiceUnavailable(_) => "SERVICE_UNAVAILABLE",
            TradingError::RateLimitedRetry { .. } => "RATE_LIMITED",
            TradingError::RateLimited(_) => "RATE_LIMITED",
            TradingError::SigningFailed(_) => "SIGNING_FAILED",
            TradingError::Internal(_) => "INTERNAL_ERROR",
        }
    }

    /// Check if this error is retryable
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            TradingError::RpcError(_)
                | TradingError::TransactionExpired
                | TradingError::PoolUnavailable(_)
                | TradingError::ServiceUnavailable(_)
                | TradingError::RateLimitedRetry { .. }
                | TradingError::RateLimited(_)
        )
    }

    /// Check if this is a confirmation timeout (tx may still land on-chain)
    ///
    /// This distinguishes timeout from actual on-chain failures:
    /// - Timeout: tx was sent but confirmation didn't arrive in time
    /// - On-chain failure: tx was rejected by the network (instruction error, etc.)
    pub fn is_confirmation_timeout(&self) -> bool {
        matches!(self, TradingError::TransactionFailed(msg) if msg.contains("Confirmation timeout"))
    }
}
