use serde::{Deserialize, Serialize};
use thiserror::Error;
use utoipa::ToSchema;
use uuid::Uuid;

pub type Result<T> = std::result::Result<T, AppError>;

#[derive(Error, Debug)]
pub enum AppError {
    // db errors
    #[error("Database connection failed")]
    DatabaseConnection(#[from] sqlx::Error),

    #[error("Database migration failed: {0}")]
    DatabaseMigration(String),

    // Authentication errors
    #[error("Authentication failed: {0}")]
    Unauthorized(String),

    #[error("Invalid credentials")]
    InvalidCredentials,

    #[error("Token expired")]
    TokenExpired,

    #[error("Invalid token")]
    InvalidToken,

    // User/Resource errors
    #[error("Resource not found: {0}")]
    NotFound(String),

    #[error("User not found: {0}")]
    UserNotFound(String),

    #[error("Validation failed: {0}")]
    Validation(String),

    #[error("Bad request: {0}")]
    BadRequest(String),

    #[error("Conflict: {0}")]
    Conflict(String),

    #[error("Quote expired")]
    QuoteExpired,

    #[error("Locked: {0}")]
    Locked(String),

    #[error("Forbidden: {0}")]
    Forbidden(String),

    #[error("Payment required: {0}")]
    PaymentRequired(String),

    #[error("Too many requests: {0}")]
    TooManyRequests(String),

    #[error("Unsupported token: {reason}")]
    UnsupportedToken { reason: String },

    #[error("Pool unavailable: {class}")]
    PoolUnavailable { class: String },

    #[error("Token policy bootstrapping: {mint}")]
    TokenPolicyBootstrapping { mint: String },

    #[error("Trade queue overloaded: {message}")]
    TradeQueueOverloaded {
        message: String,
        retry_after_secs: u64,
    },

    // Cache errors
    #[error("Cache error: {0}")]
    Cache(String),

    #[error("Redis connection failed")]
    Redis(#[from] redis::RedisError),

    // External service errors
    #[error("External service timeout")]
    ServiceTimeout,

    #[error("External service unavailable: {0}")]
    ServiceUnavailable(String),

    #[error("Chart source unavailable: {class}")]
    ChartSourceUnavailable { class: String },

    #[error("Trading protection unavailable: {0}")]
    TradingProtectionUnavailable(String),

    // Generic errors
    #[error("Internal server error: {0}")]
    Internal(String),

    #[error("Configuration error: {0}")]
    Configuration(String),
}

impl AppError {
    /// ClickHouse HTTP failures embed `clickhouse_failure_class=...` in the message (see `clickhouse.rs`).
    fn is_clickhouse_transport_error(&self) -> bool {
        matches!(self, AppError::ServiceUnavailable(msg) if msg.contains("clickhouse_failure_class"))
    }

    pub fn http_status(&self) -> u16 {
        match self {
            AppError::Unauthorized(_)
            | AppError::InvalidCredentials
            | AppError::TokenExpired
            | AppError::InvalidToken => 401,
            AppError::PaymentRequired(_) => 402,
            AppError::Forbidden(_) => 403,
            AppError::Conflict(_) | AppError::QuoteExpired => 409,
            AppError::Locked(_) => 423,
            AppError::TooManyRequests(_) | AppError::TradeQueueOverloaded { .. } => 429,
            AppError::UnsupportedToken { .. } => 400,
            AppError::PoolUnavailable { .. } => 503,
            AppError::TokenPolicyBootstrapping { .. } => 503,
            AppError::NotFound(_) | AppError::UserNotFound(_) => 404,
            AppError::Validation(_) | AppError::BadRequest(_) => 400,
            AppError::ServiceTimeout => 408,
            AppError::ServiceUnavailable(_)
            | AppError::ChartSourceUnavailable { .. }
            | AppError::TradingProtectionUnavailable(_) => 503,
            _ => 500,
        }
    }

    pub fn error_code(&self) -> &'static str {
        match self {
            AppError::DatabaseConnection(_) => "DATABASE_CONNECTION",
            AppError::DatabaseMigration(_) => "DATABASE_MIGRATION",
            AppError::Unauthorized(_) => "UNAUTHORIZED",
            AppError::InvalidCredentials => "INVALID_CREDENTIALS",
            AppError::TokenExpired => "TOKEN_EXPIRED",
            AppError::InvalidToken => "INVALID_TOKEN",
            AppError::Forbidden(_) => "FORBIDDEN",
            AppError::PaymentRequired(_) => "PAYMENT_REQUIRED",
            AppError::NotFound(_) => "NOT_FOUND",
            AppError::UserNotFound(_) => "USER_NOT_FOUND",
            AppError::Validation(_) => "VALIDATION_ERROR",
            AppError::BadRequest(_) => "BAD_REQUEST",
            AppError::Conflict(_) => "CONFLICT",
            AppError::QuoteExpired => "QUOTE_EXPIRED",
            AppError::Locked(_) => "LOCKED",
            AppError::TooManyRequests(_) => "TOO_MANY_REQUESTS",
            AppError::UnsupportedToken { .. } => "UNSUPPORTED_TOKEN",
            AppError::PoolUnavailable { .. } => "POOL_UNAVAILABLE",
            AppError::TokenPolicyBootstrapping { .. } => "TOKEN_POLICY_BOOTSTRAPPING",
            AppError::TradeQueueOverloaded { .. } => "TRADE_QUEUE_OVERLOADED",
            AppError::Cache(_) => "CACHE_ERROR",
            AppError::Redis(_) => "REDIS_ERROR",
            AppError::ServiceTimeout => "SERVICE_TIMEOUT",
            AppError::ServiceUnavailable(msg) => {
                if msg.contains("clickhouse_failure_class") {
                    "CLICKHOUSE_UNAVAILABLE"
                } else {
                    "SERVICE_UNAVAILABLE"
                }
            }
            AppError::ChartSourceUnavailable { .. } => "CHART_SOURCE_UNAVAILABLE",
            AppError::TradingProtectionUnavailable(_) => "TRADING_PROTECTION_UNAVAILABLE",
            AppError::Internal(_) => "INTERNAL_ERROR",
            AppError::Configuration(_) => "CONFIGURATION_ERROR",
        }
    }

    pub fn retry_after_seconds(&self) -> Option<u64> {
        match self {
            AppError::TradeQueueOverloaded {
                retry_after_secs, ..
            } => Some(*retry_after_secs),
            _ => None,
        }
    }

    /// Return a safe client-facing message.
    ///
    /// For server-side failures (5xx), hide internal details while preserving
    /// diagnostic detail in logs and error codes.
    pub fn public_message(&self) -> String {
        if let AppError::ChartSourceUnavailable { class } = self {
            return format!("Chart source unavailable: {class}");
        }

        if let AppError::TokenPolicyBootstrapping { mint } = self {
            return format!("Token policy is being prepared for {mint}");
        }

        if let AppError::PoolUnavailable { class } = self {
            return format!("Pool unavailable: {class}");
        }

        if self.is_clickhouse_transport_error() {
            return "ClickHouse request failed. Check CLICKHOUSE_HTTP_URL, network reachability, and credentials."
                .to_string();
        }

        match self.http_status() {
            500 => "Internal server error".to_string(),
            503 => "Service temporarily unavailable".to_string(),
            status if (500..600).contains(&status) => "Server error".to_string(),
            _ => self.to_string(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ErrorResponse {
    pub error: String,
    pub code: String,
    pub message: String,
    pub correlation_id: Option<Uuid>,
    pub timestamp: chrono::DateTime<chrono::Utc>,
}

impl ErrorResponse {
    pub fn new(error: &AppError, correlation_id: Option<Uuid>) -> Self {
        Self {
            error: error.error_code().to_string(),
            code: error.error_code().to_string(),
            message: error.public_message(),
            correlation_id,
            timestamp: chrono::Utc::now(),
        }
    }

    pub fn with_correlation_id(error: &AppError, correlation_id: Uuid) -> Self {
        Self::new(error, Some(correlation_id))
    }
}

// Helper trait for adding context to errors
pub trait ErrorContext<T> {
    fn with_context(self, context: &str) -> Result<T>;
}

impl<T, E> ErrorContext<T> for std::result::Result<T, E>
where
    E: Into<AppError>,
{
    fn with_context(self, context: &str) -> Result<T> {
        self.map_err(|e| {
            let base_error = e.into();
            match base_error {
                AppError::Internal(_) => AppError::Internal(format!("{context}: {base_error}")),
                _ => base_error,
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_message_sanitizes_5xx_details() {
        let err = AppError::Internal("sensitive stack context".to_string());
        assert_eq!(err.public_message(), "Internal server error");
    }

    #[test]
    fn public_message_keeps_4xx_details() {
        let err = AppError::BadRequest("invalid token mint".to_string());
        assert_eq!(err.public_message(), "Bad request: invalid token mint");
    }

    #[test]
    fn chart_source_unavailable_keeps_typed_class_in_public_message() {
        let err = AppError::ChartSourceUnavailable {
            class: "external_source_unavailable".to_string(),
        };
        assert_eq!(
            err.public_message(),
            "Chart source unavailable: external_source_unavailable"
        );
    }

    #[test]
    fn clickhouse_service_unavailable_exposes_safe_message_and_code() {
        let err = AppError::ServiceUnavailable(
            "clickhouse_failure_class=network_unavailable; operation=query_read; error=connection refused"
                .to_string(),
        );
        assert_eq!(err.error_code(), "CLICKHOUSE_UNAVAILABLE");
        assert!(
            err.public_message().contains("ClickHouse request failed"),
            "{}",
            err.public_message()
        );
    }

    #[test]
    fn generic_service_unavailable_stays_generic() {
        let err = AppError::ServiceUnavailable("upstream maintenance".to_string());
        assert_eq!(err.error_code(), "SERVICE_UNAVAILABLE");
        assert_eq!(err.public_message(), "Service temporarily unavailable");
    }
}
