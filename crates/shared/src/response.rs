//! Standardized API response types for versioned endpoints.
//!
//! All v1+ API endpoints should return responses wrapped in `ApiResponse<T>`
//! to ensure consistent structure across the API.

use chrono::{DateTime, Utc};
use serde::Serialize;
use utoipa::ToSchema;
use uuid::Uuid;

/// API version constant for v1 endpoints
pub const API_VERSION_V1: &str = "v1";

/// Standard response metadata included in all API responses.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ResponseMeta {
    /// API version (e.g., "v1")
    pub api_version: &'static str,
    /// Request correlation ID for tracing
    pub correlation_id: Uuid,
    /// Server timestamp when response was generated
    pub timestamp: DateTime<Utc>,
}

impl ResponseMeta {
    /// Create metadata for v1 API response
    pub fn v1(correlation_id: Uuid) -> Self {
        Self {
            api_version: API_VERSION_V1,
            correlation_id,
            timestamp: Utc::now(),
        }
    }

    /// Create metadata with custom version
    pub fn with_version(correlation_id: Uuid, version: &'static str) -> Self {
        Self {
            api_version: version,
            correlation_id,
            timestamp: Utc::now(),
        }
    }
}

/// Standard wrapper for successful API responses.
///
/// All versioned API endpoints should return this wrapper to ensure
/// consistent response structure with metadata.
///
/// # Example
///
/// ```rust
/// use shared::response::ApiResponse;
/// use uuid::Uuid;
///
/// #[derive(serde::Serialize)]
/// struct UserData {
///     id: i64,
///     username: String,
/// }
///
/// let user = UserData { id: 1, username: "alice".to_string() };
/// let response = ApiResponse::new(user, Uuid::new_v4());
/// ```
#[derive(Debug, Serialize, ToSchema)]
pub struct ApiResponse<T: Serialize> {
    /// Response payload
    pub data: T,
    /// Response metadata
    pub meta: ResponseMeta,
}

impl<T: Serialize> ApiResponse<T> {
    /// Create a new v1 API response with the given data and correlation ID
    pub fn new(data: T, correlation_id: Uuid) -> Self {
        Self {
            data,
            meta: ResponseMeta::v1(correlation_id),
        }
    }

    /// Create an API response with a custom version
    pub fn with_version(data: T, correlation_id: Uuid, version: &'static str) -> Self {
        Self {
            data,
            meta: ResponseMeta::with_version(correlation_id, version),
        }
    }
}

/// Helper trait for converting data into ApiResponse
pub trait IntoApiResponse<T: Serialize> {
    /// Wrap self in an ApiResponse with the given correlation ID
    fn into_api_response(self, correlation_id: Uuid) -> ApiResponse<T>;
}

impl<T: Serialize> IntoApiResponse<T> for T {
    fn into_api_response(self, correlation_id: Uuid) -> ApiResponse<T> {
        ApiResponse::new(self, correlation_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Serialize, PartialEq)]
    struct TestData {
        value: String,
    }

    #[test]
    fn test_api_response_new() {
        let correlation_id = Uuid::new_v4();
        let data = TestData {
            value: "test".to_string(),
        };
        let response = ApiResponse::new(data, correlation_id);

        assert_eq!(response.data.value, "test");
        assert_eq!(response.meta.api_version, "v1");
        assert_eq!(response.meta.correlation_id, correlation_id);
    }

    #[test]
    fn test_api_response_with_version() {
        let correlation_id = Uuid::new_v4();
        let data = TestData {
            value: "test".to_string(),
        };
        let response = ApiResponse::with_version(data, correlation_id, "v2");

        assert_eq!(response.meta.api_version, "v2");
    }

    #[test]
    fn test_into_api_response_trait() {
        let correlation_id = Uuid::new_v4();
        let data = TestData {
            value: "test".to_string(),
        };
        let response = data.into_api_response(correlation_id);

        assert_eq!(response.data.value, "test");
        assert_eq!(response.meta.api_version, "v1");
    }
}
