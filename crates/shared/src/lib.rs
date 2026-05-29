pub mod auth;
pub mod config;
pub mod errors;
pub mod middleware;
pub mod observability;
pub mod pagination;
pub mod pin_types;
pub mod response;
pub mod types;

pub use config::Config;
pub use errors::{AppError, ErrorContext, ErrorResponse, Result};
pub use middleware::{
    correlation_middleware, error_response_with_context, CorrelationId, CorrelationIdExt,
    CORRELATION_ID_HEADER,
};
pub use observability::{init_observability, ObservabilityConfig, ObservabilityGuard};
pub use pagination::{
    CursorPagination, CursorType, PaginatedResponse, PaginationDirection, PaginationHelper,
    PaginationInfo, UserPaginationQuery,
};
pub use pin_types::{
    validate_pin, validate_pin_with_confirmation, PinErrorCode, PinFailureResponse,
    PinLockedResponse, PinSetupRequest, PinStatusResponse, PinSuccessResponse, PinValidationError,
    PinVerifyRequest, Platform,
};
pub use response::{ApiResponse, IntoApiResponse, ResponseMeta, API_VERSION_V1};
