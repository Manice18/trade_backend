//! Middleware to inject correlation IDs into error responses

use axum::{extract::Request, middleware::Next, response::Response};
use shared::{CorrelationIdExt, CORRELATION_ID_HEADER};

/// Middleware that ensures error responses include request correlation IDs
pub async fn error_correlation_middleware(request: Request, next: Next) -> Response {
    // Get correlation ID from request
    let correlation_id = request.correlation_id();

    // Run next middleware/handler
    let mut response = next.run(request).await;

    // If response is an error and missing correlation header, add it
    if (response.status().is_client_error() || response.status().is_server_error())
        && !response.headers().contains_key(CORRELATION_ID_HEADER)
    {
        response.headers_mut().insert(
            CORRELATION_ID_HEADER,
            correlation_id.inner().to_string().parse().unwrap(),
        );
    }

    response
}
