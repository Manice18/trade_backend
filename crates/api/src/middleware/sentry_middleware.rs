//! Sentry middleware for automatic error capture
//!
//! Automatically captures 5xx errors and panics with correlation IDs.

use axum::{
    extract::Request,
    http::StatusCode,
    middleware::Next,
    response::{IntoResponse, Response},
};
use futures::FutureExt;
use shared::CorrelationIdExt;
use std::panic::AssertUnwindSafe;

/// Middleware that captures 5xx errors and panics to Sentry
pub async fn sentry_capture_middleware(request: Request, next: Next) -> Response {
    // Get correlation ID from request (set by correlation_middleware)
    let correlation_id = request.correlation_id();
    let method = request.method().clone();
    let uri = request.uri().clone();

    // Configure Sentry scope with request context
    sentry::configure_scope(|scope| {
        scope.set_tag("correlation_id", correlation_id.inner().to_string());
        scope.set_tag("http.method", method.to_string());
        scope.set_tag("http.url", uri.to_string());
    });

    // Run next middleware/handler with panic capture
    let result = AssertUnwindSafe(next.run(request)).catch_unwind().await;

    match result {
        Ok(response) => {
            // Check if response is 5xx
            let status = response.status();
            if status.is_server_error() {
                sentry::capture_message(
                    &format!("HTTP 5xx error: {method} {uri} returned {status}"),
                    sentry::Level::Error,
                );
            }
            response
        }
        Err(panic_err) => {
            // Capture panic to Sentry
            let panic_msg = if let Some(s) = panic_err.downcast_ref::<String>() {
                s.clone()
            } else if let Some(s) = panic_err.downcast_ref::<&str>() {
                s.to_string()
            } else {
                "Unknown panic".to_string()
            };

            sentry::capture_message(
                &format!("Panic in request handler: {panic_msg}"),
                sentry::Level::Fatal,
            );

            tracing::error!(
                correlation_id = %correlation_id.inner(),
                method = %method,
                uri = %uri,
                panic = %panic_msg,
                "Request handler panicked"
            );

            // Return 500 error
            (StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error").into_response()
        }
    }
}
