//! MoonPay integration handlers.
//!
//! Provides endpoints for:
//! - URL signing for secure widget integration
//! - Transaction status retrieval
//! - Webhook handling

use axum::{
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::Json,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::time::Duration;
use tracing::{info, warn};
use uuid::Uuid;

const WEBHOOK_REPLAY_TTL_SECS: u64 = 86_400;
use crate::middleware::AuthenticatedUser;
use crate::services::moonpay::{
    MoonPayError, SignUrlRequest, SignedUrlResponse, TransactionStatus, WebhookPayload,
};
use crate::state::AppState;
use shared::{AppError, CorrelationId, Result};

/// Sign a MoonPay widget URL
///
/// Generates an HMAC-SHA256 signature for the provided URL and returns
/// the complete signed URL ready for use in the MoonPay widget.
///
/// Security:
/// - Validates URL points to legitimate MoonPay domain
/// - Verifies apiKey matches server configuration
/// - Ensures wallet address matches authenticated user
/// - Injects externalCustomerId for transaction tracking
#[utoipa::path(
    post,
    path = "/api/v1/moonpay/sign-url",
    request_body = SignUrlRequest,
    responses(
        (status = 200, description = "URL signed successfully", body = SignedUrlResponse),
        (status = 400, description = "Invalid URL or parameters"),
        (status = 401, description = "Unauthorized"),
        (status = 503, description = "MoonPay not configured")
    ),
    tag = "MoonPay",
    security(("bearer_auth" = []))
)]
pub async fn sign_url(
    user: AuthenticatedUser,
    State(state): State<AppState>,
    Json(request): Json<SignUrlRequest>,
) -> Result<Json<SignedUrlResponse>> {
    info!(
        user_id = %user.user_id,
        wallet = %user.wallet_address,
        "Signing MoonPay URL"
    );

    let client = state
        .moonpay_client
        .as_ref()
        .ok_or_else(|| AppError::ServiceUnavailable("MoonPay not configured".into()))?;

    client
        .sign_url(&request.url, &user)
        .map(Json)
        .map_err(|e| match e {
            MoonPayError::InvalidUrl(msg) => AppError::BadRequest(msg),
            MoonPayError::Configuration(msg) => AppError::ServiceUnavailable(msg),
            MoonPayError::Forbidden(msg) => AppError::Forbidden(msg),
            _ => AppError::Internal(e.to_string()),
        })
}

/// Get MoonPay transaction status
///
/// Retrieves the current status of a MoonPay transaction.
/// Only returns data if the transaction belongs to the authenticated user.
#[utoipa::path(
    get,
    path = "/api/v1/moonpay/transaction/{transaction_id}",
    params(
        ("transaction_id" = String, Path, description = "MoonPay transaction ID")
    ),
    responses(
        (status = 200, description = "Transaction found", body = TransactionStatus),
        (status = 403, description = "Transaction does not belong to user"),
        (status = 404, description = "Transaction not found"),
        (status = 503, description = "MoonPay not configured")
    ),
    tag = "MoonPay",
    security(("bearer_auth" = []))
)]
pub async fn get_transaction(
    user: AuthenticatedUser,
    State(state): State<AppState>,
    Path(transaction_id): Path<String>,
) -> Result<Json<TransactionStatus>> {
    info!(
        user_id = %user.user_id,
        transaction_id = %transaction_id,
        "Fetching MoonPay transaction"
    );

    let client = state
        .moonpay_client
        .as_ref()
        .ok_or_else(|| AppError::ServiceUnavailable("MoonPay not configured".into()))?;

    client
        .get_transaction(&transaction_id, &user.user_id.to_string())
        .await
        .map(Json)
        .map_err(|e| match e {
            MoonPayError::NotFound(_) => {
                AppError::NotFound(format!("Transaction {transaction_id} not found"))
            }
            MoonPayError::Forbidden(msg) => AppError::Forbidden(msg),
            MoonPayError::ApiError { status, message } if status >= 500 => {
                AppError::ServiceUnavailable(message)
            }
            MoonPayError::Network(msg) => AppError::ServiceUnavailable(msg),
            _ => AppError::Internal(e.to_string()),
        })
}

/// Handle MoonPay webhook
///
/// Receives webhook notifications from MoonPay about transaction events.
/// Verifies the webhook signature before processing.
///
/// Note: This endpoint should be allowlisted from rate limiting.
#[utoipa::path(
    post,
    path = "/api/v1/moonpay/webhook",
    request_body(content = inline(WebhookPayload), content_type = "application/json"),
    responses(
        (status = 200, description = "Webhook processed"),
        (status = 400, description = "Invalid payload"),
        (status = 401, description = "Invalid signature"),
        (status = 503, description = "Webhook not configured")
    ),
    tag = "MoonPay"
)]
pub async fn handle_webhook(
    State(state): State<AppState>,
    headers: HeaderMap,
    correlation_id: Option<axum::Extension<CorrelationId>>,
    body: Bytes,
) -> std::result::Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<serde_json::Value>)>
{
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(Uuid::new_v4);
    let client = state.moonpay_client.as_ref().ok_or_else(|| {
        warn!(
            correlation_id = %correlation_id,
            "MoonPay webhook received but client not configured"
        );
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "error": "MoonPay not configured",
                "correlation_id": correlation_id
            })),
        )
    })?;

    // Prefer MoonPay's v2 signature header: "Moonpay-Signature-V2: t=<unix>,s=<sig>"
    let signature_v2 = headers
        .get("Moonpay-Signature-V2")
        .or_else(|| headers.get("moonpay-signature-v2"))
        .and_then(|v| v.to_str().ok());

    let signature_legacy = headers
        .get("x-moonpay-signature")
        .or_else(|| headers.get("moonpay-signature"))
        .and_then(|v| v.to_str().ok());

    let signature = signature_v2.or(signature_legacy).ok_or_else(|| {
        warn!(
            correlation_id = %correlation_id,
            "MoonPay webhook missing signature header"
        );
        (
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "error": "Missing signature",
                "correlation_id": correlation_id
            })),
        )
    })?;

    // Verify signature
    match client.verify_webhook_signature_v2(&body, signature) {
        Ok(true) => {}
        Ok(false) => {
            warn!(
                correlation_id = %correlation_id,
                "MoonPay webhook signature mismatch"
            );
            return Err((
                StatusCode::UNAUTHORIZED,
                Json(json!({
                    "error": "Invalid signature",
                    "correlation_id": correlation_id
                })),
            ));
        }
        Err(MoonPayError::WebhookNotConfigured) => {
            warn!(
                correlation_id = %correlation_id,
                "MoonPay webhook secret not configured"
            );
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({
                    "error": "Webhook not configured",
                    "correlation_id": correlation_id
                })),
            ));
        }
        Err(e) => {
            warn!(
                correlation_id = %correlation_id,
                error = %e,
                "Webhook signature verification failed"
            );
            return Err((
                StatusCode::UNAUTHORIZED,
                Json(json!({
                    "error": "Signature verification failed",
                    "correlation_id": correlation_id
                })),
            ));
        }
    }

    // Parse payload
    let payload: WebhookPayload = serde_json::from_slice(&body).map_err(|e| {
        warn!(
            correlation_id = %correlation_id,
            error = %e,
            "Invalid MoonPay webhook payload"
        );
        (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "Invalid payload",
                "correlation_id": correlation_id
            })),
        )
    })?;

    let replay_id = extract_moonpay_event_id(&payload).unwrap_or_else(|| sha256_hex(&body));
    let replay_key = format!("moonpay_webhook:{replay_id}");

    if let Some(cache_client) = &state.cache_client {
        match cache_client
            .set_nx(
                &replay_key,
                "1",
                Duration::from_secs(WEBHOOK_REPLAY_TTL_SECS),
            )
            .await
        {
            Ok(true) => {}
            Ok(false) => {
                info!(
                    correlation_id = %correlation_id,
                    replay_id = %replay_id,
                    event_type = %payload.event_type,
                    "Duplicate MoonPay webhook ignored"
                );
                return Ok((
                    StatusCode::OK,
                    Json(json!({
                        "status": "duplicate",
                        "correlation_id": correlation_id
                    })),
                ));
            }
            Err(e) => {
                warn!(
                    correlation_id = %correlation_id,
                    replay_id = %replay_id,
                    error = %e,
                    "MoonPay webhook replay protection failed; proceeding"
                );
            }
        }
    } else {
        tracing::debug!(
            correlation_id = %correlation_id,
            replay_id = %replay_id,
            "Cache client unavailable; skipping MoonPay webhook replay protection"
        );
    }

    info!(
        correlation_id = %correlation_id,
        event_type = %payload.event_type,
        "MoonPay webhook processed successfully"
    );

    // Future: Process specific event types here (transaction.completed, etc.)
    // For now, just acknowledge receipt

    Ok((
        StatusCode::OK,
        Json(json!({
            "status": "processed",
            "correlation_id": correlation_id
        })),
    ))
}

fn extract_moonpay_event_id(payload: &WebhookPayload) -> Option<String> {
    payload
        .data
        .get("id")
        .and_then(|value| value.as_str())
        .map(str::to_string)
        .or_else(|| {
            payload
                .data
                .get("transactionId")
                .and_then(|value| value.as_str())
                .map(str::to_string)
        })
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let digest = hasher.finalize();
    let mut encoded = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(encoded, "{byte:02x}");
    }
    encoded
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_moonpay_event_id_prefers_id() {
        let payload = WebhookPayload {
            event_type: "transaction.updated".to_string(),
            data: serde_json::json!({
                "id": "txn_123",
                "transactionId": "txn_456"
            }),
        };

        let extracted = extract_moonpay_event_id(&payload);
        assert_eq!(extracted.as_deref(), Some("txn_123"));
    }

    #[test]
    fn extract_moonpay_event_id_falls_back_to_transaction_id() {
        let payload = WebhookPayload {
            event_type: "transaction.updated".to_string(),
            data: serde_json::json!({
                "transactionId": "txn_456"
            }),
        };

        let extracted = extract_moonpay_event_id(&payload);
        assert_eq!(extracted.as_deref(), Some("txn_456"));
    }
}
