use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Json},
};
use chrono::Utc;
use serde_json::json;

use crate::middleware::auth::AuthenticatedUser;
use crate::state::AppState;
use shared::{
    validate_pin_with_confirmation, AppError, PinErrorCode, PinSetupRequest, PinStatusResponse,
    PinSuccessResponse, PinVerifyRequest, Platform, Result,
};

/// Maximum failed PIN attempts before lockout
const MAX_PIN_ATTEMPTS: i32 = 3;

// ============================================================================
// Header Extraction Helpers
// ============================================================================

/// Extract device ID from X-Device-Id header
fn extract_device_id(headers: &HeaderMap) -> Result<String> {
    headers
        .get("X-Device-Id")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
        .ok_or_else(|| {
            AppError::Validation("X-Device-Id header is required for PIN operations".to_string())
        })
}

/// Extract and validate platform from X-Platform header
fn extract_platform(headers: &HeaderMap) -> Result<Platform> {
    let platform_str = headers
        .get("X-Platform")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| {
            AppError::Validation("X-Platform header is required for PIN operations".to_string())
        })?;

    Platform::from_header(platform_str).ok_or_else(|| {
        AppError::Validation(format!(
            "Invalid X-Platform value: {platform_str}. Must be 'ios' or 'android'"
        ))
    })
}

/// Validate that platform is mobile (ios or android)
fn require_mobile_platform(headers: &HeaderMap) -> Result<(String, Platform)> {
    let device_id = extract_device_id(headers)?;
    let platform = extract_platform(headers)?;

    if !platform.is_mobile() {
        return Err(AppError::Validation(
            "PIN is only available on mobile platforms (ios, android)".to_string(),
        ));
    }

    Ok((device_id, platform))
}

// ============================================================================
// PIN Status Endpoint
// ============================================================================

/// Get PIN status for current device
///
/// Returns whether a PIN is set, if the device is locked, and verification history.
#[utoipa::path(
    get,
    path = "/api/v1/pin/status",
    responses(
        (status = 200, description = "PIN status retrieved", body = PinStatusResponse),
        (status = 400, description = "Invalid request - missing headers"),
        (status = 401, description = "Unauthorized")
    ),
    security(("bearer_auth" = [])),
    tag = "PIN"
)]
pub async fn get_pin_status(
    State(state): State<AppState>,
    user: AuthenticatedUser,
    headers: HeaderMap,
) -> Result<Json<PinStatusResponse>> {
    let (device_id, _platform) = require_mobile_platform(&headers)?;

    let status = state
        .device_pin_store
        .get_pin_status(user.user_id, &device_id)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to get PIN status: {e}")))?;

    Ok(Json(PinStatusResponse {
        has_pin: status.has_pin,
        is_locked: status.is_locked,
        failed_attempts: status.failed_attempts,
        last_verified_at: status.last_verified_at,
    }))
}

// ============================================================================
// PIN Setup Endpoint
// ============================================================================

/// Set up a new PIN for the current device
///
/// Creates a PIN for first-time mobile device setup, or re-creates after forgot.
#[utoipa::path(
    post,
    path = "/api/v1/pin/setup",
    request_body = PinSetupRequest,
    responses(
        (status = 201, description = "PIN created successfully", body = PinSuccessResponse),
        (status = 400, description = "Invalid PIN format or mismatch"),
        (status = 409, description = "PIN already exists for this device"),
        (status = 401, description = "Unauthorized")
    ),
    security(("bearer_auth" = [])),
    tag = "PIN"
)]
pub async fn setup_pin(
    State(state): State<AppState>,
    user: AuthenticatedUser,
    headers: HeaderMap,
    Json(request): Json<PinSetupRequest>,
) -> Result<impl IntoResponse> {
    let (device_id, _platform) = require_mobile_platform(&headers)?;

    // Validate PIN format and confirmation
    validate_pin_with_confirmation(&request.pin, &request.confirm_pin)
        .map_err(|e| AppError::Validation(e.to_string()))?;

    // Check current status - has_pin will be false if forgotten or no PIN exists
    let status = state
        .device_pin_store
        .get_pin_status(user.user_id, &device_id)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to check PIN status: {e}")))?;

    // If PIN exists and is active (not forgotten), reject
    if status.has_pin {
        return Err(AppError::Conflict(
            "PIN already exists for this device. Use /pin/change to update.".to_string(),
        ));
    }

    // Create or reset PIN (handles both new and forgotten states)
    state
        .device_pin_store
        .setup_or_reset_pin(user.user_id, &device_id, &request.pin)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to create PIN: {e}")))?;

    tracing::info!(
        user_id = %user.user_id,
        device_id = %device_id,
        "PIN created for device"
    );

    Ok((
        StatusCode::CREATED,
        Json(PinSuccessResponse {
            success: true,
            message: "PIN created successfully".to_string(),
            verified_at: None,
        }),
    ))
}

// ============================================================================
// PIN Verify Endpoint
// ============================================================================

/// Verify PIN on app launch
///
/// Validates the PIN and returns success or failure with remaining attempts.
#[utoipa::path(
    post,
    path = "/api/v1/pin/verify",
    request_body = PinVerifyRequest,
    responses(
        (status = 200, description = "PIN verified successfully", body = PinSuccessResponse),
        (status = 401, description = "Invalid PIN"),
        (status = 404, description = "No PIN set for this device"),
        (status = 423, description = "Device locked due to too many failed attempts")
    ),
    security(("bearer_auth" = [])),
    tag = "PIN"
)]
pub async fn verify_pin(
    State(state): State<AppState>,
    user: AuthenticatedUser,
    headers: HeaderMap,
    Json(request): Json<PinVerifyRequest>,
) -> Result<impl IntoResponse> {
    let (device_id, _platform) = require_mobile_platform(&headers)?;

    // Check if PIN exists
    let status = state
        .device_pin_store
        .get_pin_status(user.user_id, &device_id)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to check PIN status: {e}")))?;

    if !status.has_pin {
        return Ok((
            StatusCode::NOT_FOUND,
            Json(json!({
                "success": false,
                "error": PinErrorCode::PinNotSet.as_str(),
                "message": "No PIN set for this device"
            })),
        ));
    }

    // Check if locked
    if status.is_locked {
        return Ok((
            StatusCode::LOCKED,
            Json(json!({
                "success": false,
                "error": PinErrorCode::DeviceLocked.as_str(),
                "message": "Device locked due to too many failed attempts. Use forgot PIN to reset.",
                "reset_required": true
            })),
        ));
    }

    // Verify PIN
    let (is_valid, remaining_attempts) = state
        .device_pin_store
        .verify_and_update(user.user_id, &device_id, &request.pin, MAX_PIN_ATTEMPTS)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to verify PIN: {e}")))?;

    if is_valid {
        tracing::info!(
            user_id = %user.user_id,
            device_id = %device_id,
            "PIN verified successfully"
        );

        Ok((
            StatusCode::OK,
            Json(json!({
                "success": true,
                "message": "PIN verified successfully",
                "verified_at": Utc::now()
            })),
        ))
    } else if remaining_attempts > 0 {
        tracing::warn!(
            user_id = %user.user_id,
            device_id = %device_id,
            remaining_attempts = remaining_attempts,
            "Invalid PIN attempt"
        );

        Ok((
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "success": false,
                "error": PinErrorCode::InvalidPin.as_str(),
                "remaining_attempts": remaining_attempts,
                "message": format!("Invalid PIN. {} attempts remaining.", remaining_attempts)
            })),
        ))
    } else {
        tracing::warn!(
            user_id = %user.user_id,
            device_id = %device_id,
            "Device locked after too many failed PIN attempts"
        );

        Ok((
            StatusCode::LOCKED,
            Json(json!({
                "success": false,
                "error": PinErrorCode::DeviceLocked.as_str(),
                "message": "Device locked due to too many failed attempts. Use forgot PIN to reset.",
                "reset_required": true
            })),
        ))
    }
}

// ============================================================================
// Forgot PIN Endpoint
// ============================================================================

/// Mark PIN as forgotten for current device
///
/// After calling this, get_pin_status will return has_pin=false.
/// User must log out, re-authenticate, and set up a new PIN.
#[utoipa::path(
    post,
    path = "/api/v1/pin/forgot",
    responses(
        (status = 200, description = "PIN marked as forgotten", body = PinSuccessResponse),
        (status = 400, description = "Invalid request - missing headers"),
        (status = 401, description = "Unauthorized"),
        (status = 404, description = "No PIN set for this device")
    ),
    security(("bearer_auth" = [])),
    tag = "PIN"
)]
pub async fn forgot_pin(
    State(state): State<AppState>,
    user: AuthenticatedUser,
    headers: HeaderMap,
) -> Result<impl IntoResponse> {
    let (device_id, _platform) = require_mobile_platform(&headers)?;

    // Mark PIN as forgotten (works even if locked)
    let marked = state
        .device_pin_store
        .mark_forgotten(user.user_id, &device_id)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to mark PIN as forgotten: {e}")))?;

    if !marked {
        return Ok((
            StatusCode::NOT_FOUND,
            Json(json!({
                "success": false,
                "error": PinErrorCode::PinNotSet.as_str(),
                "message": "No PIN set for this device"
            })),
        ));
    }

    tracing::info!(
        user_id = %user.user_id,
        device_id = %device_id,
        "PIN marked as forgotten"
    );

    Ok((
        StatusCode::OK,
        Json(json!({
            "success": true,
            "message": "PIN marked as forgotten. Please log out and set up a new PIN after re-authentication."
        })),
    ))
}
