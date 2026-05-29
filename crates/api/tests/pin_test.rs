mod common;

use common::{authenticate_user, TestClient};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

// ============================================================================
// Request/Response Types
// ============================================================================

#[derive(Debug, Serialize)]
struct PinSetupRequest {
    pin: String,
    confirm_pin: String,
}

#[derive(Debug, Serialize)]
struct PinVerifyRequest {
    pin: String,
}

#[derive(Debug, Deserialize)]
struct PinStatusResponse {
    has_pin: bool,
    is_locked: bool,
    failed_attempts: i32,
    #[allow(dead_code)]
    last_verified_at: Option<String>,
}

#[derive(Debug, Deserialize)]
struct PinSuccessResponse {
    success: bool,
    #[allow(dead_code)]
    message: String,
}

#[derive(Debug, Deserialize)]
struct PinErrorResponse {
    success: bool,
    #[allow(dead_code)]
    error: String,
    #[allow(dead_code)]
    message: String,
    #[serde(default)]
    remaining_attempts: Option<i32>,
    #[serde(default)]
    reset_required: Option<bool>,
}

// ============================================================================
// Helper Functions
// ============================================================================

/// Create headers for mobile requests
fn mobile_headers(device_id: &str) -> Vec<(String, String)> {
    vec![
        ("X-Device-Id".to_string(), device_id.to_string()),
        ("X-Platform".to_string(), "ios".to_string()),
    ]
}

fn headers_to_refs(headers: &[(String, String)]) -> Vec<(&str, &str)> {
    headers
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect()
}

// ============================================================================
// Tests
// ============================================================================

/// Test that PIN status returns has_pin=false for a new device
#[tokio::test]
#[ignore] // Run with: cargo test --test pin_test -- --ignored
async fn test_pin_status_no_pin() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    // Authenticate user
    let (token, user_id) = authenticate_user("pin_test_user_1")
        .await
        .expect("Failed to authenticate");

    tracing::info!(user_id = %user_id, "Authenticated user");

    let client = TestClient::new().with_auth(token);
    let device_id = format!("test-device-{}", Uuid::new_v4());
    let headers = mobile_headers(&device_id);

    let response = client
        .get_with_headers("/api/v1/pin/status", &headers_to_refs(&headers))
        .await
        .expect("Failed to get PIN status");

    assert!(
        response.status().is_success(),
        "Expected success, got {}",
        response.status()
    );

    let status: PinStatusResponse = response.json().await.expect("Failed to parse response");

    assert!(!status.has_pin, "Expected has_pin=false for new device");
    assert!(!status.is_locked, "Expected is_locked=false for new device");
    assert_eq!(status.failed_attempts, 0, "Expected 0 failed attempts");

    tracing::info!("Test passed: PIN status returns has_pin=false for new device");
}

/// Test that PIN setup requires mobile platform header
#[tokio::test]
#[ignore]
async fn test_pin_setup_requires_mobile_platform() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let (token, _) = authenticate_user("pin_test_user_2")
        .await
        .expect("Failed to authenticate");

    let client = TestClient::new().with_auth(token);

    // Try without any platform headers
    let request = PinSetupRequest {
        pin: "1234".to_string(),
        confirm_pin: "1234".to_string(),
    };

    let response = client
        .post_with_headers("/api/v1/pin/setup", &request, &[])
        .await
        .expect("Failed to make request");

    assert_eq!(
        response.status().as_u16(),
        400,
        "Expected 400 for missing headers"
    );

    tracing::info!("Test passed: PIN setup requires mobile platform headers");
}

/// Test that PIN setup requires X-Device-Id header
#[tokio::test]
#[ignore]
async fn test_pin_setup_requires_device_id() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let (token, _) = authenticate_user("pin_test_user_3")
        .await
        .expect("Failed to authenticate");

    let client = TestClient::new().with_auth(token);

    let request = PinSetupRequest {
        pin: "1234".to_string(),
        confirm_pin: "1234".to_string(),
    };

    // Only platform header, no device ID
    let headers = vec![("X-Platform", "ios")];

    let response = client
        .post_with_headers("/api/v1/pin/setup", &request, &headers)
        .await
        .expect("Failed to make request");

    assert_eq!(
        response.status().as_u16(),
        400,
        "Expected 400 for missing X-Device-Id"
    );

    tracing::info!("Test passed: PIN setup requires X-Device-Id header");
}

/// Test that PIN setup rejects desktop platform
#[tokio::test]
#[ignore]
async fn test_pin_setup_rejects_desktop() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let (token, _) = authenticate_user("pin_test_user_4")
        .await
        .expect("Failed to authenticate");

    let client = TestClient::new().with_auth(token);
    let device_id = format!("test-device-{}", Uuid::new_v4());

    let request = PinSetupRequest {
        pin: "1234".to_string(),
        confirm_pin: "1234".to_string(),
    };

    let headers = vec![
        ("X-Device-Id", device_id.as_str()),
        ("X-Platform", "web"), // Desktop platform
    ];

    let response = client
        .post_with_headers("/api/v1/pin/setup", &request, &headers)
        .await
        .expect("Failed to make request");

    assert_eq!(
        response.status().as_u16(),
        400,
        "Expected 400 for desktop platform"
    );

    tracing::info!("Test passed: PIN setup rejects desktop platform");
}

/// Test PIN validation - too short
#[tokio::test]
#[ignore]
async fn test_pin_setup_rejects_short_pin() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let (token, _) = authenticate_user("pin_test_user_5")
        .await
        .expect("Failed to authenticate");

    let client = TestClient::new().with_auth(token);
    let device_id = format!("test-device-{}", Uuid::new_v4());
    let headers = mobile_headers(&device_id);

    let request = PinSetupRequest {
        pin: "123".to_string(), // Too short (min 4)
        confirm_pin: "123".to_string(),
    };

    let response = client
        .post_with_headers("/api/v1/pin/setup", &request, &headers_to_refs(&headers))
        .await
        .expect("Failed to make request");

    assert_eq!(
        response.status().as_u16(),
        400,
        "Expected 400 for short PIN"
    );

    tracing::info!("Test passed: PIN setup rejects short PIN");
}

/// Test PIN validation - too long
#[tokio::test]
#[ignore]
async fn test_pin_setup_rejects_long_pin() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let (token, _) = authenticate_user("pin_test_user_6")
        .await
        .expect("Failed to authenticate");

    let client = TestClient::new().with_auth(token);
    let device_id = format!("test-device-{}", Uuid::new_v4());
    let headers = mobile_headers(&device_id);

    let request = PinSetupRequest {
        pin: "1234567".to_string(), // Too long (max 6)
        confirm_pin: "1234567".to_string(),
    };

    let response = client
        .post_with_headers("/api/v1/pin/setup", &request, &headers_to_refs(&headers))
        .await
        .expect("Failed to make request");

    assert_eq!(response.status().as_u16(), 400, "Expected 400 for long PIN");

    tracing::info!("Test passed: PIN setup rejects long PIN");
}

/// Test PIN validation - non-numeric
#[tokio::test]
#[ignore]
async fn test_pin_setup_rejects_non_numeric() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let (token, _) = authenticate_user("pin_test_user_7")
        .await
        .expect("Failed to authenticate");

    let client = TestClient::new().with_auth(token);
    let device_id = format!("test-device-{}", Uuid::new_v4());
    let headers = mobile_headers(&device_id);

    let request = PinSetupRequest {
        pin: "12ab".to_string(), // Contains letters
        confirm_pin: "12ab".to_string(),
    };

    let response = client
        .post_with_headers("/api/v1/pin/setup", &request, &headers_to_refs(&headers))
        .await
        .expect("Failed to make request");

    assert_eq!(
        response.status().as_u16(),
        400,
        "Expected 400 for non-numeric PIN"
    );

    tracing::info!("Test passed: PIN setup rejects non-numeric PIN");
}

/// Test PIN validation - mismatch
#[tokio::test]
#[ignore]
async fn test_pin_setup_rejects_mismatch() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let (token, _) = authenticate_user("pin_test_user_8")
        .await
        .expect("Failed to authenticate");

    let client = TestClient::new().with_auth(token);
    let device_id = format!("test-device-{}", Uuid::new_v4());
    let headers = mobile_headers(&device_id);

    let request = PinSetupRequest {
        pin: "1234".to_string(),
        confirm_pin: "5678".to_string(), // Doesn't match
    };

    let response = client
        .post_with_headers("/api/v1/pin/setup", &request, &headers_to_refs(&headers))
        .await
        .expect("Failed to make request");

    assert_eq!(
        response.status().as_u16(),
        400,
        "Expected 400 for mismatched PINs"
    );

    tracing::info!("Test passed: PIN setup rejects mismatched PINs");
}

/// Test full PIN lifecycle: setup -> verify -> change
#[tokio::test]
#[ignore]
async fn test_pin_full_lifecycle() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let (token, user_id) = authenticate_user("pin_lifecycle_user")
        .await
        .expect("Failed to authenticate");

    tracing::info!(user_id = %user_id, "Starting PIN lifecycle test");

    let client = TestClient::new().with_auth(token);
    let device_id = format!("lifecycle-device-{}", Uuid::new_v4());
    let headers = mobile_headers(&device_id);

    // Step 1: Check initial status (no PIN)
    tracing::info!("Step 1: Checking initial status");
    let response = client
        .get_with_headers("/api/v1/pin/status", &headers_to_refs(&headers))
        .await
        .expect("Failed to get status");

    assert!(response.status().is_success());
    let status: PinStatusResponse = response.json().await.expect("Failed to parse");
    assert!(!status.has_pin, "Should not have PIN initially");

    // Step 2: Setup PIN
    tracing::info!("Step 2: Setting up PIN");
    let setup_request = PinSetupRequest {
        pin: "1234".to_string(),
        confirm_pin: "1234".to_string(),
    };

    let response = client
        .post_with_headers(
            "/api/v1/pin/setup",
            &setup_request,
            &headers_to_refs(&headers),
        )
        .await
        .expect("Failed to setup PIN");

    assert_eq!(
        response.status().as_u16(),
        201,
        "Expected 201 Created for PIN setup"
    );
    let success: PinSuccessResponse = response.json().await.expect("Failed to parse");
    assert!(success.success, "Expected success=true");

    // Step 3: Check status (has PIN)
    tracing::info!("Step 3: Verifying PIN was set");
    let response = client
        .get_with_headers("/api/v1/pin/status", &headers_to_refs(&headers))
        .await
        .expect("Failed to get status");

    assert!(response.status().is_success());
    let status: PinStatusResponse = response.json().await.expect("Failed to parse");
    assert!(status.has_pin, "Should have PIN after setup");

    // Step 4: Verify PIN (correct)
    tracing::info!("Step 4: Verifying correct PIN");
    let verify_request = PinVerifyRequest {
        pin: "1234".to_string(),
    };

    let response = client
        .post_with_headers(
            "/api/v1/pin/verify",
            &verify_request,
            &headers_to_refs(&headers),
        )
        .await
        .expect("Failed to verify PIN");

    assert!(
        response.status().is_success(),
        "Expected success for correct PIN"
    );

    // Step 5: Verify PIN (incorrect)
    tracing::info!("Step 5: Verifying incorrect PIN fails");
    let verify_request = PinVerifyRequest {
        pin: "9999".to_string(),
    };

    let response = client
        .post_with_headers(
            "/api/v1/pin/verify",
            &verify_request,
            &headers_to_refs(&headers),
        )
        .await
        .expect("Failed to verify PIN");

    assert_eq!(
        response.status().as_u16(),
        401,
        "Expected 401 for incorrect PIN"
    );

    let error: PinErrorResponse = response.json().await.expect("Failed to parse");
    assert!(!error.success, "Expected success=false");
    assert!(
        error.remaining_attempts.is_some(),
        "Should have remaining_attempts"
    );

    tracing::info!("Test passed: PIN full lifecycle completed successfully");
}

/// Test PIN lockout after 3 failed attempts
#[tokio::test]
#[ignore]
async fn test_pin_lockout() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let (token, user_id) = authenticate_user("pin_lockout_user")
        .await
        .expect("Failed to authenticate");

    tracing::info!(user_id = %user_id, "Starting PIN lockout test");

    let client = TestClient::new().with_auth(token);
    let device_id = format!("lockout-device-{}", Uuid::new_v4());
    let headers = mobile_headers(&device_id);

    // Setup PIN
    let setup_request = PinSetupRequest {
        pin: "1234".to_string(),
        confirm_pin: "1234".to_string(),
    };

    let response = client
        .post_with_headers(
            "/api/v1/pin/setup",
            &setup_request,
            &headers_to_refs(&headers),
        )
        .await
        .expect("Failed to setup PIN");

    assert_eq!(response.status().as_u16(), 201);

    // Fail 3 times
    for i in 1..=3 {
        tracing::info!("Attempt {} with wrong PIN", i);
        let verify_request = PinVerifyRequest {
            pin: "9999".to_string(),
        };

        let response = client
            .post_with_headers(
                "/api/v1/pin/verify",
                &verify_request,
                &headers_to_refs(&headers),
            )
            .await
            .expect("Failed to verify PIN");

        if i < 3 {
            assert_eq!(
                response.status().as_u16(),
                401,
                "Expected 401 on attempt {i}",
            );
            let error: PinErrorResponse = response.json().await.expect("Failed to parse");
            assert_eq!(
                error.remaining_attempts,
                Some(3 - i),
                "Wrong remaining attempts"
            );
        } else {
            // Third failure should lock
            assert_eq!(
                response.status().as_u16(),
                423,
                "Expected 423 Locked after 3 attempts"
            );
            let error: PinErrorResponse = response.json().await.expect("Failed to parse");
            assert!(
                error.reset_required.unwrap_or(false),
                "Should require reset"
            );
        }
    }

    // Verify device is now locked
    let response = client
        .get_with_headers("/api/v1/pin/status", &headers_to_refs(&headers))
        .await
        .expect("Failed to get status");

    let status: PinStatusResponse = response.json().await.expect("Failed to parse");
    assert!(status.is_locked, "Device should be locked");
    assert_eq!(status.failed_attempts, 3, "Should have 3 failed attempts");

    // Even correct PIN should fail when locked
    let verify_request = PinVerifyRequest {
        pin: "1234".to_string(),
    };

    let response = client
        .post_with_headers(
            "/api/v1/pin/verify",
            &verify_request,
            &headers_to_refs(&headers),
        )
        .await
        .expect("Failed to verify PIN");

    assert_eq!(
        response.status().as_u16(),
        423,
        "Expected 423 for locked device even with correct PIN"
    );

    tracing::info!("Test passed: PIN lockout works correctly");
}

/// Test PIN setup conflict (409) when PIN already exists
#[tokio::test]
#[ignore]
async fn test_pin_setup_conflict() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let (token, _) = authenticate_user("pin_conflict_user")
        .await
        .expect("Failed to authenticate");

    let client = TestClient::new().with_auth(token);
    let device_id = format!("conflict-device-{}", Uuid::new_v4());
    let headers = mobile_headers(&device_id);

    // Setup PIN first time
    let setup_request = PinSetupRequest {
        pin: "1234".to_string(),
        confirm_pin: "1234".to_string(),
    };

    let response = client
        .post_with_headers(
            "/api/v1/pin/setup",
            &setup_request,
            &headers_to_refs(&headers),
        )
        .await
        .expect("Failed to setup PIN");

    assert_eq!(response.status().as_u16(), 201);

    // Try to setup again
    let response = client
        .post_with_headers(
            "/api/v1/pin/setup",
            &setup_request,
            &headers_to_refs(&headers),
        )
        .await
        .expect("Failed to make request");

    assert_eq!(
        response.status().as_u16(),
        409,
        "Expected 409 Conflict for duplicate PIN setup"
    );

    tracing::info!("Test passed: PIN setup returns 409 when PIN already exists");
}

/// Test that different devices have independent PINs
#[tokio::test]
#[ignore]
async fn test_pin_per_device_isolation() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let (token, user_id) = authenticate_user("pin_isolation_user")
        .await
        .expect("Failed to authenticate");

    tracing::info!(user_id = %user_id, "Starting per-device isolation test");

    let client = TestClient::new().with_auth(token);

    // Device 1: Setup PIN 1234
    let device_id_1 = format!("device-1-{}", Uuid::new_v4());
    let headers_1 = mobile_headers(&device_id_1);

    let setup_request_1 = PinSetupRequest {
        pin: "1234".to_string(),
        confirm_pin: "1234".to_string(),
    };

    let response = client
        .post_with_headers(
            "/api/v1/pin/setup",
            &setup_request_1,
            &headers_to_refs(&headers_1),
        )
        .await
        .expect("Failed to setup PIN on device 1");

    assert_eq!(response.status().as_u16(), 201);

    // Device 2: Should have no PIN
    let device_id_2 = format!("device-2-{}", Uuid::new_v4());
    let headers_2 = mobile_headers(&device_id_2);

    let response = client
        .get_with_headers("/api/v1/pin/status", &headers_to_refs(&headers_2))
        .await
        .expect("Failed to get status on device 2");

    let status: PinStatusResponse = response.json().await.expect("Failed to parse");
    assert!(!status.has_pin, "Device 2 should not have PIN");

    // Device 2: Setup different PIN 5678
    let setup_request_2 = PinSetupRequest {
        pin: "5678".to_string(),
        confirm_pin: "5678".to_string(),
    };

    let response = client
        .post_with_headers(
            "/api/v1/pin/setup",
            &setup_request_2,
            &headers_to_refs(&headers_2),
        )
        .await
        .expect("Failed to setup PIN on device 2");

    assert_eq!(response.status().as_u16(), 201);

    // Device 1: Verify with PIN 1234 (should work)
    let verify_request = PinVerifyRequest {
        pin: "1234".to_string(),
    };

    let response = client
        .post_with_headers(
            "/api/v1/pin/verify",
            &verify_request,
            &headers_to_refs(&headers_1),
        )
        .await
        .expect("Failed to verify PIN on device 1");

    assert!(
        response.status().is_success(),
        "Device 1 should accept 1234"
    );

    // Device 1: Verify with PIN 5678 (should fail - that's device 2's PIN)
    let verify_request = PinVerifyRequest {
        pin: "5678".to_string(),
    };

    let response = client
        .post_with_headers(
            "/api/v1/pin/verify",
            &verify_request,
            &headers_to_refs(&headers_1),
        )
        .await
        .expect("Failed to verify PIN on device 1");

    assert_eq!(
        response.status().as_u16(),
        401,
        "Device 1 should reject 5678"
    );

    // Device 2: Verify with PIN 5678 (should work)
    let verify_request = PinVerifyRequest {
        pin: "5678".to_string(),
    };

    let response = client
        .post_with_headers(
            "/api/v1/pin/verify",
            &verify_request,
            &headers_to_refs(&headers_2),
        )
        .await
        .expect("Failed to verify PIN on device 2");

    assert!(
        response.status().is_success(),
        "Device 2 should accept 5678"
    );

    tracing::info!("Test passed: Per-device PIN isolation works correctly");
}

/// Test forgot PIN flow: setup -> forgot -> has_pin=false -> re-setup
#[tokio::test]
#[ignore]
async fn test_pin_forgot_flow() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let (token, user_id) = authenticate_user("pin_forgot_user")
        .await
        .expect("Failed to authenticate");

    tracing::info!(user_id = %user_id, "Starting forgot PIN flow test");

    let client = TestClient::new().with_auth(token);
    let device_id = format!("forgot-device-{}", Uuid::new_v4());
    let headers = mobile_headers(&device_id);

    // Step 1: Setup initial PIN
    tracing::info!("Step 1: Setting up initial PIN");
    let setup_request = PinSetupRequest {
        pin: "1234".to_string(),
        confirm_pin: "1234".to_string(),
    };

    let response = client
        .post_with_headers(
            "/api/v1/pin/setup",
            &setup_request,
            &headers_to_refs(&headers),
        )
        .await
        .expect("Failed to setup PIN");

    assert_eq!(
        response.status().as_u16(),
        201,
        "Expected 201 for PIN setup"
    );

    // Step 2: Verify PIN was set
    tracing::info!("Step 2: Verifying PIN was set");
    let response = client
        .get_with_headers("/api/v1/pin/status", &headers_to_refs(&headers))
        .await
        .expect("Failed to get status");

    let status: PinStatusResponse = response.json().await.expect("Failed to parse");
    assert!(status.has_pin, "Should have PIN after setup");

    // Step 3: Call forgot PIN
    tracing::info!("Step 3: Calling forgot PIN");
    let response = client
        .post_with_headers::<()>("/api/v1/pin/forgot", &(), &headers_to_refs(&headers))
        .await
        .expect("Failed to call forgot PIN");

    assert!(
        response.status().is_success(),
        "Expected success for forgot PIN, got {}",
        response.status()
    );

    let success: PinSuccessResponse = response.json().await.expect("Failed to parse");
    assert!(success.success, "Expected success=true");

    // Step 4: Verify has_pin is now false
    tracing::info!("Step 4: Verifying has_pin is false after forgot");
    let response = client
        .get_with_headers("/api/v1/pin/status", &headers_to_refs(&headers))
        .await
        .expect("Failed to get status");

    let status: PinStatusResponse = response.json().await.expect("Failed to parse");
    assert!(!status.has_pin, "has_pin should be false after forgot");
    assert!(!status.is_locked, "Should not be locked after forgot");

    // Step 5: Re-setup PIN (should work since forgotten)
    tracing::info!("Step 5: Re-setting up PIN after forgot");
    let setup_request = PinSetupRequest {
        pin: "5678".to_string(),
        confirm_pin: "5678".to_string(),
    };

    let response = client
        .post_with_headers(
            "/api/v1/pin/setup",
            &setup_request,
            &headers_to_refs(&headers),
        )
        .await
        .expect("Failed to re-setup PIN");

    assert_eq!(
        response.status().as_u16(),
        201,
        "Expected 201 for PIN re-setup after forgot"
    );

    // Step 6: Verify new PIN works
    tracing::info!("Step 6: Verifying new PIN works");
    let verify_request = PinVerifyRequest {
        pin: "5678".to_string(),
    };

    let response = client
        .post_with_headers(
            "/api/v1/pin/verify",
            &verify_request,
            &headers_to_refs(&headers),
        )
        .await
        .expect("Failed to verify new PIN");

    assert!(
        response.status().is_success(),
        "New PIN should verify successfully"
    );

    // Step 7: Verify old PIN no longer works
    tracing::info!("Step 7: Verifying old PIN fails");
    let verify_request = PinVerifyRequest {
        pin: "1234".to_string(),
    };

    let response = client
        .post_with_headers(
            "/api/v1/pin/verify",
            &verify_request,
            &headers_to_refs(&headers),
        )
        .await
        .expect("Failed to verify old PIN");

    assert_eq!(
        response.status().as_u16(),
        401,
        "Old PIN should fail verification"
    );

    tracing::info!("Test passed: Forgot PIN flow works correctly");
}

/// Test forgot PIN when no PIN is set returns 404
#[tokio::test]
#[ignore]
async fn test_pin_forgot_no_pin_returns_404() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let (token, user_id) = authenticate_user("pin_forgot_no_pin_user")
        .await
        .expect("Failed to authenticate");

    tracing::info!(user_id = %user_id, "Testing forgot PIN with no PIN set");

    let client = TestClient::new().with_auth(token);
    let device_id = format!("no-pin-device-{}", Uuid::new_v4());
    let headers = mobile_headers(&device_id);

    // Call forgot PIN without having set one
    let response = client
        .post_with_headers::<()>("/api/v1/pin/forgot", &(), &headers_to_refs(&headers))
        .await
        .expect("Failed to call forgot PIN");

    assert_eq!(
        response.status().as_u16(),
        404,
        "Expected 404 when no PIN set"
    );

    tracing::info!("Test passed: Forgot PIN returns 404 when no PIN set");
}

/// Test forgot PIN unlocks a locked device
#[tokio::test]
#[ignore]
async fn test_pin_forgot_unlocks_device() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let (token, user_id) = authenticate_user("pin_forgot_unlock_user")
        .await
        .expect("Failed to authenticate");

    tracing::info!(user_id = %user_id, "Testing forgot PIN unlocks locked device");

    let client = TestClient::new().with_auth(token);
    let device_id = format!("unlock-device-{}", Uuid::new_v4());
    let headers = mobile_headers(&device_id);

    // Setup PIN
    let setup_request = PinSetupRequest {
        pin: "1234".to_string(),
        confirm_pin: "1234".to_string(),
    };

    let response = client
        .post_with_headers(
            "/api/v1/pin/setup",
            &setup_request,
            &headers_to_refs(&headers),
        )
        .await
        .expect("Failed to setup PIN");

    assert_eq!(response.status().as_u16(), 201);

    // Lock device with 3 failed attempts
    for i in 1..=3 {
        let verify_request = PinVerifyRequest {
            pin: "9999".to_string(),
        };

        let response = client
            .post_with_headers(
                "/api/v1/pin/verify",
                &verify_request,
                &headers_to_refs(&headers),
            )
            .await
            .expect("Failed to verify PIN");

        if i == 3 {
            assert_eq!(
                response.status().as_u16(),
                423,
                "Should be locked after 3 attempts"
            );
        }
    }

    // Verify device is locked
    let response = client
        .get_with_headers("/api/v1/pin/status", &headers_to_refs(&headers))
        .await
        .expect("Failed to get status");

    let status: PinStatusResponse = response.json().await.expect("Failed to parse");
    assert!(status.is_locked, "Device should be locked");

    // Call forgot PIN
    let response = client
        .post_with_headers::<()>("/api/v1/pin/forgot", &(), &headers_to_refs(&headers))
        .await
        .expect("Failed to call forgot PIN");

    assert!(
        response.status().is_success(),
        "Forgot PIN should succeed even when locked"
    );

    // Verify device is now unlocked and has_pin is false
    let response = client
        .get_with_headers("/api/v1/pin/status", &headers_to_refs(&headers))
        .await
        .expect("Failed to get status");

    let status: PinStatusResponse = response.json().await.expect("Failed to parse");
    assert!(!status.is_locked, "Device should be unlocked after forgot");
    assert!(!status.has_pin, "has_pin should be false after forgot");

    tracing::info!("Test passed: Forgot PIN unlocks locked device");
}
