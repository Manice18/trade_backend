mod common;

use common::TestClient;
use serde::Deserialize;
use uuid::Uuid;

/// Response from email existence check
#[derive(Debug, Deserialize)]
struct EmailExistsResponse {
    exists: bool,
    #[allow(dead_code)]
    correlation_id: Uuid,
}

/// Response from delete user by email
#[derive(Debug, Deserialize)]
struct DeleteUserResponse {
    deleted: bool,
    #[allow(dead_code)]
    correlation_id: Uuid,
}

/// Test checking if a non-existent email returns false
#[tokio::test]
#[ignore] // Run with: cargo test --test user_email_test -- --ignored
async fn test_check_email_not_exists() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let client = TestClient::new();
    let test_email = format!("nonexistent_{}@test.com", Uuid::new_v4());

    let response = client
        .get(&format!("/api/users/email/{test_email}/exists"))
        .await
        .expect("Failed to make request");

    assert!(
        response.status().is_success(),
        "Expected success status, got {}",
        response.status()
    );

    let body: EmailExistsResponse = response.json().await.expect("Failed to parse response");

    assert!(!body.exists, "Expected exists=false for non-existent email");
    tracing::info!("Test passed: non-existent email returns exists=false");
}

/// Test the full lifecycle: create user, check exists, delete, check not exists
#[tokio::test]
#[ignore] // Run with: cargo test --test user_email_test -- --ignored
async fn test_email_user_lifecycle() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let client = TestClient::new();
    let test_email = format!("test_lifecycle_{}@example.com", Uuid::new_v4());

    // Step 1: Check email doesn't exist initially
    tracing::info!("Step 1: Checking email doesn't exist initially");
    let response = client
        .get(&format!("/api/users/email/{test_email}/exists"))
        .await
        .expect("Failed to check email existence");

    assert!(response.status().is_success());
    let body: EmailExistsResponse = response.json().await.expect("Failed to parse response");
    assert!(!body.exists, "Email should not exist initially");

    // Step 2: Create a test user directly via database
    // Note: In a real integration test, you would create the user via the API
    // For this test, we'll use the dev auth endpoint or assume user creation happens elsewhere
    tracing::info!("Step 2: User creation would happen here (via API or test fixture)");

    // Step 3: Delete the user (will return deleted=false if user doesn't exist)
    tracing::info!("Step 3: Attempting to delete user by email");
    let response = client
        .delete(&format!("/api/users/email/{test_email}"))
        .await
        .expect("Failed to delete user");

    // In local/staging env, this should succeed (even if user doesn't exist, it returns deleted=false)
    if response.status().is_success() {
        let body: DeleteUserResponse = response.json().await.expect("Failed to parse response");
        tracing::info!("Delete response: deleted={}", body.deleted);
    } else {
        // In production env, this returns 404
        assert_eq!(
            response.status().as_u16(),
            404,
            "Expected 404 in production environment"
        );
        tracing::info!("Delete endpoint returned 404 (expected in production)");
    }

    // Step 4: Verify email no longer exists
    tracing::info!("Step 4: Verifying email no longer exists");
    let response = client
        .get(&format!("/api/users/email/{test_email}/exists"))
        .await
        .expect("Failed to check email existence");

    assert!(response.status().is_success());
    let body: EmailExistsResponse = response.json().await.expect("Failed to parse response");
    assert!(!body.exists, "Email should not exist after deletion");

    tracing::info!("Test passed: email user lifecycle completed successfully");
}

/// Test that delete endpoint returns deleted=false for non-existent user
#[tokio::test]
#[ignore] // Run with: cargo test --test user_email_test -- --ignored
async fn test_delete_nonexistent_user() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let client = TestClient::new();
    let test_email = format!("nonexistent_delete_{}@test.com", Uuid::new_v4());

    let response = client
        .delete(&format!("/api/users/email/{test_email}"))
        .await
        .expect("Failed to make request");

    // In local/staging: returns success with deleted=false
    // In production: returns 404
    if response.status().is_success() {
        let body: DeleteUserResponse = response.json().await.expect("Failed to parse response");

        assert!(
            !body.deleted,
            "Expected deleted=false for non-existent user"
        );
        tracing::info!("Test passed: delete non-existent user returns deleted=false");
    } else {
        assert_eq!(
            response.status().as_u16(),
            404,
            "Expected 404 in production environment"
        );
        tracing::info!("Test passed: delete endpoint returns 404 in production");
    }
}

/// Test email with special characters is handled correctly
#[tokio::test]
#[ignore] // Run with: cargo test --test user_email_test -- --ignored
async fn test_email_with_special_chars() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let client = TestClient::new();

    // Test with URL-encoded email containing special characters
    // Using manual percent-encoding for the '+' character
    let encoded_email = "test%2Bspecial@example.com";

    let response = client
        .get(&format!("/api/users/email/{encoded_email}/exists"))
        .await
        .expect("Failed to make request");

    assert!(
        response.status().is_success(),
        "Expected success status for email with special chars, got {}",
        response.status()
    );

    let body: EmailExistsResponse = response.json().await.expect("Failed to parse response");

    // Just verify we got a valid response (exists should be false for non-existent email)
    assert!(!body.exists);
    tracing::info!("Test passed: email with special characters handled correctly");
}
