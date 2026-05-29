//! Integration tests for Privy authentication flow.
//!
//! These tests verify the `/api/v1/auth/connect` endpoint works correctly
//! with the Privy JWKS-based token verification.
//!
//! ## Running Tests
//!
//! 1. Start the server: `cargo run --bin stream_fun`
//! 2. Run tests: `cargo test --test privy_auth_test -- --nocapture`
//!
//! ## Testing with Real Privy Token
//!
//! To test with a real Privy token from your frontend:
//! ```bash
//! PRIVY_TEST_TOKEN="eyJ..." cargo test --test privy_auth_test test_privy_connect_real_token -- --nocapture
//! ```

mod common;

use anyhow::Result;
use common::TestClient;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Request for Privy connect endpoint
#[derive(Debug, Serialize)]
struct PrivyConnectRequest {
    access_token: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    username: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    platform_code: Option<String>,
}

/// Response from Privy connect endpoint
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct PrivyConnectResponse {
    token: String,
    user: PrivyUser,
    is_new_user: bool,
    wallet_address: String,
    delegation_status: String,
    correlation_id: Uuid,
}

/// User info from Privy connect response
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct PrivyUser {
    id: Uuid,
    username: String,
    email: Option<String>,
    wallet_address: Option<String>,
    wallet_provider: Option<String>,
    privy_user_id: Option<String>,
    delegation_status: Option<String>,
}

/// Test: Real Privy token (requires PRIVY_TEST_TOKEN env var)
///
/// Run with: PRIVY_TEST_TOKEN="your-token" cargo test --test privy_auth_test test_privy_connect_real_token -- --nocapture
#[tokio::test]
#[ignore = "Requires PRIVY_TEST_TOKEN environment variable"]
async fn test_privy_connect_real_token() -> Result<()> {
    let token =
        std::env::var("PRIVY_TEST_TOKEN").expect("PRIVY_TEST_TOKEN environment variable required");

    let client = TestClient::new();

    let request = PrivyConnectRequest {
        access_token: token,
        username: Some({
            let uuid = Uuid::new_v4().to_string();
            format!("test_user_{}", &uuid[..8])
        }),
        platform_code: None,
    };

    println!("📤 Sending Privy connect request...");
    let response = client.post("/api/v1/auth/connect", &request).await?;

    let status = response.status();
    println!("📥 Response status: {status}");

    if status.is_success() {
        let connect_response: PrivyConnectResponse = response.json().await?;

        println!("Privy connect successful!");
        println!("   User ID: {}", connect_response.user.id);
        println!("   Username: {}", connect_response.user.username);
        println!("   Wallet: {}", connect_response.wallet_address);
        println!("   Delegation: {}", connect_response.delegation_status);
        println!("   Is New User: {}", connect_response.is_new_user);
        println!("   JWT Token: {}...", &connect_response.token[..50]);

        // Verify the user exists in the database
        let user_response = client
            .get(&format!("/api/v1/users/{}", connect_response.user.id))
            .await?;

        assert!(
            user_response.status().is_success(),
            "User should exist in database"
        );
        println!("User verified in database");

        Ok(())
    } else {
        panic!("Privy connect failed with status: {status}");
    }
}

/// Test: Verify JWKS endpoint is accessible
#[tokio::test]
async fn test_jwks_endpoint_accessible() -> Result<()> {
    if std::env::var("RUN_NETWORK_TESTS").ok().as_deref() != Some("1") {
        eprintln!("Skipping network test (set RUN_NETWORK_TESTS=1 to enable)");
        return Ok(());
    }

    let client = reqwest::Client::new();

    // Use the actual app ID from the .env
    let app_id = "cmi4p618502fykz0dfro50n6n";
    let jwks_url = format!("https://auth.privy.io/api/v1/apps/{app_id}/jwks.json");

    println!("📤 Fetching JWKS from: {jwks_url}");

    let response = client.get(&jwks_url).send().await?;

    assert!(
        response.status().is_success(),
        "JWKS endpoint should be accessible"
    );

    let jwks: serde_json::Value = response.json().await?;
    let keys = jwks.get("keys").expect("JWKS should have 'keys' field");
    let keys_array = keys.as_array().expect("'keys' should be an array");

    println!("JWKS fetched successfully");
    println!("   Number of keys: {}", keys_array.len());

    for (i, key) in keys_array.iter().enumerate() {
        let kid = key.get("kid").and_then(|k| k.as_str()).unwrap_or("unknown");
        let alg = key.get("alg").and_then(|a| a.as_str()).unwrap_or("unknown");
        println!("   Key {}: kid={}, alg={}", i + 1, kid, alg);
    }

    assert!(!keys_array.is_empty(), "JWKS should have at least one key");

    Ok(())
}

/// Test: Full authentication flow with real token
///
/// This test demonstrates the complete flow:
/// 1. Get access token from Privy (frontend responsibility)
/// 2. Call /api/v1/auth/connect with the token
/// 3. Receive our JWT + user info
/// 4. Use JWT for WebSocket connections
///
/// Run with: PRIVY_TEST_TOKEN="your-token" cargo test --test privy_auth_test test_full_auth_flow -- --nocapture
#[tokio::test]
#[ignore = "Requires PRIVY_TEST_TOKEN environment variable"]
async fn test_full_auth_flow() -> Result<()> {
    let token =
        std::env::var("PRIVY_TEST_TOKEN").expect("PRIVY_TEST_TOKEN environment variable required");

    let client = TestClient::new();

    // Step 1: Connect with Privy token
    println!("\n=== Step 1: Privy Connect ===");
    let connect_request = PrivyConnectRequest {
        access_token: token,
        username: None, // Let the system generate one or use existing
        platform_code: None,
    };

    let connect_response = client
        .post("/api/v1/auth/connect", &connect_request)
        .await?;
    assert!(
        connect_response.status().is_success(),
        "Connect should succeed"
    );

    let auth: PrivyConnectResponse = connect_response.json().await?;
    println!(
        "Connected: user_id={}, wallet={}",
        auth.user.id, auth.wallet_address
    );

    // Step 2: Use our JWT to access protected endpoints
    println!("\n=== Step 2: Access Protected Endpoint ===");
    let authed_client = TestClient::new().with_auth(auth.token.clone());

    // Get user's own profile (would require Privy token in real middleware)
    let profile_response = authed_client
        .get(&format!("/api/v1/users/{}", auth.user.id))
        .await?;

    assert!(
        profile_response.status().is_success(),
        "Should access user profile"
    );
    println!("Accessed user profile");

    // Step 3: Verify WebSocket token format
    println!("\n=== Step 3: Verify JWT Format ===");
    let jwt_parts: Vec<&str> = auth.token.split('.').collect();
    assert_eq!(jwt_parts.len(), 3, "JWT should have 3 parts");

    // Decode header to verify algorithm
    let header_json = base64::Engine::decode(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD,
        jwt_parts[0],
    )?;
    let header: serde_json::Value = serde_json::from_slice(&header_json)?;

    println!("JWT header: {header}");
    assert_eq!(header.get("alg").and_then(|a| a.as_str()), Some("HS256"));

    println!("\n=== All Steps Completed Successfully ===");
    Ok(())
}
