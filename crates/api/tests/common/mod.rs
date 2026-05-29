#![allow(dead_code)]

use anyhow::{anyhow, Result};
use reqwest::{Client, Response};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use uuid::Uuid;

/// Base URL for the API server
pub const API_BASE_URL: &str = "http://localhost:3000";

/// Dev auth token from environment
pub const DEV_AUTH_TOKEN: &str = "secret123";

/// HTTP client configuration
pub struct TestClient {
    client: Client,
    base_url: String,
    auth_token: Option<String>,
}

impl TestClient {
    /// Create a new test client
    pub fn new() -> Self {
        let client = Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .expect("Failed to create HTTP client");

        Self {
            client,
            base_url: API_BASE_URL.to_string(),
            auth_token: None,
        }
    }

    /// Set the authentication token
    pub fn with_auth(mut self, token: String) -> Self {
        self.auth_token = Some(token);
        self
    }

    /// Make a GET request with custom headers
    pub async fn get_with_headers(&self, path: &str, headers: &[(&str, &str)]) -> Result<Response> {
        let url = format!("{}{}", self.base_url, path);
        let mut request = self.client.get(&url);

        if let Some(ref token) = self.auth_token {
            request = request.bearer_auth(token);
        }

        for (key, value) in headers {
            request = request.header(*key, *value);
        }

        request
            .send()
            .await
            .map_err(|e| anyhow!("GET request failed: {e}"))
    }

    /// Make a POST request with JSON body and custom headers
    pub async fn post_with_headers<T: Serialize>(
        &self,
        path: &str,
        body: &T,
        headers: &[(&str, &str)],
    ) -> Result<Response> {
        let url = format!("{}{}", self.base_url, path);
        let mut request = self.client.post(&url).json(body);

        if let Some(ref token) = self.auth_token {
            request = request.bearer_auth(token);
        }

        for (key, value) in headers {
            request = request.header(*key, *value);
        }

        request
            .send()
            .await
            .map_err(|e| anyhow!("POST request failed: {e}"))
    }

    /// Make a GET request
    pub async fn get(&self, path: &str) -> Result<Response> {
        let url = format!("{}{}", self.base_url, path);
        let mut request = self.client.get(&url);

        if let Some(ref token) = self.auth_token {
            request = request.bearer_auth(token);
        }

        request
            .send()
            .await
            .map_err(|e| anyhow!("GET request failed: {e}"))
    }

    /// Make a POST request with JSON body
    pub async fn post<T: Serialize>(&self, path: &str, body: &T) -> Result<Response> {
        let url = format!("{}{}", self.base_url, path);
        let mut request = self.client.post(&url).json(body);

        if let Some(ref token) = self.auth_token {
            request = request.bearer_auth(token);
        }

        request
            .send()
            .await
            .map_err(|e| anyhow!("POST request failed: {e}"))
    }

    /// Make a DELETE request
    pub async fn delete(&self, path: &str) -> Result<Response> {
        let url = format!("{}{}", self.base_url, path);
        let mut request = self.client.delete(&url);

        if let Some(ref token) = self.auth_token {
            request = request.bearer_auth(token);
        }

        request
            .send()
            .await
            .map_err(|e| anyhow!("DELETE request failed: {e}"))
    }
}

/// Response from dev auth endpoint
#[derive(Debug, Deserialize)]
pub struct DevAuthResponse {
    pub token: String,
    pub user: UserInfo,
}

/// User info from auth response
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
pub struct UserInfo {
    pub id: Uuid,
    pub username: String,
}

/// Request body for dev auth
#[derive(Debug, Serialize)]
pub struct DevAuthRequest {
    pub username: String,
    pub dev_token: String,
}

/// Authenticate a user via dev auth endpoint and get JWT token
pub async fn authenticate_user(username: &str) -> Result<(String, Uuid)> {
    let client = TestClient::new();

    let request = DevAuthRequest {
        username: username.to_string(),
        dev_token: DEV_AUTH_TOKEN.to_string(),
    };

    let response = client.post("/api/v1/auth/dev/login", &request).await?;

    if !response.status().is_success() {
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        return Err(anyhow!("Dev auth failed: {status} - {text}"));
    }

    let auth_response: DevAuthResponse = response
        .json()
        .await
        .map_err(|e| anyhow!("Failed to parse auth response: {e}"))?;

    Ok((auth_response.token, auth_response.user.id))
}
