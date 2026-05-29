//! HTTP client for Privy API.

use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use jsonwebtoken::{decode, decode_header, Algorithm, DecodingKey, Validation};
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;

use crate::{
    config::PrivyConfig,
    error::{PrivyError, Result},
    types::{
        CreateWalletResponse, GetUserResponse, HpkeExportResult, PrivyTokenClaims, PrivyUser,
        ServerWallet, ServerWalletResponse,
    },
};

/// CAIP-2 chain identifiers for Solana networks
pub mod solana_caip2 {
    /// Solana Mainnet Beta
    pub const MAINNET: &str = "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp";
    /// Solana Devnet
    pub const DEVNET: &str = "solana:EtWTRABZaYq6iMfeYKouRu166VU2xqa1";
    /// Solana Testnet
    pub const TESTNET: &str = "solana:4uhcVJyU9pJkvQyS88uRDiswHXSCkY3z";
}

/// JWKS response from Privy
#[derive(Debug, Clone, Deserialize)]
struct JwksResponse {
    keys: Vec<JwkKey>,
}

/// Individual JWK key
#[derive(Debug, Clone, Deserialize)]
struct JwkKey {
    kty: String,
    x: String,
    y: String,
    crv: String,
    kid: String,
    #[serde(rename = "use")]
    _use: String,
    #[allow(dead_code)]
    alg: String,
}

/// Cached JWKS with expiration
struct CachedJwks {
    keys: Vec<JwkKey>,
    fetched_at: std::time::Instant,
}

/// JWKS cache TTL in seconds (1 hour)
const JWKS_CACHE_TTL_SECS: u64 = 3600;

/// Client for interacting with Privy's REST API.
///
/// Handles authentication, token verification, and user management.
pub struct PrivyClient {
    http: Client,
    config: PrivyConfig,
    /// Cached JWKS keys for token verification
    jwks_cache: Arc<RwLock<Option<CachedJwks>>>,
}

impl PrivyClient {
    /// Create a new Privy client with the given configuration.
    pub fn new(config: PrivyConfig) -> Result<Self> {
        let http = Client::builder()
            .timeout(Duration::from_secs(config.timeout_seconds))
            .build()
            .map_err(PrivyError::Network)?;

        tracing::debug!(
            app_id = %config.app_id,
            api_url = %config.api_url,
            timeout = config.timeout_seconds,
            "Creating Privy client"
        );

        Ok(Self {
            http,
            config,
            jwks_cache: Arc::new(RwLock::new(None)),
        })
    }

    /// Create a Privy client from environment variables.
    ///
    /// See [`PrivyConfig::from_env`] for required environment variables.
    pub fn from_env() -> Result<Self> {
        let config = PrivyConfig::from_env()?;
        Self::new(config)
    }

    /// Verify a Privy access token using JWKS.
    ///
    /// This validates the token locally using Privy's JWKS (JSON Web Key Set)
    /// and returns the user ID and other claims if valid.
    ///
    /// # Arguments
    ///
    /// * `token` - The Privy access token from the frontend (ES256 JWT)
    ///
    /// # Returns
    ///
    /// Token claims including the Privy user ID (`sub` field)
    ///
    /// # Errors
    ///
    /// - `InvalidToken` if the token is invalid or malformed
    /// - `TokenExpired` if the token has expired
    /// - `Network` for connection errors fetching JWKS
    pub async fn verify_access_token(&self, token: &str) -> Result<PrivyTokenClaims> {
        if token.is_empty() {
            return Err(PrivyError::InvalidToken("Token cannot be empty".into()));
        }

        tracing::debug!("Verifying Privy access token using JWKS");

        // 1. Decode JWT header to get the key ID (kid)
        let header = decode_header(token).map_err(|e| {
            tracing::debug!(error = %e, "Failed to decode JWT header");
            PrivyError::InvalidToken(format!("Invalid JWT format: {e}"))
        })?;

        let kid = header
            .kid
            .ok_or_else(|| PrivyError::InvalidToken("JWT missing 'kid' header".into()))?;

        tracing::debug!(kid = %kid, alg = ?header.alg, "Decoded JWT header");

        // 2. Get JWKS keys (cached or fetch fresh)
        let keys = self.get_jwks_keys().await?;

        // 3. Find the key matching the kid
        let jwk = keys.iter().find(|k| k.kid == kid).ok_or_else(|| {
            tracing::debug!(kid = %kid, "No matching key found in JWKS");
            PrivyError::InvalidToken(format!("No key found for kid: {kid}"))
        })?;

        // 4. Build the decoding key from JWK (EC P-256)
        let decoding_key = self.build_decoding_key(jwk)?;

        // 5. Set up validation
        let mut validation = Validation::new(Algorithm::ES256);
        validation.set_audience(&[&self.config.app_id]);
        validation.set_issuer(&["privy.io"]);

        // 6. Decode and verify the token
        let token_data =
            decode::<PrivyTokenClaims>(token, &decoding_key, &validation).map_err(|e| {
                tracing::debug!(error = %e, "JWT verification failed");
                match e.kind() {
                    jsonwebtoken::errors::ErrorKind::ExpiredSignature => PrivyError::TokenExpired,
                    jsonwebtoken::errors::ErrorKind::InvalidAudience => {
                        PrivyError::InvalidToken("Invalid audience".into())
                    }
                    jsonwebtoken::errors::ErrorKind::InvalidIssuer => {
                        PrivyError::InvalidToken("Invalid issuer".into())
                    }
                    _ => PrivyError::InvalidToken(format!("Token verification failed: {e}")),
                }
            })?;

        tracing::debug!(
            user_id = %token_data.claims.sub,
            "Privy token verified successfully"
        );

        Ok(token_data.claims)
    }

    /// Fetch JWKS from Privy or return cached version.
    async fn get_jwks_keys(&self) -> Result<Vec<JwkKey>> {
        // Check cache first
        {
            let cache = self.jwks_cache.read().await;
            if let Some(ref cached) = *cache {
                if cached.fetched_at.elapsed().as_secs() < JWKS_CACHE_TTL_SECS {
                    tracing::debug!("Using cached JWKS keys");
                    return Ok(cached.keys.clone());
                }
            }
        }

        // Fetch fresh JWKS (use custom URL if configured, otherwise default)
        let jwks_url = self.config.jwks_url();

        tracing::debug!(url = %jwks_url, "Fetching JWKS from Privy");

        let response = self.http.get(&jwks_url).send().await?;

        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            tracing::error!(status = %status, body = %body, "Failed to fetch JWKS");
            return Err(PrivyError::ApiError {
                status: status.as_u16(),
                message: format!("Failed to fetch JWKS: {body}"),
            });
        }

        let jwks: JwksResponse = response.json().await.map_err(|e| {
            tracing::error!(error = %e, "Failed to parse JWKS response");
            PrivyError::InvalidToken(format!("Invalid JWKS format: {e}"))
        })?;

        tracing::debug!(key_count = jwks.keys.len(), "Fetched JWKS keys");

        // Update cache
        {
            let mut cache = self.jwks_cache.write().await;
            *cache = Some(CachedJwks {
                keys: jwks.keys.clone(),
                fetched_at: std::time::Instant::now(),
            });
        }

        Ok(jwks.keys)
    }

    /// Build a DecodingKey from a JWK (EC P-256).
    fn build_decoding_key(&self, jwk: &JwkKey) -> Result<DecodingKey> {
        if jwk.kty != "EC" || jwk.crv != "P-256" {
            return Err(PrivyError::InvalidToken(format!(
                "Unsupported key type: {} / {}",
                jwk.kty, jwk.crv
            )));
        }

        // Use from_ec_components which takes base64url encoded x and y directly
        DecodingKey::from_ec_components(&jwk.x, &jwk.y).map_err(|e| {
            tracing::error!(error = %e, "Failed to create decoding key from JWK");
            PrivyError::InvalidToken(format!("Failed to create decoding key: {e}"))
        })
    }

    /// Get full user information from Privy.
    ///
    /// Returns user details including all linked accounts and wallet info.
    ///
    /// # Arguments
    ///
    /// * `privy_user_id` - The Privy user ID (e.g., "did:privy:abc123")
    ///
    /// # Returns
    ///
    /// Full user information including linked accounts
    ///
    /// # Errors
    ///
    /// - `UserNotFound` if the user doesn't exist
    /// - `RateLimited` if too many requests
    /// - `Network` for connection errors
    pub async fn get_user(&self, privy_user_id: &str) -> Result<PrivyUser> {
        if privy_user_id.is_empty() {
            return Err(PrivyError::UserNotFound("User ID cannot be empty".into()));
        }

        let url = format!("{}/api/v1/users/{}", self.config.api_url, privy_user_id);

        tracing::debug!(user_id = %privy_user_id, "Fetching Privy user");

        let response = self
            .http
            .get(&url)
            .header("privy-app-id", &self.config.app_id)
            .header(
                "Authorization",
                format!("Basic {}", self.basic_auth_header()),
            )
            .send()
            .await?;

        let status = response.status();

        match status {
            StatusCode::OK => {
                let user_resp: GetUserResponse = response.json().await?;

                let user: PrivyUser = user_resp.into();

                tracing::debug!(
                    user_id = %user.id,
                    linked_accounts = user.linked_accounts.len(),
                    has_wallet = user.embedded_wallet().is_some(),
                    is_delegated = user.is_delegated(),
                    "Fetched Privy user"
                );

                Ok(user)
            }
            StatusCode::NOT_FOUND => {
                tracing::debug!(user_id = %privy_user_id, "User not found in Privy");
                Err(PrivyError::UserNotFound(privy_user_id.into()))
            }
            StatusCode::TOO_MANY_REQUESTS => {
                let retry_after = self.extract_retry_after(&response);
                tracing::warn!(retry_after, "Rate limited by Privy API");
                Err(PrivyError::RateLimited {
                    retry_after_seconds: retry_after,
                })
            }
            _ => {
                let body = response.text().await.unwrap_or_default();
                tracing::error!(
                    status = %status,
                    user_id = %privy_user_id,
                    body = %body,
                    "Unexpected error from Privy API"
                );
                Err(PrivyError::ApiError {
                    status: status.as_u16(),
                    message: body,
                })
            }
        }
    }

    /// Delete a user from Privy.
    ///
    /// This is a destructive operation. The user will receive a new ID and wallet if they sign in again.
    /// Uses `DELETE /api/v1/users/{user_id}`. Returns Ok(()) on 204, UserNotFound on 404.
    pub async fn delete_user(&self, privy_user_id: &str) -> Result<()> {
        if privy_user_id.is_empty() {
            return Err(PrivyError::UserNotFound("User ID cannot be empty".into()));
        }

        let url = format!("{}/api/v1/users/{}", self.config.api_url, privy_user_id);

        tracing::info!(user_id = %privy_user_id, "Deleting Privy user");

        let response = self
            .http
            .delete(&url)
            .header("privy-app-id", &self.config.app_id)
            .header(
                "Authorization",
                format!("Basic {}", self.basic_auth_header()),
            )
            .send()
            .await?;

        let status = response.status();

        match status {
            StatusCode::NO_CONTENT | StatusCode::OK => {
                tracing::info!(user_id = %privy_user_id, "Privy user deleted");
                Ok(())
            }
            StatusCode::NOT_FOUND => {
                tracing::debug!(user_id = %privy_user_id, "User not found in Privy (already deleted?)");
                Err(PrivyError::UserNotFound(privy_user_id.into()))
            }
            StatusCode::TOO_MANY_REQUESTS => {
                let retry_after = self.extract_retry_after(&response);
                Err(PrivyError::RateLimited {
                    retry_after_seconds: retry_after,
                })
            }
            _ => {
                let body = response.text().await.unwrap_or_default();
                tracing::error!(
                    status = %status,
                    user_id = %privy_user_id,
                    body = %body,
                    "Privy delete user failed"
                );
                Err(PrivyError::ApiError {
                    status: status.as_u16(),
                    message: body,
                })
            }
        }
    }

    /// Create an embedded Solana wallet for a Privy user.
    ///
    /// Uses Privy's Server Wallets API to create a wallet for users
    /// who don't have one yet.
    ///
    /// # Arguments
    ///
    /// * `privy_user_id` - The Privy user ID (e.g., "did:privy:abc123")
    ///
    /// # Returns
    ///
    /// The wallet address (base58 string)
    ///
    /// # Errors
    ///
    /// - `UserNotFound` if the user doesn't exist in Privy
    /// - `ApiError` if wallet creation fails
    /// - `Network` for connection errors
    /// - `RateLimited` if too many requests
    pub async fn create_wallet(&self, privy_user_id: &str) -> Result<String> {
        if privy_user_id.is_empty() {
            return Err(PrivyError::UserNotFound("User ID cannot be empty".into()));
        }

        let url = format!("{}/v1/wallets", self.config.api_url);

        tracing::info!(user_id = %privy_user_id, "Creating embedded Solana wallet");

        let payload = serde_json::json!({
            "chain_type": "solana",
            "owner": {
                "user_id": privy_user_id
            }
        });

        let response = self
            .http
            .post(&url)
            .header("privy-app-id", &self.config.app_id)
            .header(
                "Authorization",
                format!("Basic {}", self.basic_auth_header()),
            )
            .header("Content-Type", "application/json")
            .json(&payload)
            .send()
            .await?;

        let status = response.status();

        match status {
            StatusCode::OK | StatusCode::CREATED => {
                let wallet_resp: CreateWalletResponse = response.json().await?;

                tracing::info!(
                    user_id = %privy_user_id,
                    wallet_address = %wallet_resp.address,
                    "Embedded wallet created successfully"
                );

                Ok(wallet_resp.address)
            }
            StatusCode::NOT_FOUND => {
                tracing::warn!(user_id = %privy_user_id, "User not found in Privy");
                Err(PrivyError::UserNotFound(privy_user_id.into()))
            }
            StatusCode::TOO_MANY_REQUESTS => {
                let retry_after = self.extract_retry_after(&response);
                tracing::warn!(retry_after, "Rate limited by Privy API");
                Err(PrivyError::RateLimited {
                    retry_after_seconds: retry_after,
                })
            }
            _ => {
                let body = response.text().await.unwrap_or_default();
                tracing::error!(
                    status = %status,
                    user_id = %privy_user_id,
                    body = %body,
                    "Failed to create wallet via Privy"
                );
                Err(PrivyError::ApiError {
                    status: status.as_u16(),
                    message: format!("Wallet creation failed: {body}"),
                })
            }
        }
    }

    /// Sign and send a Solana transaction using Privy delegated signing.
    ///
    /// This method requires that the user has granted delegation to their embedded wallet.
    /// It first looks up the user to get their wallet ID, then uses that to sign.
    ///
    /// # Arguments
    ///
    /// * `privy_user_id` - The Privy user ID (e.g., "did:privy:abc123")
    /// * `transaction_bytes` - Serialized Solana transaction bytes
    /// * `skip_preflight` - Whether to skip transaction simulation (default: false)
    ///
    /// # Returns
    ///
    /// Transaction signature (base58 string)
    ///
    /// # Errors
    ///
    /// - `WalletNotDelegated` if the wallet hasn't granted delegation
    /// - `UserNotFound` if the user doesn't exist
    /// - `RateLimited` if too many requests
    /// - `Network` for connection errors
    /// - `ApiError` for other Privy API errors
    pub async fn sign_and_send_transaction(
        &self,
        privy_user_id: &str,
        transaction_bytes: &[u8],
        skip_preflight: bool,
    ) -> Result<String> {
        if privy_user_id.is_empty() {
            return Err(PrivyError::InvalidRequest(
                "Privy user ID cannot be empty".into(),
            ));
        }

        if transaction_bytes.is_empty() {
            return Err(PrivyError::InvalidRequest(
                "Transaction bytes cannot be empty".into(),
            ));
        }

        // Mock signing for local testing
        if self.config.mock_signing {
            tracing::warn!(
                privy_user_id = %privy_user_id,
                tx_size = transaction_bytes.len(),
                "MOCK SIGNING ENABLED - returning fake signature (NOT submitted to blockchain)"
            );
            // Generate a deterministic fake signature based on tx bytes
            use sha2::{Digest, Sha256};
            let mut hasher = Sha256::new();
            hasher.update(transaction_bytes);
            hasher.update(privy_user_id.as_bytes());
            let hash = hasher.finalize();
            // Convert to base58 (Solana signature format)
            let fake_sig = bs58::encode(&hash).into_string();
            return Ok(format!("MOCK_{fake_sig}"));
        }

        // Step 1: Get user to retrieve wallet ID
        let user = self.get_user(privy_user_id).await?;

        let wallet = user.embedded_wallet().ok_or_else(|| {
            PrivyError::InvalidRequest(format!("User {privy_user_id} has no embedded wallet"))
        })?;

        let wallet_id = wallet
            .id
            .as_ref()
            .ok_or_else(|| PrivyError::InvalidRequest("Embedded wallet has no ID".into()))?;

        let wallet_address = wallet.address.as_deref().unwrap_or("unknown");

        // Check if wallet is delegated
        if !wallet.delegated.unwrap_or(false) {
            tracing::warn!(
                privy_user_id = %privy_user_id,
                wallet_address = %wallet_address,
                "Wallet is not delegated"
            );
            return Err(PrivyError::WalletNotDelegated(wallet_address.to_string()));
        }

        // Step 2: Build the request URL with wallet ID (not address!)
        let url = format!("{}/api/v1/wallets/{}/rpc", self.config.api_url, wallet_id);

        tracing::debug!(
            privy_user_id = %privy_user_id,
            wallet_id = %wallet_id,
            wallet_address = %wallet_address,
            tx_size = transaction_bytes.len(),
            skip_preflight,
            "Signing and sending Solana transaction via Privy"
        );

        // Encode transaction as base64
        let tx_base64 = BASE64.encode(transaction_bytes);

        // Build the RPC request payload
        let rpc_request = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "sendTransaction",
            "params": [
                tx_base64,
                {
                    "encoding": "base64",
                    "skipPreflight": skip_preflight,
                    "preflightCommitment": "confirmed",
                    "maxRetries": 3,
                }
            ]
        });

        let response = self
            .http
            .post(&url)
            .header("privy-app-id", &self.config.app_id)
            .header(
                "Authorization",
                format!("Basic {}", self.basic_auth_header()),
            )
            .header("Content-Type", "application/json")
            .json(&rpc_request)
            .send()
            .await?;

        let status = response.status();

        match status {
            StatusCode::OK => {
                #[derive(Deserialize)]
                struct RpcResponse {
                    result: Option<String>,
                    error: Option<serde_json::Value>,
                }

                let rpc_resp: RpcResponse = response.json().await?;

                if let Some(error) = rpc_resp.error {
                    tracing::error!(
                        wallet = %wallet_address,
                        error = ?error,
                        "Privy RPC error"
                    );
                    return Err(PrivyError::ApiError {
                        status: 200,
                        message: format!("RPC error: {error}"),
                    });
                }

                let signature = rpc_resp.result.ok_or_else(|| PrivyError::ApiError {
                    status: 200,
                    message: "Missing result in RPC response".into(),
                })?;

                tracing::info!(
                    wallet = %wallet_address,
                    signature = %signature,
                    "Transaction signed and submitted successfully"
                );

                Ok(signature)
            }
            StatusCode::FORBIDDEN => {
                tracing::warn!(
                    wallet = %wallet_address,
                    "Wallet not delegated or delegation expired"
                );
                Err(PrivyError::WalletNotDelegated(wallet_address.into()))
            }
            StatusCode::TOO_MANY_REQUESTS => {
                let retry_after = self.extract_retry_after(&response);
                tracing::warn!(retry_after, "Rate limited by Privy API");
                Err(PrivyError::RateLimited {
                    retry_after_seconds: retry_after,
                })
            }
            _ => {
                let body = response.text().await.unwrap_or_default();
                tracing::error!(
                    status = %status,
                    wallet = %wallet_address,
                    body = %body,
                    "Unexpected error from Privy signing API"
                );
                Err(PrivyError::ApiError {
                    status: status.as_u16(),
                    message: body,
                })
            }
        }
    }

    /// Create a server wallet (app-owned, no delegation required).
    ///
    /// Server wallets are controlled by the app and can sign transactions
    /// without user delegation. This is similar to pump.fun's trading wallet model.
    ///
    /// # Returns
    ///
    /// The created server wallet with ID and address
    ///
    /// # Errors
    ///
    /// - `ApiError` if wallet creation fails
    /// - `Network` for connection errors
    /// - `RateLimited` if too many requests
    pub async fn create_server_wallet(&self) -> Result<ServerWallet> {
        let url = format!("{}/v1/wallets", self.config.api_url);

        tracing::info!("Creating server wallet (app-owned)");

        // Server wallets have no owner field - they're app-owned
        let payload = serde_json::json!({
            "chain_type": "solana"
        });

        let response = self
            .http
            .post(&url)
            .header("privy-app-id", &self.config.app_id)
            .header(
                "Authorization",
                format!("Basic {}", self.basic_auth_header()),
            )
            .header("Content-Type", "application/json")
            .json(&payload)
            .send()
            .await?;

        let status = response.status();

        match status {
            StatusCode::OK | StatusCode::CREATED => {
                let wallet_resp: ServerWalletResponse = response.json().await?;

                tracing::info!(
                    wallet_id = %wallet_resp.id,
                    wallet_address = %wallet_resp.address,
                    "Server wallet created successfully"
                );

                Ok(ServerWallet {
                    id: wallet_resp.id,
                    address: wallet_resp.address,
                    chain_type: wallet_resp.chain_type,
                    created_at: wallet_resp.created_at,
                })
            }
            StatusCode::TOO_MANY_REQUESTS => {
                let retry_after = self.extract_retry_after(&response);
                tracing::warn!(retry_after, "Rate limited by Privy API");
                Err(PrivyError::RateLimited {
                    retry_after_seconds: retry_after,
                })
            }
            _ => {
                let body = response.text().await.unwrap_or_default();
                tracing::error!(
                    status = %status,
                    body = %body,
                    "Failed to create server wallet"
                );
                Err(PrivyError::ApiError {
                    status: status.as_u16(),
                    message: format!("Server wallet creation failed: {body}"),
                })
            }
        }
    }

    /// Create a server wallet that is owned by a specific Privy user.
    ///
    /// Identical to [`create_server_wallet`] except the wallet is linked to the
    /// given Privy user DID. This allows the user to export the wallet's private
    /// key via the export API. Signing authority remains with the app (Basic auth)
    /// — no user involvement is required for transactions.
    pub async fn create_server_wallet_for_user(&self, privy_user_id: &str) -> Result<ServerWallet> {
        let url = format!("{}/v1/wallets", self.config.api_url);

        tracing::info!(
            privy_user_id = %privy_user_id,
            "Creating server wallet with user owner"
        );

        // Include the authorization key as a co-signer so the server can export the wallet
        let payload = if let Some(key_id) = &self.config.authorization_key_id {
            serde_json::json!({
                "chain_type": "solana",
                "owner_id": key_id,
                // "authorization_key_ids": [key_id]
            })
        } else {
            serde_json::json!({
                "chain_type": "solana",
                "owner": { "user_id": privy_user_id }
            })
        };

        let response = self
            .http
            .post(&url)
            .header("privy-app-id", &self.config.app_id)
            .header(
                "Authorization",
                format!("Basic {}", self.basic_auth_header()),
            )
            .header("Content-Type", "application/json")
            .json(&payload)
            .send()
            .await?;

        let status = response.status();

        match status {
            StatusCode::OK | StatusCode::CREATED => {
                let wallet_resp: ServerWalletResponse = response.json().await?;

                tracing::info!(
                    privy_user_id = %privy_user_id,
                    wallet_id = %wallet_resp.id,
                    wallet_address = %wallet_resp.address,
                    has_auth_key = self.config.authorization_key_id.is_some(),
                    "Server wallet with user owner created successfully"
                );

                Ok(ServerWallet {
                    id: wallet_resp.id,
                    address: wallet_resp.address,
                    chain_type: wallet_resp.chain_type,
                    created_at: wallet_resp.created_at,
                })
            }
            StatusCode::NOT_FOUND => Err(PrivyError::UserNotFound(privy_user_id.to_string())),
            StatusCode::TOO_MANY_REQUESTS => {
                let retry_after = self.extract_retry_after(&response);
                tracing::warn!(retry_after, "Rate limited by Privy API");
                Err(PrivyError::RateLimited {
                    retry_after_seconds: retry_after,
                })
            }
            _ => {
                let body = response.text().await.unwrap_or_default();
                tracing::error!(
                    status = %status,
                    privy_user_id = %privy_user_id,
                    body = %body,
                    "Failed to create server wallet with user owner"
                );
                Err(PrivyError::ApiError {
                    status: status.as_u16(),
                    message: format!("Server wallet creation failed: {body}"),
                })
            }
        }
    }

    /// Sign and send a transaction using a server wallet.
    ///
    /// # Arguments
    ///
    /// * `wallet_id` - The server wallet ID (from create_server_wallet)
    /// * `transaction_base64` - The serialized transaction as base64
    /// * `use_mainnet` - If true, use mainnet; otherwise devnet
    ///
    /// # Returns
    ///
    /// The transaction signature
    ///
    /// # Errors
    ///
    /// - `ApiError` if signing/sending fails
    /// - `Network` for connection errors
    /// - `RateLimited` if too many requests
    pub async fn server_wallet_sign_and_send(
        &self,
        wallet_id: &str,
        transaction_base64: &str,
        use_mainnet: bool,
    ) -> Result<String> {
        // Mock signing for local testing
        if self.config.mock_signing {
            tracing::warn!(
                wallet_id = %wallet_id,
                tx_size = transaction_base64.len(),
                "MOCK SIGNING ENABLED - returning fake signature (NOT submitted to blockchain)"
            );
            // Generate a deterministic fake signature based on tx bytes
            use sha2::{Digest, Sha256};
            let mut hasher = Sha256::new();
            hasher.update(transaction_base64.as_bytes());
            hasher.update(wallet_id.as_bytes());
            let hash = hasher.finalize();
            // Convert to base58 (Solana signature format)
            let fake_sig = bs58::encode(&hash).into_string();
            return Ok(format!("MOCK_{fake_sig}"));
        }

        let url = format!("{}/v1/wallets/{}/rpc", self.config.api_url, wallet_id);

        let caip2 = if use_mainnet {
            solana_caip2::MAINNET
        } else {
            solana_caip2::DEVNET
        };

        tracing::info!(
            wallet_id = %wallet_id,
            caip2 = %caip2,
            "Signing and sending transaction with server wallet"
        );

        let payload = serde_json::json!({
            "method": "signAndSendTransaction",
            "caip2": caip2,
            "params": {
                "transaction": transaction_base64,
                "encoding": "base64"
            }
        });

        let auth_sig = self.build_authorization_signature(&url, payload.clone());

        let mut req = self
            .http
            .post(&url)
            .header("privy-app-id", &self.config.app_id)
            .header(
                "Authorization",
                format!("Basic {}", self.basic_auth_header()),
            )
            .header("Content-Type", "application/json")
            .json(&payload);

        if let Some(sig) = auth_sig {
            req = req.header("privy-authorization-signature", sig);
        }

        let response = req.send().await?;

        let status = response.status();

        match status {
            StatusCode::OK => {
                let result: serde_json::Value = response.json().await?;

                // Extract signature from response
                let signature = result
                    .get("data")
                    .and_then(|d| d.get("signature"))
                    .or_else(|| result.get("signature"))
                    .and_then(|s| s.as_str())
                    .ok_or_else(|| {
                        tracing::error!(response = ?result, "Missing signature in response");
                        PrivyError::ApiError {
                            status: 500,
                            message: "Missing signature in response".into(),
                        }
                    })?;

                tracing::info!(
                    wallet_id = %wallet_id,
                    signature = %signature,
                    "Transaction signed and sent successfully"
                );

                Ok(signature.to_string())
            }
            StatusCode::TOO_MANY_REQUESTS => {
                let retry_after = self.extract_retry_after(&response);
                tracing::warn!(retry_after, "Rate limited by Privy API");
                Err(PrivyError::RateLimited {
                    retry_after_seconds: retry_after,
                })
            }
            _ => {
                let body = response.text().await.unwrap_or_default();
                tracing::error!(
                    status = %status,
                    wallet_id = %wallet_id,
                    body = %body,
                    "Failed to sign/send transaction"
                );
                Err(PrivyError::ApiError {
                    status: status.as_u16(),
                    message: format!("Transaction signing failed: {body}"),
                })
            }
        }
    }

    /// Sign a transaction using a server wallet (without sending).
    ///
    /// # Arguments
    ///
    /// * `wallet_id` - The server wallet ID (from create_server_wallet)
    /// * `transaction_base64` - The serialized transaction as base64
    /// * `use_mainnet` - If true, use mainnet; otherwise devnet
    ///
    /// # Returns
    ///
    /// The signed transaction as base64
    ///
    /// # Errors
    ///
    /// - `ApiError` if signing fails
    /// - `Network` for connection errors
    /// - `RateLimited` if too many requests
    pub async fn server_wallet_sign(
        &self,
        wallet_id: &str,
        transaction_base64: &str,
        _use_mainnet: bool,
    ) -> Result<String> {
        let url = format!("{}/v1/wallets/{}/rpc", self.config.api_url, wallet_id);

        tracing::info!(
            wallet_id = %wallet_id,
            "Signing transaction with server wallet (sign only)"
        );

        // For server wallet signTransaction, no caip2 is needed - it's inferred from the wallet
        let payload = serde_json::json!({
            "method": "signTransaction",
            "params": {
                "transaction": transaction_base64,
                "encoding": "base64"
            }
        });

        let auth_sig = self.build_authorization_signature(&url, payload.clone());

        let mut req = self
            .http
            .post(&url)
            .header("privy-app-id", &self.config.app_id)
            .header(
                "Authorization",
                format!("Basic {}", self.basic_auth_header()),
            )
            .header("Content-Type", "application/json")
            .json(&payload);

        if let Some(sig) = auth_sig {
            req = req.header("privy-authorization-signature", sig);
        }

        let response = req.send().await?;

        let status = response.status();

        match status {
            StatusCode::OK => {
                let result: serde_json::Value = response.json().await?;

                // Extract signed transaction from response
                // Privy returns "signed_transaction" (snake_case)
                let signed_tx = result
                    .get("data")
                    .and_then(|d| d.get("signed_transaction"))
                    .or_else(|| result.get("data").and_then(|d| d.get("signedTransaction")))
                    .or_else(|| result.get("signed_transaction"))
                    .or_else(|| result.get("signedTransaction"))
                    .and_then(|s| s.as_str())
                    .ok_or_else(|| {
                        tracing::error!(response = ?result, "Missing signed_transaction in response");
                        PrivyError::ApiError {
                            status: 500,
                            message: "Missing signed_transaction in response".into(),
                        }
                    })?;

                tracing::info!(
                    wallet_id = %wallet_id,
                    "Transaction signed successfully"
                );

                Ok(signed_tx.to_string())
            }
            StatusCode::TOO_MANY_REQUESTS => {
                let retry_after = self.extract_retry_after(&response);
                tracing::warn!(retry_after, "Rate limited by Privy API");
                Err(PrivyError::RateLimited {
                    retry_after_seconds: retry_after,
                })
            }
            _ => {
                let body = response.text().await.unwrap_or_default();
                tracing::error!(
                    status = %status,
                    wallet_id = %wallet_id,
                    body = %body,
                    "Failed to sign transaction"
                );
                Err(PrivyError::ApiError {
                    status: status.as_u16(),
                    message: format!("Transaction signing failed: {body}"),
                })
            }
        }
    }

    /// Export a server wallet private key.
    ///
    /// This should only be used for explicit user-authorized export flows.
    /// The returned secret must never be logged.
    pub async fn export_server_wallet_private_key(
        &self,
        wallet_id: &str,
        recipient_public_key: &str,
    ) -> Result<HpkeExportResult> {
        if wallet_id.trim().is_empty() {
            return Err(PrivyError::InvalidRequest(
                "Wallet ID cannot be empty".to_string(),
            ));
        }
        if recipient_public_key.trim().is_empty() {
            return Err(PrivyError::InvalidRequest(
                "recipient_public_key cannot be empty".to_string(),
            ));
        }

        let url = format!("{}/v1/wallets/{}/export", self.config.api_url, wallet_id);

        tracing::info!(wallet_id = %wallet_id, "Exporting server wallet private key");

        // Build body as BTreeMap so key order is deterministic for signing
        let mut body_map: std::collections::BTreeMap<&str, serde_json::Value> =
            std::collections::BTreeMap::new();
        body_map.insert(
            "encryption_type",
            serde_json::Value::String("HPKE".to_string()),
        );
        body_map.insert(
            "recipient_public_key",
            serde_json::Value::String(recipient_public_key.to_string()),
        );

        // Sign with authorization key if configured
        let auth_sig = self.build_authorization_signature(
            &url,
            serde_json::to_value(&body_map).unwrap_or(serde_json::Value::Null),
        );
        if auth_sig.is_none() && self.config.authorization_key.is_some() {
            tracing::warn!(wallet_id = %wallet_id, "Authorization key present but signature generation failed");
        }

        let body_json = serde_json::to_value(&body_map).map_err(|e| PrivyError::ApiError {
            status: 500,
            message: format!("Failed to serialize export body: {e}"),
        })?;

        let mut req = self
            .http
            .post(&url)
            .header("privy-app-id", &self.config.app_id)
            .header(
                "Authorization",
                format!("Basic {}", self.basic_auth_header()),
            )
            .header("Content-Type", "application/json")
            .json(&body_json);

        if let Some(sig) = auth_sig {
            tracing::debug!(wallet_id = %wallet_id, "Adding privy-authorization-signature header");
            req = req.header("privy-authorization-signature", sig);
        }

        let response = req.send().await?;

        let status = response.status();
        match status {
            StatusCode::OK => {
                let body: serde_json::Value = response.json().await?;

                tracing::debug!(
                    wallet_id = %wallet_id,
                    privy_response = ?body,
                    "Raw Privy export response"
                );

                let data = body.get("data").unwrap_or(&body);

                let ciphertext = data
                    .get("ciphertext")
                    .or_else(|| data.get("encrypted_private_key"))
                    .or_else(|| data.get("encryptedPrivateKey"))
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| PrivyError::ApiError {
                        status: 500,
                        message: "Missing encrypted private key in export response".to_string(),
                    })?;

                let enc = data
                    .get("enc")
                    .or_else(|| data.get("encapsulated_key"))
                    .or_else(|| data.get("encapsulatedKey"))
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string());

                tracing::info!(
                    wallet_id = %wallet_id,
                    has_enc = enc.is_some(),
                    "Privy HPKE export fields extracted"
                );

                Ok(HpkeExportResult {
                    ciphertext: ciphertext.to_string(),
                    enc,
                })
            }
            StatusCode::NOT_FOUND => Err(PrivyError::UserNotFound(wallet_id.to_string())),
            StatusCode::TOO_MANY_REQUESTS => {
                let retry_after = self.extract_retry_after(&response);
                Err(PrivyError::RateLimited {
                    retry_after_seconds: retry_after,
                })
            }
            _ => {
                let body = response.text().await.unwrap_or_default();
                Err(PrivyError::ApiError {
                    status: status.as_u16(),
                    message: format!("Server wallet export failed: {body}"),
                })
            }
        }
    }

    /// Recursively sort all JSON object keys so the value is in RFC 8785 canonical form.
    fn sort_json_keys(value: serde_json::Value) -> serde_json::Value {
        match value {
            serde_json::Value::Object(map) => {
                let sorted: std::collections::BTreeMap<String, serde_json::Value> = map
                    .into_iter()
                    .map(|(k, v)| (k, Self::sort_json_keys(v)))
                    .collect();
                // Collect back into a serde_json::Map preserving the BTreeMap order
                serde_json::Value::Object(sorted.into_iter().collect())
            }
            serde_json::Value::Array(arr) => {
                serde_json::Value::Array(arr.into_iter().map(Self::sort_json_keys).collect())
            }
            other => other,
        }
    }

    /// Generate a `privy-authorization-signature` header value for the given POST request.
    ///
    /// Algorithm (matches Privy JS SDK):
    /// 1. Build canonical payload: `{version:1, method, url, body, headers:{privy-app-id}}` with
    ///    lexicographically sorted keys at every level (RFC 8785).
    /// 2. ECDSA-P256 sign the canonical JSON bytes (SHA-256 applied internally by the signer).
    /// 3. DER-encode the signature and base64-encode the result.
    ///
    /// Returns `None` if no authorization key is configured or if key parsing fails.
    fn build_authorization_signature(&self, url: &str, body: serde_json::Value) -> Option<String> {
        use p256::ecdsa::{signature::Signer, DerSignature, SigningKey};

        let auth_key_raw = self.config.authorization_key.as_deref()?;

        // Strip Privy-specific prefixes (e.g. "wallet-auth:", "wallet-api:")
        let auth_key_b64 = match auth_key_raw.find(':') {
            Some(pos) => &auth_key_raw[pos + 1..],
            None => auth_key_raw,
        };

        // Decode base64-encoded PKCS8 DER private key
        let key_der = BASE64.decode(auth_key_b64).ok()?;

        // Locate the 32-byte P-256 scalar in the PKCS8 DER encoding.
        // The octet-string containing the private key is prefixed with [0x04, 0x20].
        let pos = key_der.windows(2).position(|w| w == [0x04u8, 0x20u8])?;
        if pos + 34 > key_der.len() {
            tracing::warn!("Authorization key DER parsing failed: too short");
            return None;
        }
        let scalar = &key_der[pos + 2..pos + 34];

        // Construct canonical payload with lexicographically sorted keys (BTreeMap).
        let mut headers_payload: std::collections::BTreeMap<&str, serde_json::Value> =
            std::collections::BTreeMap::new();
        headers_payload.insert(
            "privy-app-id",
            serde_json::Value::String(self.config.app_id.clone()),
        );

        let mut payload: std::collections::BTreeMap<&str, serde_json::Value> =
            std::collections::BTreeMap::new();
        payload.insert("body", Self::sort_json_keys(body));
        payload.insert("headers", serde_json::to_value(headers_payload).ok()?);
        payload.insert("method", serde_json::Value::String("POST".to_string()));
        payload.insert("url", serde_json::Value::String(url.to_string()));
        payload.insert("version", serde_json::json!(1u64));

        let canonical = serde_json::to_string(&payload).ok()?;

        // Sign: p256 SigningKey::sign applies SHA-256 internally then does ECDSA-P256
        let signing_key = SigningKey::from_bytes(scalar.into()).ok()?;
        let sig: DerSignature = signing_key.sign(canonical.as_bytes());

        Some(BASE64.encode(sig.as_bytes()))
    }

    /// Generate Basic auth header value from app credentials.
    fn basic_auth_header(&self) -> String {
        let credentials = format!("{}:{}", self.config.app_id, self.config.app_secret);
        BASE64.encode(credentials.as_bytes())
    }

    /// Extract retry-after header value or use default.
    fn extract_retry_after(&self, response: &reqwest::Response) -> u64 {
        response
            .headers()
            .get("retry-after")
            .and_then(|h| h.to_str().ok())
            .and_then(|s| s.parse().ok())
            .unwrap_or(60)
    }

    /// Get the configured app ID.
    pub fn app_id(&self) -> &str {
        &self.config.app_id
    }

    /// Get the configured API URL.
    pub fn api_url(&self) -> &str {
        &self.config.api_url
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_basic_auth_header() {
        let config = PrivyConfig::new("app123", "secret456");
        let client = PrivyClient::new(config).unwrap();

        let header = client.basic_auth_header();

        // Decode and verify
        let decoded = BASE64.decode(&header).unwrap();
        let decoded_str = String::from_utf8(decoded).unwrap();
        assert_eq!(decoded_str, "app123:secret456");
    }

    #[test]
    fn test_client_creation() {
        let config = PrivyConfig::new("app", "secret");
        let client = PrivyClient::new(config).unwrap();

        assert_eq!(client.app_id(), "app");
        assert_eq!(client.api_url(), "https://api.privy.io");
    }
}
