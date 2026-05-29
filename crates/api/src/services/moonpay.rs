//! MoonPay integration service for fiat-to-crypto on-ramp.
//!
//! Provides:
//! - URL signing (HMAC-SHA256) for secure widget URLs
//! - Transaction status fetching from MoonPay API
//! - Webhook signature verification

use base64::{engine::general_purpose::STANDARD as BASE64_STANDARD, Engine};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use thiserror::Error;
use url::form_urlencoded;
use url::Url;
use utoipa::ToSchema;

use crate::config::MoonPayConfig;
use crate::middleware::AuthenticatedUser;

type HmacSha256 = Hmac<Sha256>;

/// Errors that can occur during MoonPay operations
#[derive(Debug, Error)]
pub enum MoonPayError {
    /// Invalid URL provided for signing
    #[error("Invalid URL: {0}")]
    InvalidUrl(String),

    /// Configuration error
    #[error("Configuration error: {0}")]
    Configuration(String),

    /// Network error communicating with MoonPay API
    #[error("Network error: {0}")]
    Network(String),

    /// Transaction not found
    #[error("Transaction not found: {0}")]
    NotFound(String),

    /// API error from MoonPay
    #[error("MoonPay API error (status {status}): {message}")]
    ApiError { status: u16, message: String },

    /// User not authorized to access resource
    #[error("Forbidden: {0}")]
    Forbidden(String),

    /// Error parsing response
    #[error("Parse error: {0}")]
    ParseError(String),

    /// Invalid signature
    #[error("Invalid signature: {0}")]
    InvalidSignature(String),

    /// Webhook not configured
    #[error("Webhook not configured")]
    WebhookNotConfigured,
}

/// Request to sign a MoonPay widget URL
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct SignUrlRequest {
    /// The MoonPay widget URL to sign
    pub url: String,
}

/// Response containing the signed URL
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SignedUrlResponse {
    /// The HMAC signature (base64 encoded)
    pub signature: String,
    /// The complete signed URL ready to use
    pub signed_url: String,
}

/// MoonPay transaction from API
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MoonPayTransaction {
    /// Transaction ID
    pub id: String,
    /// Status: "pending", "waitingAuthorization", "completed", "failed"
    pub status: String,
    /// External customer ID (our user_id)
    pub external_customer_id: Option<String>,
    /// Base currency amount
    #[serde(default)]
    pub base_currency_amount: Option<f64>,
    /// Base currency code
    #[serde(default)]
    pub base_currency_code: Option<String>,
    /// Quote currency amount (crypto)
    #[serde(default)]
    pub quote_currency_amount: Option<f64>,
    /// Quote currency code (crypto symbol)
    #[serde(default)]
    pub quote_currency_code: Option<String>,
    /// Wallet address
    #[serde(default)]
    pub wallet_address: Option<String>,
    /// Created timestamp
    #[allow(dead_code)]
    pub created_at: Option<String>,
    /// Updated timestamp
    pub updated_at: Option<String>,
}

/// Simplified transaction status for API response
#[derive(Debug, Clone, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TransactionStatus {
    /// Transaction ID
    pub transaction_id: String,
    /// Status: "pending", "completed", "failed", etc.
    pub status: String,
    /// Fiat amount
    pub fiat_amount: Option<f64>,
    /// Fiat currency code
    pub fiat_currency: Option<String>,
    /// Crypto amount received
    pub crypto_amount: Option<f64>,
    /// Crypto currency code
    pub crypto_currency: Option<String>,
    /// Destination wallet address
    pub wallet_address: Option<String>,
    /// Timestamp of last update
    pub updated_at: Option<String>,
}

impl From<MoonPayTransaction> for TransactionStatus {
    fn from(tx: MoonPayTransaction) -> Self {
        Self {
            transaction_id: tx.id,
            status: tx.status,
            fiat_amount: tx.base_currency_amount,
            fiat_currency: tx.base_currency_code,
            crypto_amount: tx.quote_currency_amount,
            crypto_currency: tx.quote_currency_code,
            wallet_address: tx.wallet_address,
            updated_at: tx.updated_at,
        }
    }
}

/// MoonPay webhook payload
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct WebhookPayload {
    /// Event type
    #[serde(rename = "type")]
    pub event_type: String,
    /// Event data (transaction object)
    #[schema(value_type = serde_json::Value)]
    pub data: serde_json::Value,
}

/// MoonPay client for widget URL signing and API operations
pub struct MoonPayClient {
    config: MoonPayConfig,
    http: reqwest::Client,
}

impl MoonPayClient {
    /// Create a new MoonPay client
    pub fn new(config: MoonPayConfig) -> Self {
        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .expect("Failed to create HTTP client");

        Self { config, http }
    }

    /// Create a client from environment variables
    pub fn from_env() -> Result<Self, MoonPayError> {
        let config =
            MoonPayConfig::from_env().map_err(|e| MoonPayError::Configuration(e.to_string()))?;
        Ok(Self::new(config))
    }

    /// Get the environment (sandbox/production)
    pub fn environment(&self) -> &str {
        &self.config.environment
    }

    /// Sign a MoonPay widget URL
    ///
    /// Security requirements:
    /// 1. URL must be HTTPS
    /// 2. Host must be buy.moonpay.com or buy-sandbox.moonpay.com
    /// 3. apiKey must match configured public key
    /// 4. externalCustomerId (if present) must match user_id
    /// 5. walletAddress or walletAddresses must match user's wallet
    /// 6. At least one wallet param is required
    pub fn sign_url(
        &self,
        url_str: &str,
        user: &AuthenticatedUser,
    ) -> Result<SignedUrlResponse, MoonPayError> {
        if user.wallet_address.is_empty() {
            return Err(MoonPayError::Forbidden(
                "User has no wallet address configured".into(),
            ));
        }

        // 1. Parse and validate URL structure
        let parsed = Url::parse(url_str)
            .map_err(|e| MoonPayError::InvalidUrl(format!("Invalid URL: {e}")))?;

        if parsed.scheme() != "https" {
            return Err(MoonPayError::InvalidUrl("URL must use HTTPS".into()));
        }

        let host = parsed
            .host_str()
            .ok_or_else(|| MoonPayError::InvalidUrl("Missing host".into()))?;

        let valid_hosts = self.config.valid_widget_hosts();
        if !valid_hosts.contains(&host) {
            return Err(MoonPayError::InvalidUrl(format!(
                "Invalid host: {host}. Expected one of: {valid_hosts:?}"
            )));
        }

        // Reject URLs with userinfo or explicit port
        if !parsed.username().is_empty() || parsed.port().is_some() {
            return Err(MoonPayError::InvalidUrl(
                "URL must not have userinfo or port".into(),
            ));
        }

        // 2. Parse query params (percent-decoded)
        let query_pairs: Vec<(String, String)> = parsed
            .query_pairs()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();

        // 3. Validate apiKey matches configured public key
        let api_key = query_pairs
            .iter()
            .find(|(k, _)| k == "apiKey")
            .map(|(_, v)| v.as_str());
        if api_key != Some(self.config.public_key.as_str()) {
            return Err(MoonPayError::InvalidUrl(
                "apiKey does not match configured public key".into(),
            ));
        }

        // 4. Validate externalCustomerId if present
        if let Some((_, existing_id)) = query_pairs.iter().find(|(k, _)| k == "externalCustomerId")
        {
            if existing_id != &user.user_id.to_string() {
                return Err(MoonPayError::InvalidUrl(
                    "externalCustomerId does not match authenticated user".into(),
                ));
            }
        }

        // 5. Validate wallet address (EXACT MATCH required)
        let single_wallet = query_pairs.iter().find(|(k, _)| k == "walletAddress");
        let multi_wallet = query_pairs.iter().find(|(k, _)| k == "walletAddresses");

        match (single_wallet, multi_wallet) {
            (Some((_, addr)), None) => {
                // Single wallet: exact match required
                if addr != &user.wallet_address {
                    return Err(MoonPayError::InvalidUrl(
                        "walletAddress does not match authenticated user's wallet".into(),
                    ));
                }
            }
            (None, Some((_, json_str))) => {
                // Multiple wallets (JSON): parse and validate
                let wallet_map: serde_json::Value = serde_json::from_str(json_str)
                    .map_err(|_| MoonPayError::InvalidUrl("Invalid walletAddresses JSON".into()))?;

                // For SOL, check the sol key matches user's wallet
                if let Some(sol_addr) = wallet_map.get("sol").and_then(|v| v.as_str()) {
                    if sol_addr != user.wallet_address {
                        return Err(MoonPayError::InvalidUrl(
                            "walletAddresses.sol does not match authenticated user's wallet".into(),
                        ));
                    }
                } else {
                    return Err(MoonPayError::InvalidUrl(
                        "walletAddresses must include sol address".into(),
                    ));
                }
            }
            (None, None) => {
                // No wallet param: REJECT (don't allow signing unbound URLs)
                return Err(MoonPayError::InvalidUrl(
                    "URL must include walletAddress or walletAddresses".into(),
                ));
            }
            (Some(_), Some(_)) => {
                return Err(MoonPayError::InvalidUrl(
                    "URL cannot have both walletAddress and walletAddresses".into(),
                ));
            }
        }

        // 6. Get base URL (scheme + host + path, without query)
        let base_url = format!(
            "{}://{}{}",
            parsed.scheme(),
            parsed.host_str().unwrap_or(""),
            parsed.path()
        );

        // 7. Build final query: remove existing signature, inject externalCustomerId
        let raw_query = parsed.query().unwrap_or("");
        let mut clean_query = remove_signature_param(raw_query);

        // Inject externalCustomerId if not already present
        if !query_pairs.iter().any(|(k, _)| k == "externalCustomerId") {
            if !clean_query.is_empty() {
                clean_query.push('&');
            }
            clean_query.push_str("externalCustomerId=");
            // Encode injected value to avoid invalid query strings
            let user_id_str = user.user_id.to_string();
            let encoded: String = form_urlencoded::byte_serialize(user_id_str.as_bytes()).collect();
            clean_query.push_str(&encoded);
        }

        // 8. Compute HMAC-SHA256 of "?{final_query}"
        let mut mac = HmacSha256::new_from_slice(self.config.secret_key.as_bytes())
            .map_err(|_| MoonPayError::Configuration("Invalid secret key".into()))?;
        mac.update(format!("?{clean_query}").as_bytes());
        let signature = BASE64_STANDARD.encode(mac.finalize().into_bytes());

        // 9. URL-encode signature
        let encoded_sig: String =
            url::form_urlencoded::byte_serialize(signature.as_bytes()).collect();

        // 10. Build signed URL
        let signed_url = if clean_query.is_empty() {
            format!("{base_url}?signature={encoded_sig}")
        } else {
            format!("{base_url}?{clean_query}&signature={encoded_sig}")
        };

        Ok(SignedUrlResponse {
            signature,
            signed_url,
        })
    }

    /// Get transaction status from MoonPay API
    ///
    /// Verifies ownership via externalCustomerId before returning data.
    pub async fn get_transaction(
        &self,
        transaction_id: &str,
        user_id: &str,
    ) -> Result<TransactionStatus, MoonPayError> {
        let url = format!("{}/v1/transactions/{}", self.config.api_url, transaction_id);

        // MoonPay auth header varies between products/environments. We try the most commonly
        // documented formats without ever placing secrets in query parameters.
        let response = {
            let r = self
                .http
                .get(&url)
                .header(
                    "Authorization",
                    format!("Api-Key {}", self.config.secret_key),
                )
                .send()
                .await
                .map_err(|e| MoonPayError::Network(e.to_string()))?;

            if r.status() == reqwest::StatusCode::UNAUTHORIZED {
                self.http
                    .get(&url)
                    .header(
                        "Authorization",
                        format!("Bearer {}", self.config.secret_key),
                    )
                    .send()
                    .await
                    .map_err(|e| MoonPayError::Network(e.to_string()))?
            } else {
                r
            }
        };

        let status = response.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Err(MoonPayError::NotFound(transaction_id.to_string()));
        }
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(MoonPayError::ApiError {
                status: status.as_u16(),
                message: body,
            });
        }

        let transaction: MoonPayTransaction = response
            .json()
            .await
            .map_err(|e| MoonPayError::ParseError(e.to_string()))?;

        // Verify ownership via externalCustomerId
        match &transaction.external_customer_id {
            Some(external_id) if external_id == user_id => {
                // Ownership verified
                Ok(transaction.into())
            }
            Some(external_id) => {
                // Different user - forbidden
                tracing::warn!(
                    transaction_id = %transaction_id,
                    expected_user = %user_id,
                    actual_user = %external_id,
                    "Transaction ownership mismatch"
                );
                Err(MoonPayError::Forbidden(
                    "Transaction does not belong to user".into(),
                ))
            }
            None => {
                // No externalCustomerId - treat as forbidden (prevents enumeration)
                tracing::warn!(
                    transaction_id = %transaction_id,
                    user_id = %user_id,
                    "Transaction missing externalCustomerId - rejecting for security"
                );
                Err(MoonPayError::Forbidden(
                    "Cannot verify transaction ownership".into(),
                ))
            }
        }
    }

    /// Verify webhook signature
    ///
    /// MoonPay webhooks are signed with HMAC-SHA256 using the webhook secret.
    ///
    /// Supports MoonPay's `Moonpay-Signature-V2` format: `t=<unix_seconds>,s=<signature>`,
    /// where signature is computed over `{t}.{raw_body}`.
    pub fn verify_webhook_signature_v2(
        &self,
        raw_body: &[u8],
        signature_header_value: &str,
    ) -> Result<bool, MoonPayError> {
        let secret = self
            .config
            .webhook_secret
            .as_ref()
            .ok_or(MoonPayError::WebhookNotConfigured)?;

        let (timestamp, provided_sig) = parse_moonpay_signature_v2(signature_header_value)?;

        // Replay protection: reject signatures that are too old/new.
        // MoonPay docs recommend timestamped signatures; tolerance default: 5 minutes.
        const TOLERANCE_SECS: i64 = 300;
        let now_secs = chrono::Utc::now().timestamp();
        if (now_secs - timestamp).abs() > TOLERANCE_SECS {
            return Ok(false);
        }

        // Expected signature = HMAC(secret, "{t}.{raw_body}")
        let mut mac = HmacSha256::new_from_slice(secret.as_bytes())
            .map_err(|_| MoonPayError::Configuration("Invalid webhook secret".into()))?;
        mac.update(timestamp.to_string().as_bytes());
        mac.update(b".");
        mac.update(raw_body);
        let expected = mac.finalize().into_bytes();

        // Decode provided signature. MoonPay may provide hex or base64 (varies by integration/docs).
        let provided = decode_signature_bytes(provided_sig)?;

        // Explicit length check for clarity before constant-time comparison
        if expected.len() != provided.len() {
            return Ok(false);
        }

        // Constant-time comparison
        Ok(subtle::ConstantTimeEq::ct_eq(expected.as_ref(), provided.as_slice()).into())
    }
}

/// Remove the signature parameter from a query string
fn remove_signature_param(query: &str) -> String {
    query
        .split('&')
        .filter(|part| !part.starts_with("signature="))
        .collect::<Vec<_>>()
        .join("&")
}

fn parse_moonpay_signature_v2(header_value: &str) -> Result<(i64, &str), MoonPayError> {
    // Expected: "t=<unix_seconds>,s=<signature>" (order may vary).
    let mut t: Option<i64> = None;
    let mut s: Option<&str> = None;

    for part in header_value.split(',').map(|p| p.trim()) {
        if let Some(v) = part.strip_prefix("t=") {
            t = v.parse::<i64>().ok();
        } else if let Some(v) = part.strip_prefix("s=") {
            s = Some(v);
        }
    }

    match (t, s) {
        (Some(ts), Some(sig)) => Ok((ts, sig)),
        _ => Err(MoonPayError::InvalidSignature(
            "Invalid Moonpay-Signature-V2 header format".into(),
        )),
    }
}

fn decode_signature_bytes(sig: &str) -> Result<Vec<u8>, MoonPayError> {
    // Try hex first (common for HMAC digests), then base64 variants.
    if let Ok(bytes) = decode_hex(sig) {
        return Ok(bytes);
    }

    BASE64_STANDARD
        .decode(sig)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(sig))
        .map_err(|_| MoonPayError::InvalidSignature("Invalid signature encoding".into()))
}

fn decode_hex(s: &str) -> Result<Vec<u8>, ()> {
    let s = s.trim();
    if !s.len().is_multiple_of(2) {
        return Err(());
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    let bytes = s.as_bytes();
    for i in (0..bytes.len()).step_by(2) {
        let hi = from_hex_nibble(bytes[i])?;
        let lo = from_hex_nibble(bytes[i + 1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn from_hex_nibble(b: u8) -> Result<u8, ()> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_remove_signature_param() {
        assert_eq!(
            remove_signature_param("foo=bar&signature=abc&baz=qux"),
            "foo=bar&baz=qux"
        );
        assert_eq!(remove_signature_param("signature=abc&foo=bar"), "foo=bar");
        assert_eq!(remove_signature_param("foo=bar"), "foo=bar");
        assert_eq!(remove_signature_param("signature=abc"), "");
    }
}
