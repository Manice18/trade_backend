//! Types for Privy API requests and responses.

use chrono::Utc;
use serde::{Deserialize, Serialize};

/// Claims extracted from a verified Privy access token.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrivyTokenClaims {
    /// Privy user ID (e.g., "did:privy:abc123")
    pub sub: String,

    /// App ID this token was issued for
    pub aud: String,

    /// Issuer - always "privy.io"
    pub iss: String,

    /// Expiration timestamp (Unix seconds)
    #[serde(default)]
    pub exp: i64,

    /// Issued at timestamp (Unix seconds)
    #[serde(default)]
    pub iat: i64,

    /// Session ID (optional)
    #[serde(default)]
    pub sid: Option<String>,
}

impl PrivyTokenClaims {
    /// Check if the token has expired
    pub fn is_expired(&self) -> bool {
        if self.exp == 0 {
            // If exp wasn't set (from verify endpoint), assume not expired
            return false;
        }
        let now = Utc::now().timestamp();
        self.exp < now
    }

    /// Get the Privy user ID
    pub fn privy_user_id(&self) -> &str {
        &self.sub
    }
}

/// Full user information from Privy API.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrivyUser {
    /// Privy user ID
    pub id: String,

    /// When the user was created (Unix timestamp)
    #[serde(default)]
    pub created_at: Option<i64>,

    /// All accounts linked to this user (wallets, email, social, etc.)
    #[serde(default)]
    pub linked_accounts: Vec<PrivyLinkedAccount>,
}

impl PrivyUser {
    /// Get the embedded Privy wallet if it exists.
    ///
    /// Returns the first Solana embedded wallet with `wallet_client == "privy"`.
    /// If no explicit Solana chain is present, falls back to legacy embedded
    /// wallet entries with no `chain_type` populated.
    pub fn embedded_wallet(&self) -> Option<&PrivyLinkedAccount> {
        // Preferred: explicit Solana embedded wallet
        if let Some(wallet) = self.linked_accounts.iter().find(|a| {
            a.account_type == "wallet"
                && a.wallet_client.as_deref() == Some("privy")
                && a.chain_type.as_deref() == Some("solana")
        }) {
            return Some(wallet);
        }

        // Backward-compatible fallback: embedded wallet with missing chain_type
        self.linked_accounts.iter().find(|a| {
            a.account_type == "wallet"
                && a.wallet_client.as_deref() == Some("privy")
                && a.chain_type.is_none()
        })
    }

    /// Check if user has delegated their embedded wallet.
    pub fn is_delegated(&self) -> bool {
        self.embedded_wallet()
            .and_then(|w| w.delegated)
            .unwrap_or(false)
    }

    /// Get the wallet address if embedded wallet exists.
    pub fn wallet_address(&self) -> Option<&str> {
        self.embedded_wallet().and_then(|w| w.address.as_deref())
    }

    /// Get the wallet ID (used for Privy API calls) if embedded wallet exists.
    pub fn wallet_id(&self) -> Option<&str> {
        self.embedded_wallet().and_then(|w| w.id.as_deref())
    }

    /// Get the user's email if linked.
    /// Checks multiple sources in priority order:
    /// 1. Direct email account (address field)
    /// 2. Direct email account (email field fallback)
    /// 3. Google OAuth account
    /// 4. Apple OAuth account
    /// 5. Any other account with email field
    pub fn email(&self) -> Option<&str> {
        // Priority 1 & 2: Direct email account
        if let Some(email_account) = self
            .linked_accounts
            .iter()
            .find(|a| a.account_type == "email")
        {
            if let Some(addr) = email_account.address.as_deref() {
                return Some(addr);
            }
            if let Some(email) = email_account.email.as_deref() {
                return Some(email);
            }
        }

        // Priority 3: Google OAuth
        if let Some(google) = self
            .linked_accounts
            .iter()
            .find(|a| a.account_type == "google_oauth")
        {
            if let Some(email) = google.email.as_deref() {
                return Some(email);
            }
        }

        // Priority 4: Apple OAuth
        if let Some(apple) = self
            .linked_accounts
            .iter()
            .find(|a| a.account_type == "apple_oauth")
        {
            if let Some(email) = apple.email.as_deref() {
                return Some(email);
            }
        }

        // Priority 5: Any account with email field
        self.linked_accounts.iter().find_map(|a| a.email.as_deref())
    }

    /// Get the user's phone number if linked.
    pub fn phone(&self) -> Option<&str> {
        self.linked_accounts
            .iter()
            .find(|a| a.account_type == "phone")
            .and_then(|a| a.phone_number.as_deref())
    }
}

/// A linked account on a Privy user.
///
/// Can be a wallet, email, phone, or social account.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrivyLinkedAccount {
    /// Unique ID of the linked account (used for wallet API calls)
    #[serde(default)]
    pub id: Option<String>,

    /// Account type: "wallet", "email", "phone", "google", "twitter", etc.
    #[serde(rename = "type")]
    pub account_type: String,

    /// Wallet address (for wallet accounts only)
    #[serde(default)]
    pub address: Option<String>,

    /// Chain type for wallets - "solana" or "ethereum"
    #[serde(default, alias = "chainType")]
    pub chain_type: Option<String>,

    /// Wallet client - "privy" for embedded wallets
    #[serde(default, alias = "walletClient")]
    pub wallet_client: Option<String>,

    /// Whether user has delegated this wallet to the app
    #[serde(default)]
    pub delegated: Option<bool>,

    /// Email address (for email accounts)
    #[serde(default)]
    pub email: Option<String>,

    /// Phone number (for phone accounts)
    #[serde(default, alias = "phoneNumber")]
    pub phone_number: Option<String>,

    /// When this account was verified (Unix timestamp)
    #[serde(default, alias = "verifiedAt", alias = "verified_at")]
    pub verified_at: Option<i64>,

    /// First time verification timestamp (Unix timestamp)
    #[serde(default, alias = "firstVerifiedAt", alias = "first_verified_at")]
    pub first_verified_at: Option<i64>,

    /// Latest verification timestamp (Unix timestamp)
    #[serde(default, alias = "latestVerifiedAt", alias = "latest_verified_at")]
    pub latest_verified_at: Option<i64>,
}

impl PrivyLinkedAccount {
    /// Check if this is an embedded Privy wallet
    pub fn is_embedded_wallet(&self) -> bool {
        self.account_type == "wallet" && self.wallet_client.as_deref() == Some("privy")
    }

    /// Check if this is a Solana wallet
    pub fn is_solana_wallet(&self) -> bool {
        self.account_type == "wallet" && self.chain_type.as_deref() == Some("solana")
    }
}

// Internal response types (not exported)

/// Response from Privy token verification endpoint
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
pub(crate) struct VerifyTokenResponse {
    #[serde(rename = "userId")]
    pub user_id: String,

    #[serde(rename = "appId")]
    pub app_id: String,

    #[serde(rename = "sessionId")]
    pub session_id: Option<String>,
}

/// Response from get user endpoint
#[derive(Debug, Deserialize)]
pub(crate) struct GetUserResponse {
    pub id: String,

    #[serde(alias = "createdAt", alias = "created_at", default)]
    pub created_at: Option<i64>,

    #[serde(alias = "linkedAccounts", alias = "linked_accounts", default)]
    pub linked_accounts: Vec<PrivyLinkedAccount>,
}

impl From<GetUserResponse> for PrivyUser {
    fn from(resp: GetUserResponse) -> Self {
        Self {
            id: resp.id,
            created_at: resp.created_at,
            linked_accounts: resp.linked_accounts,
        }
    }
}

/// Response from create wallet endpoint (internal)
#[derive(Debug, Deserialize)]
pub(crate) struct CreateWalletResponse {
    /// Wallet ID
    #[allow(dead_code)]
    pub id: String,
    /// Wallet address (base58 for Solana)
    pub address: String,
    /// Chain type (e.g., "solana")
    #[serde(rename = "chain_type")]
    #[allow(dead_code)]
    pub chain_type: String,
}

/// HPKE-encrypted export result from Privy's wallet export API.
///
/// HPKE (RFC 9180) cipher suite: DHKEM(P-256, HKDF-SHA256) + HKDF-SHA256 + ChaCha20-Poly1305.
/// To decrypt: use the recipient private key with `@hpke/core` or equivalent.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HpkeExportResult {
    /// AEAD ciphertext (the encrypted private key bytes + 16-byte tag).
    pub ciphertext: String,
    /// HPKE encapsulated key (`enc`): the sender's ephemeral P-256 public key (65 bytes, uncompressed).
    /// Required together with `ciphertext` to decrypt.
    pub enc: Option<String>,
}

/// A server-controlled wallet (no delegation required).
///
/// Server wallets are owned by the app and can sign transactions
/// without user interaction.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerWallet {
    /// Wallet ID (used for API calls)
    pub id: String,
    /// Wallet address (base58 for Solana)
    pub address: String,
    /// Chain type (e.g., "solana")
    pub chain_type: String,
    /// When the wallet was created (Unix timestamp ms)
    #[serde(default)]
    pub created_at: Option<i64>,
}

/// Response from server wallet creation
#[derive(Debug, Deserialize)]
pub(crate) struct ServerWalletResponse {
    /// Wallet ID
    pub id: String,
    /// Wallet address (base58 for Solana)
    pub address: String,
    /// Chain type (e.g., "solana")
    pub chain_type: String,
    /// When the wallet was created (Unix timestamp ms)
    #[serde(default)]
    pub created_at: Option<i64>,
}

/// Delegation status for tracking in our database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum DelegationStatus {
    /// User has not granted delegation
    #[default]
    None,
    /// Delegation is pending (requested but not confirmed)
    Pending,
    /// Delegation is active - app can sign on behalf of user
    Active,
    /// User has revoked delegation
    Revoked,
}

impl DelegationStatus {
    /// Get the string representation
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Pending => "pending",
            Self::Active => "active",
            Self::Revoked => "revoked",
        }
    }

    /// Parse from string
    pub fn parse_str(s: &str) -> Self {
        match s.to_lowercase().as_str() {
            "pending" => Self::Pending,
            "active" => Self::Active,
            "revoked" => Self::Revoked,
            _ => Self::None,
        }
    }

    /// Check if delegation is active
    pub fn is_active(&self) -> bool {
        matches!(self, Self::Active)
    }
}

impl std::fmt::Display for DelegationStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

impl std::str::FromStr for DelegationStatus {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self::parse_str(s))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_delegation_status_display() {
        assert_eq!(DelegationStatus::None.to_string(), "none");
        assert_eq!(DelegationStatus::Active.to_string(), "active");
    }

    #[test]
    fn test_delegation_status_parse() {
        assert_eq!(
            DelegationStatus::parse_str("active"),
            DelegationStatus::Active
        );
        assert_eq!(
            DelegationStatus::parse_str("ACTIVE"),
            DelegationStatus::Active
        );
        assert_eq!(
            DelegationStatus::parse_str("unknown"),
            DelegationStatus::None
        );
    }

    #[test]
    fn test_privy_user_methods() {
        let user = PrivyUser {
            id: "did:privy:123".into(),
            created_at: None,
            linked_accounts: vec![
                PrivyLinkedAccount {
                    id: None,
                    account_type: "wallet".into(),
                    address: Some("ABC123".into()),
                    chain_type: Some("solana".into()),
                    wallet_client: Some("privy".into()),
                    delegated: Some(true),
                    email: None,
                    phone_number: None,
                    verified_at: None,
                    first_verified_at: None,
                    latest_verified_at: None,
                },
                PrivyLinkedAccount {
                    id: None,
                    account_type: "email".into(),
                    address: Some("test@example.com".into()), // Privy returns email in address field
                    chain_type: None,
                    wallet_client: None,
                    delegated: None,
                    email: None,
                    phone_number: None,
                    verified_at: None,
                    first_verified_at: None,
                    latest_verified_at: None,
                },
            ],
        };

        assert!(user.is_delegated());
        assert_eq!(user.wallet_address(), Some("ABC123"));
        assert_eq!(user.email(), Some("test@example.com"));
    }

    #[test]
    fn test_embedded_wallet_prefers_solana() {
        let user = PrivyUser {
            id: "did:privy:123".into(),
            created_at: None,
            linked_accounts: vec![
                PrivyLinkedAccount {
                    id: Some("wallet_eth".into()),
                    account_type: "wallet".into(),
                    address: Some("ETH123".into()),
                    chain_type: Some("ethereum".into()),
                    wallet_client: Some("privy".into()),
                    delegated: Some(true),
                    email: None,
                    phone_number: None,
                    verified_at: None,
                    first_verified_at: None,
                    latest_verified_at: None,
                },
                PrivyLinkedAccount {
                    id: Some("wallet_sol".into()),
                    account_type: "wallet".into(),
                    address: Some("SOL123".into()),
                    chain_type: Some("solana".into()),
                    wallet_client: Some("privy".into()),
                    delegated: Some(true),
                    email: None,
                    phone_number: None,
                    verified_at: None,
                    first_verified_at: None,
                    latest_verified_at: None,
                },
            ],
        };

        assert_eq!(user.wallet_id(), Some("wallet_sol"));
        assert_eq!(user.wallet_address(), Some("SOL123"));
    }

    #[test]
    fn test_embedded_wallet_falls_back_when_chain_missing() {
        let user = PrivyUser {
            id: "did:privy:123".into(),
            created_at: None,
            linked_accounts: vec![PrivyLinkedAccount {
                id: Some("wallet_legacy".into()),
                account_type: "wallet".into(),
                address: Some("LEGACY123".into()),
                chain_type: None,
                wallet_client: Some("privy".into()),
                delegated: Some(false),
                email: None,
                phone_number: None,
                verified_at: None,
                first_verified_at: None,
                latest_verified_at: None,
            }],
        };

        assert_eq!(user.wallet_id(), Some("wallet_legacy"));
    }
}
