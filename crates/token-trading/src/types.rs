//! Trading request/response types for the Phase 1 trading API.
//!
//! Phase 1: Returns unsigned transactions for frontend to sign and submit
//! Phase 2: Backend will submit transactions and broadcast optimistic updates

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

// Token creation constraints
/// Maximum length for token name
pub const MAX_TOKEN_NAME_LENGTH: usize = 15;
/// Maximum length for token symbol
pub const MAX_TOKEN_SYMBOL_LENGTH: usize = 10;
/// Minimum length for token name
pub const MIN_TOKEN_NAME_LENGTH: usize = 1;
/// Minimum length for token symbol
pub const MIN_TOKEN_SYMBOL_LENGTH: usize = 1;

/// Valid metadata URI hosts (IRYS, Arweave, and IPFS gateways)
pub const VALID_METADATA_URI_HOSTS: &[&str] = &[
    "https://gateway.irys.xyz/",
    "https://arweave.net/",
    "https://www.arweave.net/",
    // IPFS gateways (Pinata and public)
    "https://gateway.pinata.cloud/ipfs/",
    "https://ipfs.io/ipfs/",
    "https://cloudflare-ipfs.com/ipfs/",
    "https://dweb.link/ipfs/",
];

/// Side of the trade (buy or sell)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum TradeSide {
    Buy,
    Sell,
}

impl std::fmt::Display for TradeSide {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TradeSide::Buy => write!(f, "buy"),
            TradeSide::Sell => write!(f, "sell"),
        }
    }
}

/// Trade status for WebSocket events
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum TradeStatus {
    /// Trade is pending confirmation (Phase 2 optimistic update)
    Pending,
    /// Trade has been confirmed on-chain
    Confirmed,
    /// Trade failed (Phase 2 rollback required)
    Failed,
}

impl std::fmt::Display for TradeStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TradeStatus::Pending => write!(f, "pending"),
            TradeStatus::Confirmed => write!(f, "confirmed"),
            TradeStatus::Failed => write!(f, "failed"),
        }
    }
}

/// Request to execute a trade
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct TradeRequest {
    /// Frontend-generated order ID for correlation
    /// Format: hash(userAddress + tokenMint + timestamp).slice(0, 16)
    pub order_id: String,

    /// Token mint address to trade
    pub token_mint: String,

    /// Trade side (buy or sell)
    pub side: TradeSide,

    /// Amount of SOL for buy orders (mutually exclusive with amount_token)
    #[serde(default)]
    pub amount_sol: Option<String>,

    /// Amount of tokens for sell orders (mutually exclusive with amount_sol)
    #[serde(default)]
    pub amount_token: Option<String>,

    /// Slippage tolerance in basis points (e.g., 100 = 1%)
    #[serde(default = "default_slippage")]
    pub slippage_bps: u32,

    /// Priority fee in lamports (optional, uses default if not specified)
    #[serde(default)]
    pub priority_fee: Option<u64>,

    /// User's wallet address (required for transaction building)
    pub user_address: String,
}

fn default_slippage() -> u32 {
    100 // 1% default slippage
}

/// Response from trade request
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct TradeResponse {
    /// Order ID from the request
    pub order_id: String,

    /// Current status of the trade
    /// Phase 1: Always "submitted"
    /// Phase 2: "pending" for optimistic, then "confirmed" or "failed"
    pub status: String,

    /// Base64-encoded unsigned transaction for frontend to sign
    /// Phase 1: Always present
    /// Phase 2: May be None if backend submits
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unsigned_transaction: Option<String>,

    /// Transaction signature (only present after submission)
    /// Phase 1: Always None
    /// Phase 2: Present for backend-submitted transactions
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transaction_signature: Option<String>,

    /// Estimated output amount (SOL for sells, tokens for buys)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub estimated_output: Option<String>,

    /// Estimated price impact in basis points
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price_impact_bps: Option<u32>,

    /// Current price used for the trade
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price: Option<String>,
}

impl TradeResponse {
    /// Create a placeholder response for Phase 1
    pub fn placeholder(order_id: String, unsigned_tx: String) -> Self {
        Self {
            order_id,
            status: "submitted".to_string(),
            unsigned_transaction: Some(unsigned_tx),
            transaction_signature: None,
            estimated_output: None,
            price_impact_bps: None,
            price: None,
        }
    }

    /// Create an error response
    pub fn error(order_id: String, message: &str) -> Self {
        Self {
            order_id,
            status: format!("error: {message}"),
            unsigned_transaction: None,
            transaction_signature: None,
            estimated_output: None,
            price_impact_bps: None,
            price: None,
        }
    }
}

/// Trade quote request (for getting estimated output without building transaction)
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct QuoteRequest {
    /// Token mint address
    pub token_mint: String,

    /// Trade side
    pub side: TradeSide,

    /// Amount of SOL (for buy) or tokens (for sell)
    pub amount: String,
}

/// Trade quote response
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct QuoteResponse {
    /// Input amount
    pub input_amount: String,

    /// Estimated output amount
    pub output_amount: String,

    /// Current price
    pub price: String,

    /// Price impact in basis points
    pub price_impact_bps: u32,

    /// Minimum output with slippage applied
    pub minimum_output: String,

    /// Quote validity timestamp (Unix ms)
    pub valid_until: i64,
}

/// Request to create a new token with virtual pool
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateTokenRequest {
    /// Token name (e.g., "StreamCoin")
    pub name: String,

    /// Token symbol (e.g., "STRM")
    pub symbol: String,

    /// Token metadata URI (e.g., IRYS/Arweave link)
    pub uri: String,

    /// Private Stream base token amount
    pub ps_base_token_amount: u64,
}

impl CreateTokenRequest {
    /// Validate the request fields
    ///
    /// Returns Ok(()) if valid, Err with message if invalid.
    pub fn validate(&self) -> Result<(), String> {
        // Name validation
        if self.name.is_empty() {
            return Err(format!(
                "Token name cannot be empty (minimum {MIN_TOKEN_NAME_LENGTH} character)"
            ));
        }
        if self.name.len() > MAX_TOKEN_NAME_LENGTH {
            return Err(format!(
                "Token name must be at most {} characters, got {}",
                MAX_TOKEN_NAME_LENGTH,
                self.name.len()
            ));
        }

        // Symbol validation
        if self.symbol.is_empty() {
            return Err(format!(
                "Token symbol cannot be empty (minimum {MIN_TOKEN_SYMBOL_LENGTH} character)"
            ));
        }
        if self.symbol.len() > MAX_TOKEN_SYMBOL_LENGTH {
            return Err(format!(
                "Token symbol must be at most {} characters, got {}",
                MAX_TOKEN_SYMBOL_LENGTH,
                self.symbol.len()
            ));
        }

        // URI validation
        let uri_lower = self.uri.to_lowercase();
        let is_valid_uri = VALID_METADATA_URI_HOSTS
            .iter()
            .any(|host| uri_lower.starts_with(host));

        if !is_valid_uri {
            return Err(format!(
                "URI must be from one of: {}",
                VALID_METADATA_URI_HOSTS.join(", ")
            ));
        }

        Ok(())
    }
}

/// Token metadata template for IRYS upload
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TokenMetadataTemplate {
    /// Token name
    pub name: String,

    /// Token symbol
    pub symbol: String,

    /// Token description
    pub description: String,

    /// Image URI placeholder (will be replaced with actual IRYS URI)
    pub image: String,

    /// Twitter URL (optional)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub twitter: Option<String>,

    /// Website URL (optional)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub website: Option<String>,
}

/// Response from prepare-metadata endpoint
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct PrepareMetadataResponse {
    /// Base64 encoded compressed image
    pub processed_image: String,

    /// MIME type of the processed image (e.g., "image/jpeg")
    pub image_content_type: String,

    /// Size of the processed image in bytes
    pub image_size_bytes: u64,

    /// Metadata template to be uploaded to IRYS
    /// The "image" field contains a placeholder that should be replaced with actual IRYS URI
    pub metadata_template: TokenMetadataTemplate,
}

// ============================================================================
// Phase 4: Execute Trade Types
// ============================================================================

/// Minimum trade amount in lamports (0.001 SOL)
pub const MIN_TRADE_SOL: u64 = 1_000_000;

/// Maximum slippage allowed in basis points (50%)
pub const MAX_SLIPPAGE_BPS: u32 = 5000;

/// Request to execute a buy trade (SOL -> Tokens)
///
/// The user provides SOL amount and receives tokens.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct BuyRequest {
    /// Token mint address to buy
    pub token_mint: String,

    /// Amount of SOL to spend (in lamports)
    /// Must be >= MIN_TRADE_SOL (0.001 SOL)
    pub amount_sol: u64,

    /// Minimum tokens expected (from quote, for slippage protection)
    /// Trade will fail if actual output < this amount
    pub minimum_tokens_out: u64,

    /// Optional priority fee in micro-lamports per compute unit
    /// Defaults to PRIORITY_FEE_MEDIUM if not specified
    #[serde(default)]
    pub priority_fee: Option<u64>,
}

impl BuyRequest {
    /// Validate the buy request
    pub fn validate(&self) -> Result<(), String> {
        if self.amount_sol < MIN_TRADE_SOL {
            return Err(format!(
                "Minimum trade amount is {} lamports (0.001 SOL), got {}",
                MIN_TRADE_SOL, self.amount_sol
            ));
        }

        if self.token_mint.is_empty() {
            return Err("Token mint address is required".to_string());
        }

        // Validate token mint is valid base58
        if bs58::decode(&self.token_mint).into_vec().is_err() {
            return Err("Invalid token mint address format".to_string());
        }

        Ok(())
    }
}

/// Request to execute a sell trade (Tokens -> SOL)
///
/// The user provides token amount and receives SOL.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct SellRequest {
    /// Token mint address to sell
    pub token_mint: String,

    /// Amount of tokens to sell (in base units)
    pub amount_tokens: u64,

    /// Minimum SOL expected (from quote, for slippage protection)
    /// Trade will fail if actual output < this amount
    pub minimum_sol_out: u64,

    /// Optional priority fee in micro-lamports per compute unit
    #[serde(default)]
    pub priority_fee: Option<u64>,
}

impl SellRequest {
    /// Validate the sell request
    pub fn validate(&self) -> Result<(), String> {
        if self.amount_tokens == 0 {
            return Err("Token amount must be greater than 0".to_string());
        }

        if self.token_mint.is_empty() {
            return Err("Token mint address is required".to_string());
        }

        // Validate token mint is valid base58
        if bs58::decode(&self.token_mint).into_vec().is_err() {
            return Err("Invalid token mint address format".to_string());
        }

        Ok(())
    }
}

/// Response from an executed trade (buy or sell)
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ExecuteTradeResponse {
    /// Transaction signature (base58 encoded)
    pub signature: String,

    /// Actual amount received (tokens for buy, lamports for sell)
    pub amount_received: String,

    /// Actual amount spent (lamports for buy, tokens for sell)
    pub amount_spent: String,

    /// Execution price (SOL per token)
    pub price: String,

    /// Price impact in basis points
    pub price_impact_bps: u32,

    /// Transaction status ("confirmed" for Phase 4)
    pub status: String,

    /// Token mint address
    pub token_mint: String,

    /// Trade side (buy or sell)
    pub side: TradeSide,
}

impl ExecuteTradeResponse {
    /// Create a confirmed trade response
    pub fn confirmed(
        signature: String,
        amount_received: u64,
        amount_spent: u64,
        price: f64,
        price_impact_bps: u32,
        token_mint: String,
        side: TradeSide,
    ) -> Self {
        Self {
            signature,
            amount_received: amount_received.to_string(),
            amount_spent: amount_spent.to_string(),
            price: format!("{price:.10}"),
            price_impact_bps,
            status: "confirmed".to_string(),
            token_mint,
            side,
        }
    }
}

// ============================================================================
// Token Send Types
// ============================================================================

/// Request to send tokens to another wallet
///
/// This is the service-level request type. The handler-level request
/// includes an additional idempotency_key field.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct SendTokenRequest {
    /// Token mint address to send
    pub token_mint: String,

    /// Amount of tokens to send (in raw units, no decimal conversion)
    pub amount: String,

    /// Recipient Solana wallet address
    pub recipient: String,

    /// Optional priority fee in micro-lamports per compute unit
    #[serde(default)]
    pub priority_fee: Option<u64>,
}

impl SendTokenRequest {
    /// Validate the send request
    pub fn validate(&self) -> Result<(), String> {
        // Validate amount is non-zero
        let amount: u64 = self
            .amount
            .parse()
            .map_err(|_| "Invalid amount format - must be numeric string".to_string())?;

        if amount == 0 {
            return Err("Amount must be greater than 0".to_string());
        }

        // Validate token mint is valid base58
        if self.token_mint.is_empty() {
            return Err("Token mint address is required".to_string());
        }
        if bs58::decode(&self.token_mint).into_vec().is_err() {
            return Err("Invalid token mint address format".to_string());
        }

        // Validate recipient is valid base58
        if self.recipient.is_empty() {
            return Err("Recipient address is required".to_string());
        }
        if bs58::decode(&self.recipient).into_vec().is_err() {
            return Err("Invalid recipient address format".to_string());
        }

        Ok(())
    }
}

/// Response from token send operation
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SendTokenResponse {
    /// Transaction signature (base58 encoded)
    pub signature: String,

    /// Amount sent (in raw units)
    pub amount_sent: String,

    /// Token mint address
    pub token_mint: String,

    /// Recipient address
    pub recipient: String,

    /// Transaction status ("confirmed" or "pending")
    pub status: String,
}

/// Response from token creation
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct CreateTokenResponse {
    /// Transaction signature
    pub signature: String,

    /// Token mint address (will have "stm" suffix)
    pub token_mint: String,

    /// Pool address
    pub pool_address: String,

    /// Base token vault address
    pub base_vault: String,

    /// Quote token vault address (WSOL)
    pub quote_vault: String,

    /// Initial price (SOL per token)
    pub initial_price: String,

    /// Transaction status
    pub status: String,

    /// Virtual SOL reserve in lamports (optional, for transparency)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub virtual_sol_reserve: Option<String>,

    /// Virtual token reserve in base units (optional, for transparency)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub virtual_token_reserve: Option<String>,

    /// Optional locker address created post-token creation
    #[serde(skip_serializing_if = "Option::is_none")]
    pub locker_address: Option<String>,
    /// Optional escrow address associated with the locker
    #[serde(skip_serializing_if = "Option::is_none")]
    pub escrow_address: Option<String>,
    /// Optional escrow ATA for the base mint
    #[serde(skip_serializing_if = "Option::is_none")]
    pub escrow_ata: Option<String>,

    /// Warnings about non-critical issues (e.g., DB storage failed but tx confirmed)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub warnings: Option<Vec<String>>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_trade_side_serialization() {
        assert_eq!(serde_json::to_string(&TradeSide::Buy).unwrap(), "\"buy\"");
        assert_eq!(serde_json::to_string(&TradeSide::Sell).unwrap(), "\"sell\"");
    }

    #[test]
    fn test_trade_status_display() {
        assert_eq!(TradeStatus::Pending.to_string(), "pending");
        assert_eq!(TradeStatus::Confirmed.to_string(), "confirmed");
        assert_eq!(TradeStatus::Failed.to_string(), "failed");
    }

    #[test]
    fn test_create_token_request_validation_valid() {
        let request = CreateTokenRequest {
            name: "TestToken".to_string(),
            symbol: "TEST".to_string(),
            uri: "https://gateway.irys.xyz/abc123".to_string(),
            ps_base_token_amount: 1000000000,
        };
        assert!(request.validate().is_ok());
    }

    #[test]
    fn test_create_token_request_validation_empty_name() {
        let request = CreateTokenRequest {
            name: "".to_string(),
            symbol: "TEST".to_string(),
            uri: "https://gateway.irys.xyz/abc123".to_string(),
            ps_base_token_amount: 1000000000,
        };
        let result = request.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("empty"));
    }

    #[test]
    fn test_create_token_request_validation_name_too_long() {
        let request = CreateTokenRequest {
            name: "ThisNameIsTooLongForToken".to_string(), // 25 chars, max is 15
            symbol: "TEST".to_string(),
            uri: "https://gateway.irys.xyz/abc123".to_string(),
            ps_base_token_amount: 1000000000,
        };
        let result = request.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("at most"));
    }

    #[test]
    fn test_create_token_request_validation_empty_symbol() {
        let request = CreateTokenRequest {
            name: "TestToken".to_string(),
            symbol: "".to_string(),
            uri: "https://gateway.irys.xyz/abc123".to_string(),
            ps_base_token_amount: 1000000000,
        };
        let result = request.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("symbol"));
    }

    #[test]
    fn test_create_token_request_validation_symbol_too_long() {
        let request = CreateTokenRequest {
            name: "TestToken".to_string(),
            symbol: "VERYLONGSYMBOL".to_string(), // 14 chars, max is 10
            uri: "https://gateway.irys.xyz/abc123".to_string(),
            ps_base_token_amount: 1000000000,
        };
        let result = request.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("at most"));
    }

    #[test]
    fn test_create_token_request_validation_invalid_uri() {
        let request = CreateTokenRequest {
            name: "TestToken".to_string(),
            symbol: "TEST".to_string(),
            uri: "https://example.com/metadata.json".to_string(),
            ps_base_token_amount: 1000000000,
        };
        let result = request.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("URI must be from"));
    }

    #[test]
    fn test_create_token_request_validation_arweave_uri() {
        let request = CreateTokenRequest {
            name: "TestToken".to_string(),
            symbol: "TEST".to_string(),
            uri: "https://arweave.net/abc123".to_string(),
            ps_base_token_amount: 1000000000,
        };
        assert!(request.validate().is_ok());
    }

    #[test]
    fn test_create_token_request_validation_max_lengths() {
        // Test exactly at max lengths
        let request = CreateTokenRequest {
            name: "A".repeat(MAX_TOKEN_NAME_LENGTH),
            symbol: "B".repeat(MAX_TOKEN_SYMBOL_LENGTH),
            uri: "https://gateway.irys.xyz/test".to_string(),
            ps_base_token_amount: 1000000000,
        };
        assert!(request.validate().is_ok());

        // Test one over max
        let request_name_over = CreateTokenRequest {
            name: "A".repeat(MAX_TOKEN_NAME_LENGTH + 1),
            symbol: "TEST".to_string(),
            uri: "https://gateway.irys.xyz/test".to_string(),
            ps_base_token_amount: 1000000000,
        };
        assert!(request_name_over.validate().is_err());

        let request_symbol_over = CreateTokenRequest {
            name: "Test".to_string(),
            symbol: "B".repeat(MAX_TOKEN_SYMBOL_LENGTH + 1),
            uri: "https://gateway.irys.xyz/test".to_string(),
            ps_base_token_amount: 1000000000,
        };
        assert!(request_symbol_over.validate().is_err());
    }

    // Phase 4 Buy/Sell tests

    #[test]
    fn test_buy_request_validation_valid() {
        let request = BuyRequest {
            token_mint: "7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU".to_string(),
            amount_sol: 1_000_000_000, // 1 SOL
            minimum_tokens_out: 32_000_000_000,
            priority_fee: Some(10_000),
        };
        assert!(request.validate().is_ok());
    }

    #[test]
    fn test_buy_request_validation_below_minimum() {
        let request = BuyRequest {
            token_mint: "7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU".to_string(),
            amount_sol: 100_000, // 0.0001 SOL - below minimum
            minimum_tokens_out: 3_200_000,
            priority_fee: None,
        };
        let result = request.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("Minimum trade amount"));
    }

    #[test]
    fn test_buy_request_validation_empty_mint() {
        let request = BuyRequest {
            token_mint: "".to_string(),
            amount_sol: 1_000_000_000,
            minimum_tokens_out: 32_000_000_000,
            priority_fee: None,
        };
        let result = request.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("required"));
    }

    #[test]
    fn test_buy_request_validation_invalid_mint_format() {
        let request = BuyRequest {
            token_mint: "invalid-not-base58!!!".to_string(),
            amount_sol: 1_000_000_000,
            minimum_tokens_out: 32_000_000_000,
            priority_fee: None,
        };
        let result = request.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("Invalid token mint"));
    }

    #[test]
    fn test_sell_request_validation_valid() {
        let request = SellRequest {
            token_mint: "7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU".to_string(),
            amount_tokens: 32_000_000_000,
            minimum_sol_out: 900_000_000, // 0.9 SOL
            priority_fee: Some(10_000),
        };
        assert!(request.validate().is_ok());
    }

    #[test]
    fn test_sell_request_validation_zero_tokens() {
        let request = SellRequest {
            token_mint: "7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU".to_string(),
            amount_tokens: 0,
            minimum_sol_out: 0,
            priority_fee: None,
        };
        let result = request.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("greater than 0"));
    }

    #[test]
    fn test_execute_trade_response_confirmed() {
        let response = ExecuteTradeResponse::confirmed(
            "5VuW...sig".to_string(),
            32_000_000_000,
            1_000_000_000,
            0.00003125,
            150,
            "7xK...mint".to_string(),
            TradeSide::Buy,
        );

        assert_eq!(response.status, "confirmed");
        assert_eq!(response.amount_received, "32000000000");
        assert_eq!(response.amount_spent, "1000000000");
        assert!(response.price.starts_with("0.0000"));
        assert_eq!(response.price_impact_bps, 150);
        assert_eq!(response.side, TradeSide::Buy);
    }

    #[test]
    fn test_min_trade_constants() {
        assert_eq!(MIN_TRADE_SOL, 1_000_000); // 0.001 SOL
        assert_eq!(MAX_SLIPPAGE_BPS, 5000); // 50%
    }

    // SendTokenRequest tests

    #[test]
    fn test_send_token_request_validation_valid() {
        let request = SendTokenRequest {
            token_mint: "7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU".to_string(),
            amount: "1000000".to_string(),
            recipient: "9WzDXwBbmkg8ZTbNMqUxvQRAyrZzDsGYdLVL9zYtAWWM".to_string(),
            priority_fee: Some(10_000),
        };
        assert!(request.validate().is_ok());
    }

    #[test]
    fn test_send_token_request_validation_zero_amount() {
        let request = SendTokenRequest {
            token_mint: "7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU".to_string(),
            amount: "0".to_string(),
            recipient: "9WzDXwBbmkg8ZTbNMqUxvQRAyrZzDsGYdLVL9zYtAWWM".to_string(),
            priority_fee: None,
        };
        let result = request.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("greater than 0"));
    }

    #[test]
    fn test_send_token_request_validation_invalid_amount() {
        let request = SendTokenRequest {
            token_mint: "7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU".to_string(),
            amount: "not-a-number".to_string(),
            recipient: "9WzDXwBbmkg8ZTbNMqUxvQRAyrZzDsGYdLVL9zYtAWWM".to_string(),
            priority_fee: None,
        };
        let result = request.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("Invalid amount"));
    }

    #[test]
    fn test_send_token_request_validation_empty_mint() {
        let request = SendTokenRequest {
            token_mint: "".to_string(),
            amount: "1000000".to_string(),
            recipient: "9WzDXwBbmkg8ZTbNMqUxvQRAyrZzDsGYdLVL9zYtAWWM".to_string(),
            priority_fee: None,
        };
        let result = request.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("Token mint"));
    }

    #[test]
    fn test_send_token_request_validation_invalid_mint() {
        let request = SendTokenRequest {
            token_mint: "invalid-not-base58!!!".to_string(),
            amount: "1000000".to_string(),
            recipient: "9WzDXwBbmkg8ZTbNMqUxvQRAyrZzDsGYdLVL9zYtAWWM".to_string(),
            priority_fee: None,
        };
        let result = request.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("Invalid token mint"));
    }

    #[test]
    fn test_send_token_request_validation_empty_recipient() {
        let request = SendTokenRequest {
            token_mint: "7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU".to_string(),
            amount: "1000000".to_string(),
            recipient: "".to_string(),
            priority_fee: None,
        };
        let result = request.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("Recipient"));
    }

    #[test]
    fn test_send_token_request_validation_invalid_recipient() {
        let request = SendTokenRequest {
            token_mint: "7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU".to_string(),
            amount: "1000000".to_string(),
            recipient: "invalid-not-base58!!!".to_string(),
            priority_fee: None,
        };
        let result = request.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("Invalid recipient"));
    }
}
