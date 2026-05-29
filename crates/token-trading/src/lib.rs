//! Token trading module for stream.fun
//!
//! Phase 1: Foundation - Database schema and core modules
//! Phase 2: Quote endpoint - Read-only price quotes
//! Phase 3: Token creation - Create tokens via API
//! Phase 4: Trading - Buy/sell with server wallet signing

pub mod ata;
pub mod client;
pub mod convert;
pub mod error;
pub mod instructions;
pub mod pda;
pub mod pool;
pub mod priority_fee;
pub mod program;
pub mod service;
pub mod types;

// ============================================================================
// Reserve Constants
// ============================================================================

/// Default initial virtual SOL reserve in lamports (30 SOL)
pub const DEFAULT_VIRTUAL_SOL_RESERVE: i64 = 30_000_000_000;

/// Default initial virtual token reserve with 6 decimals (1 billion tokens)
pub const DEFAULT_VIRTUAL_TOKEN_RESERVE: i64 = 1_000_000_000_000_000;

/// Default priority fee in lamports
pub const DEFAULT_PRIORITY_FEE: u64 = 10_000;

/// Transaction confirmation timeout in seconds
pub const CONFIRMATION_TIMEOUT_SECS: u64 = 30;

// ============================================================================
// Helper Functions
// ============================================================================

/// Calculate initial price from reserves (SOL per token)
///
/// Formula: sol_reserve / token_reserve
/// Result: 30_000_000_000 / 1_000_000_000_000_000 = 0.00003
pub fn calculate_initial_price(sol_reserve: i64, token_reserve: i64) -> f64 {
    if token_reserve == 0 {
        return 0.0;
    }
    (sol_reserve as f64) / (token_reserve as f64)
}

// ============================================================================
// Re-exports
// ============================================================================

// Re-export Solana types for convenience (avoids direct solana_sdk dependency in consumers)
pub use solana_sdk::pubkey::Pubkey;

// Re-export main types for convenience
pub use ata::{
    build_create_ata_idempotent_instruction, check_and_prepare_token_ata,
    check_and_prepare_wsol_ata, get_token_ata_address, get_wsol_ata_address,
};
pub use client::{
    BroadcastAttemptResult, BroadcastRailOrdering, BroadcastResult, ConfirmationObservation,
    SolanaClient, SolanaClientConfig,
};
pub use error::TradingError;
pub use instructions::{
    build_initialize_user_token_account_instruction, build_swap_instruction,
    build_swap_instruction_with_derived_vaults, burn_sticker_instruction, buy_sticker_instruction,
    claim_creator_trading_fee_instruction, create_gift_vault_instruction,
    create_sticker_collection_instruction, derive_gift_vault_pda, derive_sticker_collection_pda,
    initialize_virtual_pool_with_token2022, redeem_base_mint_instruction,
    transfer_amount_instruction, update_ps_base_amount_instruction,
    update_sticker_collection_price_instruction, CreateStickerCollectionParams,
    InitializePoolParameters, SwapParameters, TradeDirection, SWAP_DISCRIMINATOR,
};
pub use pda::{
    derive_associated_token_address, derive_associated_token_address_spl, derive_base_vault,
    derive_event_authority, derive_quote_vault, derive_user_token_account_pda,
    derive_virtual_pool_metadata,
};
pub use pool::VirtualPool;
pub use priority_fee::{
    build_create_token_priority_fee_instructions, build_priority_fee_instructions,
    build_send_priority_fee_instructions, build_swap_priority_fee_instructions,
    calculate_priority_fee, estimate_priority_fee_cost, split_stm_priority_fee_budget,
    CongestionMode, PriorityFeeCluster, PriorityFeeTier, StmPriorityFeePlan,
    StmPriorityFeePolicyInput, PRIORITY_FEE_HIGH, PRIORITY_FEE_LOW, PRIORITY_FEE_MAX,
    PRIORITY_FEE_MEDIUM, SEND_COMPUTE_UNIT_LIMIT, SWAP_COMPUTE_UNIT_LIMIT,
};
pub use program::*;
pub use service::{
    PreparedStmBuildCache, TradingService, TradingServiceConfig, ValidatedPoolSnapshot,
};
pub use types::{
    BuyRequest, CreateTokenRequest, CreateTokenResponse, ExecuteTradeResponse,
    PrepareMetadataResponse, QuoteRequest, QuoteResponse, SellRequest, SendTokenRequest,
    SendTokenResponse, TokenMetadataTemplate, TradeRequest, TradeResponse, TradeSide, TradeStatus,
    MAX_SLIPPAGE_BPS, MAX_TOKEN_NAME_LENGTH, MAX_TOKEN_SYMBOL_LENGTH, MIN_TOKEN_NAME_LENGTH,
    MIN_TOKEN_SYMBOL_LENGTH, MIN_TRADE_SOL, VALID_METADATA_URI_HOSTS,
};
