//! Solana instruction builders for stream.fun trading program.
//!
//! This module provides helpers for building instructions to interact with
//! the stream.fun on-chain program.

use borsh::{BorshDeserialize, BorshSerialize};
use solana_sdk::{
    instruction::{AccountMeta, Instruction},
    pubkey::Pubkey,
};
use spl_associated_token_account::get_associated_token_address_with_program_id;

use crate::error::TradingError;
use crate::pda::derive_user_token_account_pda;
use crate::program::*;

/// System program ID
#[allow(dead_code)]
const SYSTEM_PROGRAM_ID: Pubkey = solana_sdk::pubkey!("11111111111111111111111111111111");

fn stream_fun_program_id() -> Pubkey {
    active_stream_fun_program_id()
}

fn pool_authority_pubkey() -> Result<Pubkey, TradingError> {
    active_stream_fun_pool_authority().map_err(TradingError::Internal)
}

/// Discriminator for swap instruction (from IDL)
pub const SWAP_DISCRIMINATOR: [u8; 8] = [248, 198, 158, 145, 225, 117, 135, 200];

/// Discriminator for initialize_user_token_account instruction (from IDL)
pub const INITIALIZE_USER_TOKEN_ACCOUNT_DISCRIMINATOR: [u8; 8] =
    [227, 229, 112, 158, 27, 71, 169, 75];

/// Discriminators for gift vault instructions
pub const CREATE_GIFT_VAULT_DISCRIMINATOR: [u8; 8] = [25, 10, 75, 221, 184, 142, 122, 62];
pub const CREATE_STICKER_COLLECTION_DISCRIMINATOR: [u8; 8] = [176, 72, 14, 199, 247, 178, 120, 46];
pub const BUY_STICKER_DISCRIMINATOR: [u8; 8] = [137, 207, 182, 140, 99, 154, 222, 120];
pub const BURN_STICKER_DISCRIMINATOR: [u8; 8] = [238, 231, 211, 45, 45, 212, 165, 93];
pub const UPDATE_STICKER_COLLECTION_PRICE_DISCRIMINATOR: [u8; 8] =
    [11, 110, 48, 20, 141, 87, 34, 185];
pub const REDEEM_BASE_MINT_DISCRIMINATOR: [u8; 8] = [10, 163, 133, 24, 237, 33, 1, 45];
pub const TRANSFER_AMOUNT_DISCRIMINATOR: [u8; 8] = [217, 57, 139, 98, 106, 41, 37, 200];
pub const UPDATE_PS_BASE_AMOUNT_DISCRIMINATOR: [u8; 8] = [221, 64, 27, 148, 177, 196, 151, 47];
pub const CLAIM_CREATOR_TRADING_FEE_DISCRIMINATOR: [u8; 8] = [82, 220, 250, 189, 3, 85, 107, 45];

// Treasury ATA seed constant
pub const TREASURY_ATA_SEED: [u8; 32] = [
    69, 106, 207, 182, 205, 22, 67, 212, 44, 16, 24, 126, 5, 196, 103, 90, 179, 122, 85, 54, 185,
    93, 69, 230, 124, 2, 117, 228, 80, 118, 136, 168,
];

/// Parameters for initializing a virtual pool
#[derive(Debug, Clone, BorshSerialize, BorshDeserialize)]
pub struct InitializePoolParameters {
    /// Token name (e.g., "StreamCoin")
    pub name: String,
    /// Token symbol (e.g., "STRM")
    pub symbol: String,
    /// Token metadata URI
    pub uri: String,
    /// Private Stream base token amount
    pub ps_base_token_amount: u64,
}

/// Build the initialize_virtual_pool_with_token2022 instruction
///
/// This creates a new token (Token-2022) and initializes a virtual pool for trading.
///
/// # Arguments
///
/// * `config` - The stream.fun config account (STREAM_FUN_CONFIG)
/// * `creator` - The wallet creating the token (must sign)
/// * `base_mint` - The new token mint keypair (must sign)
/// * `pool` - The pool account keypair (must sign)
/// * `payer` - The wallet paying for account creation (must sign)
/// * `params` - Token metadata (name, symbol, uri)
///
/// # Returns
///
/// Instruction to be included in a transaction
pub fn initialize_virtual_pool_with_token2022(
    config: &Pubkey,
    creator: &Pubkey,
    base_mint: &Pubkey,
    pool: &Pubkey,
    payer: &Pubkey,
    params: InitializePoolParameters,
) -> Result<Instruction, TradingError> {
    let stream_fun_program = stream_fun_program_id();
    let pool_authority = pool_authority_pubkey()?;
    // Derive PDAs
    let (base_vault, _base_vault_bump) = derive_token_vault_pda(base_mint, pool);
    let (quote_vault, _quote_vault_bump) = derive_token_vault_pda(&QUOTE_MINT, pool);
    let (event_authority, _event_bump) = derive_event_authority_pda();

    // Build instruction data
    let mut instruction_data = Vec::new();
    instruction_data.extend_from_slice(&INITIALIZE_POOL_DISCRIMINATOR);
    params
        .serialize(&mut instruction_data)
        .map_err(|e| TradingError::Internal(format!("Failed to serialize params: {e}")))?;

    // Build accounts list
    let accounts = vec![
        AccountMeta::new_readonly(*config, false),
        AccountMeta::new_readonly(pool_authority, false),
        AccountMeta::new_readonly(*creator, true),
        AccountMeta::new(*base_mint, true),
        AccountMeta::new_readonly(QUOTE_MINT, false),
        AccountMeta::new(*pool, false),
        AccountMeta::new(base_vault, false),
        AccountMeta::new(quote_vault, false),
        AccountMeta::new(*payer, true),
        AccountMeta::new_readonly(SPL_TOKEN_PROGRAM_ID, false), // token_quote_program (regular SPL for WSOL)
        AccountMeta::new_readonly(TOKEN_2022_PROGRAM, false),   // token_program for Token-2022
        AccountMeta::new_readonly(SYSTEM_PROGRAM_ID, false),
        AccountMeta::new_readonly(event_authority, false),
        AccountMeta::new_readonly(stream_fun_program, false),
    ];

    Ok(Instruction {
        program_id: stream_fun_program,
        accounts,
        data: instruction_data,
    })
}

/// Build the create locker instruction
pub fn create_locker_instruction(
    config: &Pubkey,
    creator: &Pubkey,
    base_mint: &Pubkey,
    pool: &Pubkey,
    payer: &Pubkey,
) -> Result<Instruction, TradingError> {
    let stream_fun_program = stream_fun_program_id();
    let pool_authority = pool_authority_pubkey()?;
    // Derive PDAs
    let (base_locker, _base_locker_bump) = derive_base_locker_pda(pool);
    let (escrow, _escrow_bump) = derive_escrow_pda(&base_locker);
    let (locker_event_authority, _locker_event_authority_bump) =
        derive_locker_event_authority_pda();
    let (base_vault, _base_vault_bump) = derive_token_vault_pda(base_mint, pool);

    let escrow_ata = spl_associated_token_account::get_associated_token_address_with_program_id(
        &escrow,
        base_mint,
        &TOKEN_2022_PROGRAM_ID,
    );

    // Build instruction data with discriminator
    let mut instruction_data = Vec::new();
    // You'll need to add the correct discriminator for the create_locker instruction
    // This should be derived from the instruction name in your Anchor program
    // For example, if you have a constant like CREATE_LOCKER_DISCRIMINATOR
    instruction_data.extend_from_slice(&CREATE_LOCKER_DISCRIMINATOR);

    // Build accounts list
    let accounts = vec![
        AccountMeta {
            pubkey: *pool,
            is_signer: false,
            is_writable: true,
        },
        AccountMeta::new_readonly(*config, false),
        AccountMeta {
            pubkey: pool_authority,
            is_signer: false,
            is_writable: true,
        },
        AccountMeta {
            pubkey: base_vault,
            is_signer: false,
            is_writable: true,
        },
        AccountMeta {
            pubkey: *base_mint,
            is_signer: false,
            is_writable: true,
        },
        AccountMeta {
            pubkey: base_locker,
            is_signer: false,
            is_writable: true,
        },
        AccountMeta::new(*creator, false),
        AccountMeta {
            pubkey: escrow,
            is_signer: false,
            is_writable: true,
        },
        AccountMeta {
            pubkey: escrow_ata,
            is_signer: false,
            is_writable: true,
        },
        AccountMeta::new(*payer, true),
        AccountMeta::new_readonly(TOKEN_2022_PROGRAM, false), // token_program for Token-2022
        AccountMeta::new_readonly(LOCKER_PROGRAM_ID, false),
        AccountMeta::new_readonly(locker_event_authority, false),
        AccountMeta::new_readonly(SYSTEM_PROGRAM_ID, false),
    ];

    Ok(Instruction {
        program_id: stream_fun_program, // Your program ID
        accounts,
        data: instruction_data,
    })
}

/// Derive the token vault PDA
///
/// Used for both base and quote vaults
fn derive_token_vault_pda(mint: &Pubkey, pool: &Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(
        &[TOKEN_VAULT_SEED, mint.as_ref(), pool.as_ref()],
        &stream_fun_program_id(),
    )
}

/// Derive the event authority PDA
fn derive_event_authority_pda() -> (Pubkey, u8) {
    Pubkey::find_program_address(&[EVENT_AUTHORITY_SEED], &stream_fun_program_id())
}

/// Derive base locker
pub fn derive_base_locker_pda(pool: &Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(&[BASE_LOCKER_SEED, pool.as_ref()], &stream_fun_program_id())
}

/// Derive escrow
pub fn derive_escrow_pda(base_locker: &Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(&[ESCROW_SEED, base_locker.as_ref()], &LOCKER_PROGRAM_ID)
}

/// Derive locker event authority
pub fn derive_locker_event_authority_pda() -> (Pubkey, u8) {
    Pubkey::find_program_address(&[LOCKER_EVENT_AUTHORITY_SEED], &LOCKER_PROGRAM_ID)
}

// ============================================================================
// Swap Instruction
// ============================================================================

/// Parameters for swap instruction
#[derive(Debug, Clone, BorshSerialize, BorshDeserialize)]
pub struct SwapParameters {
    /// Amount of tokens to swap in (in base units/lamports)
    pub amount_in: u64,
    /// Minimum amount expected out (slippage protection)
    pub minimum_amount_out: u64,
}

/// Trade direction for swap operations
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TradeDirection {
    /// Buy: Quote (SOL) -> Base (Token)
    QuoteToBase,
    /// Sell: Base (Token) -> Quote (SOL)
    BaseToQuote,
}

/// Build the swap instruction for trading tokens.
///
/// This instruction swaps tokens in a virtual pool. For a buy operation,
/// the user swaps SOL (quote) for tokens (base). For a sell operation,
/// the user swaps tokens (base) for SOL (quote).
///
/// # Arguments
///
/// * `config` - The stream.fun config account (STREAM_FUN_CONFIG)
/// * `pool` - The pool address (PDA derived from config and mints)
/// * `user` - The user wallet performing the swap (must sign)
/// * `base_mint` - The token mint address (Token-2022)
/// * `user_base_ata` - User's associated token account for the token
/// * `user_quote_ata` - User's associated token account for WSOL
/// * `base_vault` - Pool's token vault
/// * `quote_vault` - Pool's WSOL vault
/// * `direction` - Trade direction (buy = QuoteToBase, sell = BaseToQuote)
/// * `params` - Swap parameters (amount_in, minimum_amount_out)
///
/// # Returns
///
/// Instruction to be included in a transaction
#[allow(clippy::too_many_arguments)]
pub fn build_swap_instruction(
    config: &Pubkey,
    pool: &Pubkey,
    user: &Pubkey,
    base_mint: &Pubkey,
    user_base_ata: &Pubkey,
    user_quote_ata: &Pubkey,
    base_vault: &Pubkey,
    quote_vault: &Pubkey,
    direction: TradeDirection,
    params: SwapParameters,
) -> Result<Instruction, TradingError> {
    let stream_fun_program = stream_fun_program_id();
    let pool_authority = pool_authority_pubkey()?;
    // Serialize instruction data
    let mut instruction_data = Vec::new();
    instruction_data.extend_from_slice(&SWAP_DISCRIMINATOR);
    params
        .serialize(&mut instruction_data)
        .map_err(|e| TradingError::Internal(format!("Failed to serialize swap params: {e}")))?;

    // Determine input/output token accounts based on trade direction
    // Buy (QuoteToBase): input = WSOL ATA, output = Token ATA
    // Sell (BaseToQuote): input = Token ATA, output = WSOL ATA
    let (input_token_account, output_token_account) = match direction {
        TradeDirection::QuoteToBase => (user_quote_ata, user_base_ata), // Buy: WSOL in, Token out
        TradeDirection::BaseToQuote => (user_base_ata, user_quote_ata), // Sell: Token in, WSOL out
    };

    // Derive event authority PDA for event emission
    let (event_authority, _) = derive_event_authority_pda();

    // Derive user token account PDA (required for swap)
    let (user_token_account, _) = derive_user_token_account_pda(user, base_mint);

    // Build accounts list following the on-chain program's SwapCtx order exactly
    // See: programs/stream-fun/src/instructions/swap/ix_swap.rs
    //
    // The #[event_cpi] macro adds eventAuthority and program accounts at the end.
    // For optional accounts in Anchor, we pass the program ID to signal None.
    //
    // Account order (must match IDL):
    //  0. pool_authority
    //  1. config
    //  2. pool
    //  3. input_token_account
    //  4. output_token_account
    //  5. base_vault
    //  6. quote_vault
    //  7. base_mint
    //  8. quote_mint
    //  9. payer
    // 10. token_base_program
    // 11. token_quote_program
    // 12. referral_token_account (optional)
    // 13. user_token_account
    // 14. staking_pool (optional)
    // 15. event_authority
    // 16. program
    let accounts = vec![
        AccountMeta::new_readonly(pool_authority, false), // 0. pool_authority
        AccountMeta::new_readonly(*config, false),        // 1. config
        AccountMeta::new(*pool, false),                   // 2. pool (writable)
        AccountMeta::new(*input_token_account, false),    // 3. input_token_account (writable)
        AccountMeta::new(*output_token_account, false),   // 4. output_token_account (writable)
        AccountMeta::new(*base_vault, false),             // 5. base_vault (writable)
        AccountMeta::new(*quote_vault, false),            // 6. quote_vault (writable)
        AccountMeta {
            pubkey: *base_mint,
            is_signer: false,
            is_writable: true,
        }, // 7. base_mint
        AccountMeta::new_readonly(QUOTE_MINT, false),     // 8. quote_mint (WSOL)
        AccountMeta::new(*user, true),                    // 9. payer (signer)
        AccountMeta::new_readonly(TOKEN_2022_PROGRAM, false), // 10. token_base_program (Token-2022)
        AccountMeta::new_readonly(SPL_TOKEN_PROGRAM_ID, false), // 11. token_quote_program (SPL)
        // 12. referral_token_account - pass program ID to signal None for optional account
        AccountMeta::new_readonly(stream_fun_program, false),
        AccountMeta::new(user_token_account, false), // 13. user_token_account (PDA)
        // 14. staking_pool - optional; pass program ID sentinel to represent None
        AccountMeta::new_readonly(stream_fun_program, false),
        AccountMeta::new_readonly(event_authority, false), // 15. event_authority (from #[event_cpi])
        AccountMeta::new_readonly(stream_fun_program, false), // 16. program (from #[event_cpi])
    ];

    Ok(Instruction {
        program_id: stream_fun_program,
        accounts,
        data: instruction_data,
    })
}

/// Helper function to build swap instruction with vault derivation.
///
/// This is a convenience wrapper that derives the vault addresses automatically.
///
/// # Arguments
///
/// * `config` - The stream.fun config account
/// * `pool` - The pool address
/// * `user` - The user wallet performing the swap
/// * `base_mint` - The token mint address
/// * `user_base_ata` - User's token ATA
/// * `user_quote_ata` - User's WSOL ATA
/// * `direction` - Trade direction (buy = QuoteToBase, sell = BaseToQuote)
/// * `params` - Swap parameters
#[allow(clippy::too_many_arguments)]
pub fn build_swap_instruction_with_derived_vaults(
    config: &Pubkey,
    pool: &Pubkey,
    user: &Pubkey,
    base_mint: &Pubkey,
    user_base_ata: &Pubkey,
    user_quote_ata: &Pubkey,
    direction: TradeDirection,
    params: SwapParameters,
) -> Result<Instruction, TradingError> {
    // Derive vault addresses
    let (base_vault, _) = derive_token_vault_pda(base_mint, pool);
    let (quote_vault, _) = derive_token_vault_pda(&QUOTE_MINT, pool);

    build_swap_instruction(
        config,
        pool,
        user,
        base_mint,
        user_base_ata,
        user_quote_ata,
        &base_vault,
        &quote_vault,
        direction,
        params,
    )
}

/// Build the initialize_user_token_account instruction
///
/// This creates a user token account PDA that is required before trading.
///
/// # Arguments
///
/// * `payer` - The user wallet creating the account (must sign)
/// * `mint` - The token mint address
///
/// # Returns
///
/// Instruction to be included in a transaction
pub fn build_initialize_user_token_account_instruction(
    payer: &Pubkey,
    mint: &Pubkey,
) -> Result<Instruction, TradingError> {
    let stream_fun_program = stream_fun_program_id();
    // Derive user token account PDA
    let (user_token_account, _) = derive_user_token_account_pda(payer, mint);

    // Build instruction data (just the discriminator, no args)
    let mut instruction_data = Vec::new();
    instruction_data.extend_from_slice(&INITIALIZE_USER_TOKEN_ACCOUNT_DISCRIMINATOR);

    // Build accounts list following the IDL order
    let accounts = vec![
        AccountMeta::new(*payer, true),          // 0. payer (signer, writable)
        AccountMeta::new_readonly(*mint, false), // 1. mint
        AccountMeta::new(user_token_account, false), // 2. user_token_account (writable, PDA)
        AccountMeta::new_readonly(SYSTEM_PROGRAM_ID, false), // 3. system_program
    ];

    Ok(Instruction {
        program_id: stream_fun_program,
        accounts,
        data: instruction_data,
    })
}

// ============================================================================
// Gift Vault Instructions
// ============================================================================

/// Parameters for creating a sticker collection
#[derive(Debug, Clone, BorshSerialize, BorshDeserialize)]
pub struct CreateStickerCollectionParams {
    pub name: String,
    pub symbol: String,
    pub uri: String,
    pub total_supply: u64,
    pub price: u64,
    pub is_one_time_use: bool,
    pub is_private_stream: bool,
}

/// Parameters for updating sticker collection price
#[derive(Debug, Clone)]
pub struct UpdateStickerCollectionPriceParams {
    pub new_price: u64,
}

impl UpdateStickerCollectionPriceParams {
    pub fn serialize(&self) -> Vec<u8> {
        self.new_price.to_le_bytes().to_vec()
    }
}

/// Parameters for buying a sticker
#[derive(Debug, Clone)]
pub struct BuyStickerParams {
    pub amount: u64,
}

/// Parameters for burning a sticker
#[derive(Debug, Clone)]
pub struct BurnStickerParams {
    pub amount: u64,
}

/// Build the create gift vault instruction
pub fn create_gift_vault_instruction(
    creator: &Pubkey,
    payer: &Pubkey,
) -> Result<Instruction, TradingError> {
    let stream_fun_program = stream_fun_program_id();
    let (gift_vault, _bump) = derive_gift_vault_pda(creator);
    let (event_authority, _event_bump) = derive_event_authority_pda();

    // Build instruction data
    let mut instruction_data = Vec::new();
    instruction_data.extend_from_slice(&CREATE_GIFT_VAULT_DISCRIMINATOR);
    // No additional parameters needed

    // Build accounts list (matching CreateGiftVault context)
    let accounts = vec![
        AccountMeta::new(gift_vault, false),                 // gift_vault
        AccountMeta::new(*creator, true),                    // creator
        AccountMeta::new(*payer, true),                      // payer
        AccountMeta::new_readonly(SYSTEM_PROGRAM_ID, false), // system_program
        AccountMeta::new_readonly(event_authority, false),   // event_authority
        AccountMeta::new_readonly(stream_fun_program, false), // program
    ];

    Ok(Instruction {
        program_id: stream_fun_program,
        accounts,
        data: instruction_data,
    })
}

/// Build the create sticker collection instruction
pub fn create_sticker_collection_instruction(
    creator: &Pubkey,
    mint: &Pubkey, // This should be a new keypair generated by the caller
    payer: &Pubkey,
    collection_count: u64,
    params: CreateStickerCollectionParams,
) -> Result<Instruction, TradingError> {
    let stream_fun_program = stream_fun_program_id();
    let (gift_vault, _vault_bump) = derive_gift_vault_pda(creator);
    let (sticker_collection, _collection_bump) =
        derive_sticker_collection_pda(&gift_vault, collection_count);
    let (event_authority, _event_bump) = derive_event_authority_pda();

    // Build instruction data
    let mut instruction_data = Vec::new();
    instruction_data.extend_from_slice(&CREATE_STICKER_COLLECTION_DISCRIMINATOR);

    // Serialize parameters directly like SwapParameters
    params
        .serialize(&mut instruction_data)
        .map_err(|e| TradingError::Internal(format!("Failed to serialize params: {e}")))?;

    // Build accounts list (matching CreateStickerCollection context)
    let accounts = vec![
        AccountMeta::new(gift_vault, false),         // gift_vault
        AccountMeta::new(sticker_collection, false), // sticker_collection
        AccountMeta::new(*mint, true),               // mint (signer)
        AccountMeta::new_readonly(*creator, true),   // creator (signer)
        AccountMeta::new(*payer, true),              // payer (signer)
        AccountMeta::new_readonly(TOKEN_2022_PROGRAM_ID, false), // token_program
        AccountMeta::new_readonly(SYSTEM_PROGRAM_ID, false), // system_program
        AccountMeta::new_readonly(event_authority, false), // event_authority
        AccountMeta::new_readonly(stream_fun_program, false), // program
    ];

    Ok(Instruction {
        program_id: stream_fun_program,
        accounts,
        data: instruction_data,
    })
}

/// Build the buy sticker instruction
pub fn buy_sticker_instruction(
    gift_vault: &Pubkey,
    sticker_collection: &Pubkey,
    mint: &Pubkey,
    buyer: &Pubkey,
    creator_token_account: &Pubkey,
    amount: u64,
) -> Result<Instruction, TradingError> {
    let stream_fun_program = stream_fun_program_id();
    let (event_authority, _event_bump) = derive_event_authority_pda();

    // Derive buyer's token account (ATA)
    let buyer_token_account =
        get_associated_token_address_with_program_id(buyer, mint, &TOKEN_2022_PROGRAM_ID);

    // Build instruction data
    let mut instruction_data = Vec::new();
    instruction_data.extend_from_slice(&BUY_STICKER_DISCRIMINATOR);

    // Serialize parameters
    instruction_data.extend_from_slice(&amount.to_le_bytes());

    // Build accounts list (matching BuySticker context)
    let accounts = vec![
        AccountMeta::new_readonly(*gift_vault, false), // gift_vault
        AccountMeta::new(*sticker_collection, false),  // sticker_collection
        AccountMeta::new(*mint, false),                // mint
        AccountMeta::new(buyer_token_account, false),  // buyer_token_account
        AccountMeta::new(*creator_token_account, false), // creator_token_account
        AccountMeta::new(*buyer, true),                // buyer (signer)
        AccountMeta::new_readonly(TOKEN_2022_PROGRAM_ID, false), // token_program
        AccountMeta::new_readonly(ASSOCIATED_TOKEN_PROGRAM_ID, false), // associated_token_program
        AccountMeta::new_readonly(SYSTEM_PROGRAM_ID, false), // system_program
        AccountMeta::new_readonly(event_authority, false), // event_authority
        AccountMeta::new_readonly(stream_fun_program, false), // program
    ];

    Ok(Instruction {
        program_id: stream_fun_program,
        accounts,
        data: instruction_data,
    })
}

/// Build the burn sticker instruction
pub fn burn_sticker_instruction(
    gift_vault: &Pubkey,
    sticker_collection: &Pubkey,
    mint: &Pubkey,
    user: &Pubkey,
    amount: u64,
) -> Result<Instruction, TradingError> {
    let stream_fun_program = stream_fun_program_id();
    let (event_authority, _event_bump) = derive_event_authority_pda();

    // Derive user's token account (ATA)
    let user_token_account =
        get_associated_token_address_with_program_id(user, mint, &TOKEN_2022_PROGRAM_ID);

    // Build instruction data
    let mut instruction_data = Vec::new();
    instruction_data.extend_from_slice(&BURN_STICKER_DISCRIMINATOR);

    // Serialize parameters
    instruction_data.extend_from_slice(&amount.to_le_bytes());

    // Build accounts list (matching BurnSticker context)
    let accounts = vec![
        AccountMeta::new_readonly(*gift_vault, false), // gift_vault
        AccountMeta::new(*sticker_collection, false),  // sticker_collection
        AccountMeta::new(*mint, false),                // mint
        AccountMeta::new(user_token_account, false),   // user_token_account
        AccountMeta::new_readonly(*user, true),        // user (signer)
        AccountMeta::new_readonly(TOKEN_2022_PROGRAM_ID, false), // token_program
        AccountMeta::new_readonly(ASSOCIATED_TOKEN_PROGRAM_ID, false), // associated_token_program
        AccountMeta::new_readonly(event_authority, false), // event_authority
        AccountMeta::new_readonly(stream_fun_program, false), // program
    ];

    Ok(Instruction {
        program_id: stream_fun_program,
        accounts,
        data: instruction_data,
    })
}

/// Build the update sticker collection price instruction
pub fn update_sticker_collection_price_instruction(
    gift_vault: &Pubkey,
    sticker_collection: &Pubkey,
    creator: &Pubkey,
    new_price: u64,
) -> Result<Instruction, TradingError> {
    let stream_fun_program = stream_fun_program_id();
    let (event_authority, _event_bump) = derive_event_authority_pda();

    // Build instruction data
    let mut instruction_data = Vec::new();
    instruction_data.extend_from_slice(&UPDATE_STICKER_COLLECTION_PRICE_DISCRIMINATOR);

    // Serialize parameters
    let params = UpdateStickerCollectionPriceParams { new_price };
    instruction_data.extend_from_slice(&params.serialize());

    // Build accounts list (matching UpdateStickerCollectionPrice context)
    let accounts = vec![
        AccountMeta::new_readonly(*gift_vault, false), // gift_vault
        AccountMeta::new(*sticker_collection, false),  // sticker_collection
        AccountMeta::new_readonly(*creator, true),     // creator (signer)
        AccountMeta::new_readonly(event_authority, false), // event_authority
        AccountMeta::new_readonly(stream_fun_program, false), // program
    ];

    Ok(Instruction {
        program_id: stream_fun_program,
        accounts,
        data: instruction_data,
    })
}

/// Build the update_ps_base_amount instruction
///
/// This updates the private stream base token amount (`ps_base_amount`) for a pool.
/// Only the token creator (pool.creator) is allowed to call this on-chain.
pub fn update_ps_base_amount_instruction(
    pool: &Pubkey,
    creator: &Pubkey,
    ps_base_amount: u64,
) -> Result<Instruction, TradingError> {
    let stream_fun_program = stream_fun_program_id();
    let (event_authority, _event_bump) = derive_event_authority_pda();

    // Build instruction data
    let mut instruction_data = Vec::new();
    instruction_data.extend_from_slice(&UPDATE_PS_BASE_AMOUNT_DISCRIMINATOR);
    instruction_data.extend_from_slice(&ps_base_amount.to_le_bytes());

    // Accounts follow the IDL for `update_ps_base_amount`
    let accounts = vec![
        AccountMeta {
            pubkey: *pool,
            is_signer: false,
            is_writable: true,
        }, // pool (writable)
        AccountMeta::new_readonly(*creator, true), // creator (signer)
        AccountMeta::new_readonly(event_authority, false), // event_authority
        AccountMeta::new_readonly(stream_fun_program, false), // program
    ];

    Ok(Instruction {
        program_id: stream_fun_program,
        accounts,
        data: instruction_data,
    })
}

/// Build the claim_creator_trading_fee instruction
///
/// This allows the token creator to claim their accumulated trading fees
/// (creator_quote_fee) from the pool.
pub fn claim_creator_trading_fee_instruction(
    pool: &Pubkey,
    base_mint: &Pubkey,
    creator: &Pubkey,
    creator_quote_fee: u64,
) -> Result<Instruction, TradingError> {
    let stream_fun_program = stream_fun_program_id();
    let pool_authority = pool_authority_pubkey()?;
    let (event_authority, _event_bump) = derive_event_authority_pda();

    // Derive vaults for base and quote
    let (base_vault, _base_vault_bump) = derive_token_vault_pda(base_mint, pool);
    let (quote_vault, _quote_vault_bump) = derive_token_vault_pda(&QUOTE_MINT, pool);

    // Derive creator token accounts (destination for base & quote)
    let token_a_account =
        get_associated_token_address_with_program_id(creator, base_mint, &TOKEN_2022_PROGRAM_ID);
    let token_b_account =
        get_associated_token_address_with_program_id(creator, &QUOTE_MINT, &SPL_TOKEN_PROGRAM_ID);

    // Build instruction data: discriminator + [base_amount, quote_amount]
    let mut instruction_data = Vec::new();
    instruction_data.extend_from_slice(&CLAIM_CREATOR_TRADING_FEE_DISCRIMINATOR);
    instruction_data.extend_from_slice(&0u64.to_le_bytes()); // base amount (we don't claim base)
    instruction_data.extend_from_slice(&creator_quote_fee.to_le_bytes()); // quote amount

    // Accounts follow the IDL for `claim_creator_trading_fee`
    let accounts = vec![
        AccountMeta::new_readonly(pool_authority, false), // pool_authority
        AccountMeta::new(*pool, false),                   // pool (writable, not signer)
        AccountMeta::new(token_a_account, false),         // token_a_account (creator base ATA)
        AccountMeta::new(token_b_account, false),         // token_b_account (creator quote ATA)
        AccountMeta::new(base_vault, false),              // base_vault (writable)
        AccountMeta::new(quote_vault, false),             // quote_vault (writable)
        AccountMeta::new_readonly(*base_mint, false),     // base_mint
        AccountMeta::new_readonly(QUOTE_MINT, false),     // quote_mint
        AccountMeta::new_readonly(*creator, true),        // creator (signer)
        AccountMeta::new_readonly(TOKEN_2022_PROGRAM_ID, false), // token_base_program
        AccountMeta::new_readonly(SPL_TOKEN_PROGRAM_ID, false), // token_quote_program
        AccountMeta::new_readonly(event_authority, false), // event_authority
        AccountMeta::new_readonly(stream_fun_program, false), // program
    ];

    Ok(Instruction {
        program_id: stream_fun_program,
        accounts,
        data: instruction_data,
    })
}

/// Parameters for transferring amount to gift vault
#[derive(Debug, Clone)]
pub struct TransferAmountParams {
    pub amount: u64,
}

impl TransferAmountParams {
    pub fn serialize(&self) -> Vec<u8> {
        self.amount.to_le_bytes().to_vec()
    }
}

/// Parameters for redeeming base mint
#[derive(Debug, Clone)]
pub struct RedeemBaseMintParams {
    pub amount: u64,
}

impl RedeemBaseMintParams {
    pub fn serialize(&self) -> Vec<u8> {
        self.amount.to_le_bytes().to_vec()
    }
}

/// Build the transfer amount instruction
/// Transfers base tokens from user to gift vault
pub fn transfer_amount_instruction(
    gift_vault: &Pubkey,
    base_mint: &Pubkey,
    user_token_account: &Pubkey,
    user: &Pubkey,
    token_program: &Pubkey,
    amount: u64,
) -> Result<Instruction, TradingError> {
    let stream_fun_program = stream_fun_program_id();
    let (event_authority, _event_bump) = derive_event_authority_pda();

    // Derive gift vault token account (destination) as an ATA for the gift vault PDA.
    // Use the passed token program so this works for Token-2022 as well.
    let gift_vault_token_account =
        get_associated_token_address_with_program_id(gift_vault, base_mint, token_program);

    // Build instruction data
    let mut instruction_data = Vec::new();
    instruction_data.extend_from_slice(&TRANSFER_AMOUNT_DISCRIMINATOR);

    // Serialize parameters
    let params = TransferAmountParams { amount };
    instruction_data.extend_from_slice(&params.serialize());

    // Build accounts list (matching TransferAmount context)
    let accounts = vec![
        AccountMeta::new_readonly(*gift_vault, false), // gift_vault
        AccountMeta::new_readonly(*base_mint, false),  // base_mint
        AccountMeta::new(*user_token_account, false),  // user_token_account (source)
        AccountMeta::new(gift_vault_token_account, false), // gift_vault_token_account (destination)
        AccountMeta::new(*user, true),                 // user (signer)
        AccountMeta::new_readonly(*token_program, false), // token_program
        AccountMeta::new_readonly(ASSOCIATED_TOKEN_PROGRAM_ID, false), // associated_token_program
        AccountMeta::new_readonly(SYSTEM_PROGRAM_ID, false), // system_program
        AccountMeta::new_readonly(event_authority, false), // event_authority
        AccountMeta::new_readonly(stream_fun_program, false), // program
    ];

    Ok(Instruction {
        program_id: stream_fun_program,
        accounts,
        data: instruction_data,
    })
}

/// Build the redeem base mint instruction
/// Redeems base tokens from gift vault: 75% to creator, 25% fee to treasury
pub fn redeem_base_mint_instruction(
    gift_vault: &Pubkey,
    base_mint: &Pubkey,
    gift_vault_token_account: &Pubkey,
    creator_token_account: &Pubkey,
    creator: &Pubkey,
    token_program: &Pubkey,
    amount: u64,
) -> Result<Instruction, TradingError> {
    let stream_fun_program = stream_fun_program_id();
    let (event_authority, _event_bump) = derive_event_authority_pda();

    // Derive treasury token account (receives 25% fee) as an ATA.
    //
    // NOTE: `TREASURY_ATA_SEED` is a 32-byte constant; treat it as the treasury authority pubkey
    // and derive its associated token account for the provided token program + mint.
    let treasury_authority = Pubkey::new_from_array(TREASURY_ATA_SEED);
    let treasury_token_account =
        get_associated_token_address_with_program_id(&treasury_authority, base_mint, token_program);

    // Build instruction data
    let mut instruction_data = Vec::new();
    instruction_data.extend_from_slice(&REDEEM_BASE_MINT_DISCRIMINATOR);

    // Serialize parameters
    let params = RedeemBaseMintParams { amount };
    instruction_data.extend_from_slice(&params.serialize());

    // Build accounts list (matching RedeemBaseMint context)
    let accounts = vec![
        AccountMeta::new_readonly(*gift_vault, false), // gift_vault
        AccountMeta::new_readonly(*base_mint, false),  // base_mint
        AccountMeta::new(*gift_vault_token_account, false), // gift_vault_token_account (source)
        AccountMeta::new(*creator_token_account, false), // creator_token_account (75% destination)
        AccountMeta::new(treasury_token_account, false), // treasury_token_account (25% fee destination)
        AccountMeta::new(*creator, true),                // creator (signer)
        AccountMeta::new_readonly(*token_program, false), // token_program
        AccountMeta::new_readonly(ASSOCIATED_TOKEN_PROGRAM_ID, false), // associated_token_program
        AccountMeta::new_readonly(SYSTEM_PROGRAM_ID, false), // system_program
        AccountMeta::new_readonly(event_authority, false), // event_authority
        AccountMeta::new_readonly(stream_fun_program, false), // program
    ];

    Ok(Instruction {
        program_id: stream_fun_program,
        accounts,
        data: instruction_data,
    })
}

/// Derive gift vault PDA
pub fn derive_gift_vault_pda(creator: &Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(
        &[GIFT_VAULT_PREFIX, creator.as_ref()],
        &stream_fun_program_id(),
    )
}

/// Derive sticker collection PDA
pub fn derive_sticker_collection_pda(gift_vault: &Pubkey, collection_count: u64) -> (Pubkey, u8) {
    Pubkey::find_program_address(
        &[
            STICKER_COLLECTION_PREFIX,
            gift_vault.as_ref(),
            &collection_count.to_le_bytes(),
        ],
        &stream_fun_program_id(),
    )
}

/// Derive the treasury token account PDA
/// This is where the protocol receives the 25% fee
pub fn derive_treasury_token_account_pda(token_program: &Pubkey, mint: &Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(
        &[&TREASURY_ATA_SEED, token_program.as_ref(), mint.as_ref()],
        &ASSOCIATED_TOKEN_PROGRAM_ID,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn test_derive_token_vault_pda() {
        let mint = Pubkey::new_unique();
        let pool = Pubkey::new_unique();

        let (vault, _bump) = derive_token_vault_pda(&mint, &pool);

        // Should be a valid pubkey
        assert_ne!(vault, Pubkey::default());

        // Should be deterministic
        let (vault2, _bump2) = derive_token_vault_pda(&mint, &pool);
        assert_eq!(vault, vault2);
    }

    #[test]
    fn test_initialize_pool_params_serialization() {
        let params = InitializePoolParameters {
            name: "Test Token".to_string(),
            symbol: "TEST".to_string(),
            uri: "https://example.com/metadata.json".to_string(),
            ps_base_token_amount: 1000000000,
        };

        let mut bytes = Vec::new();
        params.serialize(&mut bytes).unwrap();

        // Should deserialize back
        let deserialized = InitializePoolParameters::deserialize(&mut &bytes[..]).unwrap();
        assert_eq!(deserialized.name, params.name);
        assert_eq!(deserialized.symbol, params.symbol);
        assert_eq!(deserialized.uri, params.uri);
    }

    #[test]
    fn test_initialize_instruction_building() {
        let config = Pubkey::from_str("BSP3kCFJibgRDN5YKqgmngWgkykfTzxcLzmcbzyHYvXg").unwrap();
        let creator = Pubkey::new_unique();
        let base_mint = Pubkey::new_unique();
        let pool = Pubkey::new_unique();
        let payer = Pubkey::new_unique();

        let params = InitializePoolParameters {
            name: "StreamCoin".to_string(),
            symbol: "STRM".to_string(),
            uri: "https://arweave.net/metadata".to_string(),
            ps_base_token_amount: 1000000000,
        };

        let instruction = initialize_virtual_pool_with_token2022(
            &config, &creator, &base_mint, &pool, &payer, params,
        )
        .unwrap();

        // Should have correct program ID
        assert_eq!(instruction.program_id, stream_fun_program_id());

        // Should have 14 accounts
        assert_eq!(instruction.accounts.len(), 14);

        // Should have discriminator + params in data
        assert!(instruction.data.len() > 8);
        assert_eq!(&instruction.data[0..8], &INITIALIZE_POOL_DISCRIMINATOR);
    }

    #[test]
    fn test_swap_params_serialization() {
        let params = SwapParameters {
            amount_in: 1_000_000_000,        // 1 SOL
            minimum_amount_out: 900_000_000, // 0.9 tokens (10% slippage)
        };

        let mut bytes = Vec::new();
        params.serialize(&mut bytes).unwrap();

        // Should deserialize back
        let deserialized = SwapParameters::deserialize(&mut &bytes[..]).unwrap();
        assert_eq!(deserialized.amount_in, params.amount_in);
        assert_eq!(deserialized.minimum_amount_out, params.minimum_amount_out);
    }

    #[test]
    fn test_swap_instruction_building() {
        let config = Pubkey::from_str("BSP3kCFJibgRDN5YKqgmngWgkykfTzxcLzmcbzyHYvXg").unwrap();
        let pool = Pubkey::new_unique();
        let user = Pubkey::new_unique();
        let base_mint = Pubkey::new_unique();
        let user_base_ata = Pubkey::new_unique();
        let user_quote_ata = Pubkey::new_unique();
        let base_vault = Pubkey::new_unique();
        let quote_vault = Pubkey::new_unique();

        let params = SwapParameters {
            amount_in: 1_000_000_000,
            minimum_amount_out: 32_175_000_000,
        };

        // Test buy (QuoteToBase)
        let instruction = build_swap_instruction(
            &config,
            &pool,
            &user,
            &base_mint,
            &user_base_ata,
            &user_quote_ata,
            &base_vault,
            &quote_vault,
            TradeDirection::QuoteToBase,
            params.clone(),
        )
        .unwrap();

        // Should have correct program ID
        assert_eq!(instruction.program_id, stream_fun_program_id());

        // Should have 17 accounts, including referral and staking optional sentinels.
        assert_eq!(instruction.accounts.len(), 17);

        // Should have discriminator + params in data
        assert!(instruction.data.len() > 8);
        assert_eq!(&instruction.data[0..8], &SWAP_DISCRIMINATOR);

        // Verify payer (user) is a signer at position 9
        let payer_account = &instruction.accounts[9];
        assert!(payer_account.is_signer);

        // Verify account order matches SwapCtx
        assert_eq!(
            instruction.accounts[0].pubkey,
            pool_authority_pubkey().unwrap()
        ); // pool_authority
        assert_eq!(instruction.accounts[1].pubkey, config); // config
        assert_eq!(instruction.accounts[2].pubkey, pool); // pool
                                                          // For buy (QuoteToBase): input = quote (WSOL), output = base (token)
        assert_eq!(instruction.accounts[3].pubkey, user_quote_ata); // input_token_account (WSOL)
        assert_eq!(instruction.accounts[4].pubkey, user_base_ata); // output_token_account (token)
    }

    #[test]
    fn test_swap_instruction_with_derived_vaults() {
        let config = Pubkey::from_str("BSP3kCFJibgRDN5YKqgmngWgkykfTzxcLzmcbzyHYvXg").unwrap();
        let pool = Pubkey::new_unique();
        let user = Pubkey::new_unique();
        let base_mint = Pubkey::new_unique();
        let user_base_ata = Pubkey::new_unique();
        let user_quote_ata = Pubkey::new_unique();

        let params = SwapParameters {
            amount_in: 500_000_000,
            minimum_amount_out: 16_000_000_000,
        };

        let instruction = build_swap_instruction_with_derived_vaults(
            &config,
            &pool,
            &user,
            &base_mint,
            &user_base_ata,
            &user_quote_ata,
            TradeDirection::QuoteToBase, // Buy
            params,
        )
        .unwrap();

        // Should have correct program ID
        assert_eq!(instruction.program_id, stream_fun_program_id());

        // Should have 17 accounts, including referral and staking optional sentinels.
        assert_eq!(instruction.accounts.len(), 17);

        // Vault accounts should be derived from mint and pool (positions 5 and 6)
        let (expected_base_vault, _) = derive_token_vault_pda(&base_mint, &pool);
        let (expected_quote_vault, _) = derive_token_vault_pda(&QUOTE_MINT, &pool);

        assert_eq!(instruction.accounts[5].pubkey, expected_base_vault);
        assert_eq!(instruction.accounts[6].pubkey, expected_quote_vault);
    }
}
