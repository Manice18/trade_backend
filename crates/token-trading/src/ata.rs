//! Associated Token Account (ATA) helpers for trading operations.
//!
//! Provides utilities for checking and creating ATAs for both Token-2022 and SPL Token.
//! ATAs are required before users can receive tokens from swaps.

use solana_sdk::{
    instruction::{AccountMeta, Instruction},
    pubkey::Pubkey,
};
use tracing::{debug, instrument};

use crate::client::SolanaClient;
use crate::error::TradingError;
use crate::pda::{derive_associated_token_address, derive_associated_token_address_spl};
use crate::program::{QUOTE_MINT, SPL_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID};

/// Associated Token Account Program ID
pub const ASSOCIATED_TOKEN_PROGRAM_ID: Pubkey =
    solana_sdk::pubkey!("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL");

/// System Program ID
const SYSTEM_PROGRAM_ID: Pubkey = solana_sdk::pubkey!("11111111111111111111111111111111");

/// Build create_associated_token_account_idempotent instruction manually.
///
/// This avoids version mismatch issues between spl-associated-token-account
/// and solana-sdk.
///
/// CreateIdempotent instruction (discriminant = 1)
/// Accounts:
///   0. Payer (signer, writable) - pays for rent
///   1. ATA (writable) - the ATA being created
///   2. Owner - wallet that will own the ATA
///   3. Mint - token mint
///   4. System Program
///   5. Token Program (SPL or Token-2022)
pub fn build_create_ata_idempotent_instruction(
    payer: &Pubkey,
    ata: &Pubkey,
    owner: &Pubkey,
    mint: &Pubkey,
    token_program: &Pubkey,
) -> Instruction {
    Instruction {
        program_id: ASSOCIATED_TOKEN_PROGRAM_ID,
        accounts: vec![
            AccountMeta::new(*payer, true),           // Payer (signer, writable)
            AccountMeta::new(*ata, false),            // ATA (writable)
            AccountMeta::new_readonly(*owner, false), // Owner
            AccountMeta::new_readonly(*mint, false),  // Mint
            AccountMeta::new_readonly(SYSTEM_PROGRAM_ID, false), // System Program
            AccountMeta::new_readonly(*token_program, false), // Token Program
        ],
        data: vec![1], // CreateIdempotent discriminant
    }
}

/// Check if a Token-2022 ATA exists and return create instruction if needed.
///
/// Uses `create_associated_token_account_idempotent` which is safe to include
/// even if the ATA already exists (it will be a no-op on-chain).
///
/// # Arguments
/// * `client` - Solana RPC client for checking account existence
/// * `wallet` - Owner wallet address
/// * `mint` - Token mint address (Token-2022)
/// * `payer` - Address that pays for account creation rent
///
/// # Returns
/// * `Ok(Some(Instruction))` - ATA needs creation, include this instruction
/// * `Ok(None)` - ATA already exists, no action needed
#[instrument(skip(client), fields(wallet = %wallet, mint = %mint))]
pub async fn check_and_prepare_token_ata(
    client: &SolanaClient,
    wallet: &Pubkey,
    mint: &Pubkey,
    payer: &Pubkey,
) -> Result<Option<Instruction>, TradingError> {
    // Derive ATA address for Token-2022
    let ata = derive_associated_token_address(wallet, mint);

    // Check if account exists
    if client.account_exists(&ata).await? {
        debug!(ata = %ata, "Token ATA already exists");
        return Ok(None);
    }

    debug!(ata = %ata, "Token ATA needs creation");

    // Return idempotent create instruction
    // Safe to include even if account is created between check and execution
    Ok(Some(build_create_ata_idempotent_instruction(
        payer,
        &ata,
        wallet,
        mint,
        &TOKEN_2022_PROGRAM_ID,
    )))
}

/// Check if a WSOL (SPL Token) ATA exists and return create instruction if needed.
///
/// WSOL uses the standard SPL Token program, not Token-2022.
///
/// # Arguments
/// * `client` - Solana RPC client for checking account existence
/// * `wallet` - Owner wallet address
/// * `payer` - Address that pays for account creation rent
///
/// # Returns
/// * `Ok(Some(Instruction))` - ATA needs creation, include this instruction
/// * `Ok(None)` - ATA already exists, no action needed
#[instrument(skip(client), fields(wallet = %wallet))]
pub async fn check_and_prepare_wsol_ata(
    client: &SolanaClient,
    wallet: &Pubkey,
    payer: &Pubkey,
) -> Result<Option<Instruction>, TradingError> {
    // Derive ATA address for SPL Token (WSOL)
    let ata = derive_associated_token_address_spl(wallet, &QUOTE_MINT);

    // Check if account exists
    if client.account_exists(&ata).await? {
        debug!(ata = %ata, "WSOL ATA already exists");
        return Ok(None);
    }

    debug!(ata = %ata, "WSOL ATA needs creation");

    // Return idempotent create instruction
    Ok(Some(build_create_ata_idempotent_instruction(
        payer,
        &ata,
        wallet,
        &QUOTE_MINT,
        &SPL_TOKEN_PROGRAM_ID,
    )))
}

/// Get the ATA address for a Token-2022 mint without checking existence.
///
/// Use this when you just need the address for instruction building.
pub fn get_token_ata_address(wallet: &Pubkey, mint: &Pubkey) -> Pubkey {
    derive_associated_token_address(wallet, mint)
}

/// Get the WSOL ATA address without checking existence.
///
/// Use this when you just need the address for instruction building.
pub fn get_wsol_ata_address(wallet: &Pubkey) -> Pubkey {
    derive_associated_token_address_spl(wallet, &QUOTE_MINT)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_get_token_ata_address() {
        let wallet = Pubkey::new_unique();
        let mint = Pubkey::new_unique();

        let ata1 = get_token_ata_address(&wallet, &mint);
        let ata2 = get_token_ata_address(&wallet, &mint);

        // Same inputs should produce same address
        assert_eq!(ata1, ata2);
        // Address should not be default
        assert_ne!(ata1, Pubkey::default());
    }

    #[test]
    fn test_get_wsol_ata_address() {
        let wallet = Pubkey::new_unique();

        let ata1 = get_wsol_ata_address(&wallet);
        let ata2 = get_wsol_ata_address(&wallet);

        // Same inputs should produce same address
        assert_eq!(ata1, ata2);
        // Address should not be default
        assert_ne!(ata1, Pubkey::default());
    }

    #[test]
    fn test_different_wallets_different_atas() {
        let wallet1 = Pubkey::new_unique();
        let wallet2 = Pubkey::new_unique();
        let mint = Pubkey::new_unique();

        let ata1 = get_token_ata_address(&wallet1, &mint);
        let ata2 = get_token_ata_address(&wallet2, &mint);

        // Different wallets should have different ATAs
        assert_ne!(ata1, ata2);
    }

    #[test]
    fn test_wsol_ata_uses_native_mint() {
        let wallet = Pubkey::new_unique();
        let wsol_ata = get_wsol_ata_address(&wallet);

        // WSOL ATA should be derived from QUOTE_MINT (native SOL mint)
        let expected = derive_associated_token_address_spl(&wallet, &QUOTE_MINT);
        assert_eq!(wsol_ata, expected);
    }

    #[test]
    fn test_build_create_ata_instruction() {
        let payer = Pubkey::new_unique();
        let wallet = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        let ata = Pubkey::new_unique();

        let ix = build_create_ata_idempotent_instruction(
            &payer,
            &ata,
            &wallet,
            &mint,
            &TOKEN_2022_PROGRAM_ID,
        );

        // Verify instruction structure
        assert_eq!(ix.program_id, ASSOCIATED_TOKEN_PROGRAM_ID);
        assert_eq!(ix.accounts.len(), 6);
        assert_eq!(ix.data, vec![1]); // CreateIdempotent discriminant

        // Verify account order
        assert_eq!(ix.accounts[0].pubkey, payer);
        assert!(ix.accounts[0].is_signer);
        assert!(ix.accounts[0].is_writable);

        assert_eq!(ix.accounts[1].pubkey, ata);
        assert!(!ix.accounts[1].is_signer);
        assert!(ix.accounts[1].is_writable);

        assert_eq!(ix.accounts[2].pubkey, wallet);
        assert_eq!(ix.accounts[3].pubkey, mint);
        assert_eq!(ix.accounts[4].pubkey, SYSTEM_PROGRAM_ID);
        assert_eq!(ix.accounts[5].pubkey, TOKEN_2022_PROGRAM_ID);
    }
}
