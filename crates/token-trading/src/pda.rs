use crate::program::*;
use solana_sdk::pubkey::Pubkey;

/// Sort two pubkeys and return (first/larger, second/smaller)
/// This matches the frontend's getFirstKey/getSecondKey logic
fn sort_keys(key1: &Pubkey, key2: &Pubkey) -> ([u8; 32], [u8; 32]) {
    let buf1 = key1.to_bytes();
    let buf2 = key2.to_bytes();

    // Compare buffers - if buf1 > buf2, return (buf1, buf2)
    if buf1 > buf2 {
        (buf1, buf2)
    } else {
        (buf2, buf1)
    }
}

/// Derive the pool address PDA
/// Seeds: ["pool", config, first_key (larger), second_key (smaller)]
pub fn derive_pool_address(config: &Pubkey, mint_a: &Pubkey, mint_b: &Pubkey) -> (Pubkey, u8) {
    let (first_key, second_key) = sort_keys(mint_a, mint_b);

    Pubkey::find_program_address(
        &[POOL_SEED, config.as_ref(), &first_key, &second_key],
        &active_stream_fun_program_id(),
    )
}

/// Derive the event authority PDA
pub fn derive_event_authority() -> (Pubkey, u8) {
    Pubkey::find_program_address(&[EVENT_AUTHORITY_SEED], &active_stream_fun_program_id())
}

/// Derive the base vault PDA for a pool
pub fn derive_base_vault(base_mint: &Pubkey, pool: &Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(
        &[TOKEN_VAULT_SEED, base_mint.as_ref(), pool.as_ref()],
        &active_stream_fun_program_id(),
    )
}

/// Derive the quote vault PDA for a pool
pub fn derive_quote_vault(quote_mint: &Pubkey, pool: &Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(
        &[TOKEN_VAULT_SEED, quote_mint.as_ref(), pool.as_ref()],
        &active_stream_fun_program_id(),
    )
}

/// Derive the virtual pool metadata PDA
pub fn derive_virtual_pool_metadata(pool: &Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(
        &[VIRTUAL_POOL_METADATA_SEED, pool.as_ref()],
        &active_stream_fun_program_id(),
    )
}

/// Derive an associated token account address for Token-2022
pub fn derive_associated_token_address(wallet: &Pubkey, mint: &Pubkey) -> Pubkey {
    spl_associated_token_account::get_associated_token_address_with_program_id(
        wallet,
        mint,
        &TOKEN_2022_PROGRAM_ID,
    )
}

/// Derive an associated token account address for SPL Token
pub fn derive_associated_token_address_spl(wallet: &Pubkey, mint: &Pubkey) -> Pubkey {
    spl_associated_token_account::get_associated_token_address(wallet, mint)
}

/// Derive the user token account PDA
/// Seeds: ["user_token_account", payer, mint]
pub fn derive_user_token_account_pda(payer: &Pubkey, mint: &Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(
        &[b"user_token_account", payer.as_ref(), mint.as_ref()],
        &active_stream_fun_program_id(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_derive_event_authority() {
        let (event_authority, bump) = derive_event_authority();
        assert!(bump > 0);
        assert_ne!(event_authority, Pubkey::default());
    }

    #[test]
    fn test_derive_vaults() {
        let base_mint = Pubkey::new_unique();
        let pool = Pubkey::new_unique();

        let (base_vault, base_bump) = derive_base_vault(&base_mint, &pool);
        let (quote_vault, quote_bump) = derive_quote_vault(&NATIVE_MINT, &pool);

        assert!(base_bump > 0);
        assert!(quote_bump > 0);
        assert_ne!(base_vault, quote_vault);
    }

    #[test]
    fn test_derive_ata() {
        let wallet = Pubkey::new_unique();
        let mint = Pubkey::new_unique();

        let ata = derive_associated_token_address(&wallet, &mint);
        assert_ne!(ata, Pubkey::default());

        // Verify that calling it again with same inputs produces same address
        let ata2 = derive_associated_token_address(&wallet, &mint);
        assert_eq!(ata, ata2);
    }
}
