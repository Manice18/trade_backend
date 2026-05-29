use solana_sdk::pubkey::Pubkey;

use crate::utils::constants::{METAPLEX_PROGRAM, STREAM_FUN_PROGRAM};

pub fn derive_pool_authority() -> (Pubkey, u8) {
    Pubkey::find_program_address(&[b"pool_authority"], &STREAM_FUN_PROGRAM)
}
pub fn derive_claim_fee_operator(operator: Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(&[b"cf_operator", &operator.to_bytes()], &STREAM_FUN_PROGRAM)
}
pub fn derive_pool_address(config: Pubkey, base_mint: Pubkey, quote_mint: Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(
        &[
            b"pool",
            &config.to_bytes(),
            &base_mint.to_bytes(),
            &quote_mint.to_bytes(),
        ],
        &STREAM_FUN_PROGRAM,
    )
}
pub fn derive_token_vault_address(token_mint: Pubkey, pool: Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(
        &[b"token_vault", &token_mint.to_bytes(), &pool.to_bytes()],
        &STREAM_FUN_PROGRAM,
    )
}
pub fn derive_metadata_account(mint: Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(
        &[
            b"token_base_account",
            &METAPLEX_PROGRAM.to_bytes(),
            &mint.to_bytes(),
        ],
        &METAPLEX_PROGRAM,
    )
}
pub fn derive_migration_damm_v2_metadata_account(virtual_pool: Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(&[b"damm_v2", &virtual_pool.to_bytes()], &STREAM_FUN_PROGRAM)
}

pub fn derive_event_authority() -> (Pubkey, u8) {
    Pubkey::find_program_address(&[b"__event_authority"], &STREAM_FUN_PROGRAM)
}
