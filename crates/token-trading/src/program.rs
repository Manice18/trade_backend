use solana_sdk::pubkey;
use solana_sdk::pubkey::Pubkey;
use std::str::FromStr;

/// Stream.fun bonding curve program ID
pub const STREAM_FUN_PROGRAM_ID: Pubkey = pubkey!("ZwfQRm4PjMSkV1fyhHMVYKqcW3xtC9i8HaNjbywSTRM");

/// Default devnet program ID.
pub const STREAM_FUN_PROGRAM_ID_DEVNET: Pubkey =
    pubkey!("A65W9MMhNzmcD7fGYwHE4LCmoeWZFwxLHtcnW779h6xx");

/// Alias for consistency with instructions module
pub const STREAM_FUN_PROGRAM: Pubkey = STREAM_FUN_PROGRAM_ID;

/// Locker program ID
pub const LOCKER_PROGRAM_ID: Pubkey = pubkey!("LocpQgucEQHbqNABEYvBvwoxCPsSbG91A1QaQhQQqjn");

/// Pool authority PDA - hardcoded address from deployed program IDL
/// Note: This must match the on-chain deployed program's pool_authority
pub const POOL_AUTHORITY: Pubkey = pubkey!("9Gw7pQVeryfw9ucHxjYWcwfKMXcZ5MyEn5cTR8vm68if");

/// Token-2022 program ID
pub const TOKEN_2022_PROGRAM_ID: Pubkey = pubkey!("TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb");

/// Alias for consistency
pub const TOKEN_2022_PROGRAM: Pubkey = TOKEN_2022_PROGRAM_ID;

/// SPL Token program ID
pub const SPL_TOKEN_PROGRAM_ID: Pubkey = pubkey!("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA");

/// Associated Token program ID
pub const ASSOCIATED_TOKEN_PROGRAM_ID: Pubkey =
    pubkey!("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL");

/// Native SOL mint (wrapped SOL)
pub const NATIVE_MINT: Pubkey = pubkey!("So11111111111111111111111111111111111111112");

/// Alias for quote mint (WSOL)
pub const QUOTE_MINT: Pubkey = NATIVE_MINT;

/// Metaplex metadata program ID
pub const METAPLEX_PROGRAM_ID: Pubkey = pubkey!("metaqbxxUerdq28cj1RbAWkYQm3ybzjb6a8bt518x1s");

/// Stream.fun config address (bonding curve configuration)
pub const STREAM_FUN_CONFIG: Pubkey = pubkey!("CAFKQT7S1UdRJVk1s6NEeDjA2cb9nkCX75MnRV2ef7yX");
pub const STREAM_FUN_CONFIG_DEVNET: Pubkey =
    pubkey!("F3M1Hi5TkvkywcUxEpQjXNjrS91GdyexAhWydDeV7bgB");
pub const LEGACY_STREAM_FUN_CONFIG_DEVNET: &str = "3p5tb5JozCZTF4Z9s9Q9LAbirG5Uy8NzkBtjrKYXT2JR";

pub fn resolved_stream_fun_program_id(is_devnet: bool) -> String {
    let env_name = if is_devnet {
        "STREAM_FUN_PROGRAM_ID_DEVNET"
    } else {
        "STREAM_FUN_PROGRAM_ID"
    };
    std::env::var(env_name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| {
            if is_devnet {
                STREAM_FUN_PROGRAM_ID_DEVNET.to_string()
            } else {
                STREAM_FUN_PROGRAM_ID.to_string()
            }
        })
}

pub fn resolved_stream_fun_config_address(is_devnet: bool) -> String {
    if is_devnet {
        let configured = std::env::var("STREAM_FUN_CONFIG_ADDRESS_DEVNET")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());

        match configured.as_deref() {
            Some(LEGACY_STREAM_FUN_CONFIG_DEVNET) | None => STREAM_FUN_CONFIG_DEVNET.to_string(),
            Some(other) => other.to_string(),
        }
    } else {
        std::env::var("STREAM_FUN_CONFIG_ADDRESS")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| STREAM_FUN_CONFIG.to_string())
    }
}

pub fn resolved_stream_fun_pool_authority(is_devnet: bool) -> Result<String, String> {
    let env_name = if is_devnet {
        "STREAM_FUN_POOL_AUTHORITY_DEVNET"
    } else {
        "STREAM_FUN_POOL_AUTHORITY"
    };
    let configured = std::env::var(env_name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());

    if is_devnet {
        Ok(configured.unwrap_or_else(|| POOL_AUTHORITY.to_string()))
    } else {
        configured.ok_or_else(|| {
            format!(
                "{env_name} must be set for mainnet stream.fun execution until pool authority is confirmed"
            )
        })
    }
}

fn stream_fun_use_mainnet_from_env() -> bool {
    std::env::var("STREAM_FUN_USE_MAINNET")
        .map(|value| value.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

pub fn active_stream_fun_program_id() -> Pubkey {
    let raw = resolved_stream_fun_program_id(!stream_fun_use_mainnet_from_env());
    Pubkey::from_str(&raw).expect("invalid active stream.fun program id")
}

pub fn active_stream_fun_pool_authority() -> Result<Pubkey, String> {
    let raw = resolved_stream_fun_pool_authority(!stream_fun_use_mainnet_from_env())?;
    Pubkey::from_str(&raw).map_err(|e| format!("invalid active stream.fun pool authority: {e}"))
}

// PDA seeds
pub const POOL_SEED: &[u8] = b"pool";
pub const EVENT_AUTHORITY_SEED: &[u8] = b"__event_authority";
pub const TOKEN_VAULT_SEED: &[u8] = b"token_vault";
pub const VIRTUAL_POOL_METADATA_SEED: &[u8] = b"virtual_pool_metadata";
pub const BASE_LOCKER_SEED: &[u8] = b"base_locker";
pub const ESCROW_SEED: &[u8] = b"escrow";
pub const LOCKER_EVENT_AUTHORITY_SEED: &[u8] = b"__event_authority";
pub const GIFT_VAULT_PREFIX: &[u8] = b"gift_vault";
pub const STICKER_COLLECTION_PREFIX: &[u8] = b"sticker_collection";

// Instruction discriminators
/// Discriminator for initialize_virtual_pool_with_token2022 instruction
pub const INITIALIZE_POOL_DISCRIMINATOR: [u8; 8] = [169, 118, 51, 78, 145, 110, 220, 155];
/// Discriminator for create_locker instruction
pub const CREATE_LOCKER_DISCRIMINATOR: [u8; 8] = [167, 90, 137, 154, 75, 47, 17, 84];
