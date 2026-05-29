use solana_sdk::pubkey::Pubkey;

// Note: This must match token-trading/src/program.rs STREAM_FUN_PROGRAM_ID
pub const STREAM_FUN_PROGRAM: Pubkey =
    solana_sdk::pubkey!("A65W9MMhNzmcD7fGYwHE4LCmoeWZFwxLHtcnW779h6xx");

pub const SYSTEM_PROGRAM: Pubkey = solana_sdk::pubkey!("11111111111111111111111111111111");

pub const METAPLEX_PROGRAM: Pubkey =
    solana_sdk::pubkey!("metaqbxxUerdq28cj1RbAWkYQm3ybzjb6a8bt518x1s");

// Used for indexing swap transactions
pub const SWAP_DISCRIMINATOR: [u8; 8] = [248, 198, 158, 145, 225, 117, 135, 200];

// Used for indexing create transactions for spl token pools
pub const CREATE_DISCRIMINATOR: [u8; 8] = [140, 85, 215, 176, 102, 54, 104, 79];

// Used for indexing create transaction for token2022 pools
pub const CREATE_TOKEN2022_DISCRIMINATOR: [u8; 8] = [169, 118, 51, 78, 145, 110, 220, 155];

// Used for indexing create migration metadata transactions
pub const CREATE_MIGRATION_METADATA_DISCRIMINATOR: [u8; 8] = [109, 189, 19, 36, 195, 183, 222, 82];

// Used for indexing migration transactions
pub const MIGRATION_DISCRIMINATOR: [u8; 8] = [156, 169, 230, 103, 53, 228, 80, 64];
