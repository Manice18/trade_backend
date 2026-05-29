use std::str::FromStr;

use solana_client::rpc_client::RpcClient;

use solana_compute_budget_interface::ComputeBudgetInstruction;
use solana_sdk::{
    instruction::{AccountMeta, Instruction},
    message::Message,
    pubkey::Pubkey,
    signature::Keypair,
    signer::Signer,
    transaction::Transaction,
};

use crate::parse_virtual_pool::decode_virtual_pool;

const STREAM_FUN_PROGRAM_ID: &str = "strm93uSeKKANshaWbKGzMvJMUM7gqzdQWpjAx95tEW";
const DAMM_V2_PROGRAM_ID: &str = "cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG"; // Meteora DAMM V2
const TOKEN_PROGRAM: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
const TOKEN_2022_PROGRAM: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";
const SYSTEM_PROGRAM: &str = "11111111111111111111111111111111";
const POOL_AUTHORITY: &str = "HLnpSz9h2S4hiLQ43rnSD9XkcUThA7B8hQMKmDaiTLcC";

// Instruction discriminator for migration_damm_v2
const MIGRATION_DAMM_V2_DISCRIMINATOR: [u8; 8] = [156, 169, 230, 103, 53, 228, 80, 64];

// PDA seeds
const POOL_AUTHORITY_SEED: &[u8] = b"pool_authority";
const DAMM_V2_METADATA_PREFIX: &[u8] = b"damm_v2";
const DAMM_V2_POOL_SEED: &[u8] = b"pool";
const DAMM_V2_POSITION_SEED: &[u8] = b"position";
const DAMM_V2_POSITION_NFT_ACCOUNT_SEED: &[u8] = b"position_nft_account";
// const DAMM_V2_POOL_AUTHORITY_SEED: &[u8] = b"vault_authority";
const DAMM_V2_TOKEN_VAULT_SEED: &[u8] = b"token_vault";
const DAMM_V2_EVENT_AUTHORITY_SEED: &[u8] = b"__event_authority";

pub struct MigrateDammV2Params {
    pub virtual_pool: String,
    pub damm_config: String,
    pub payer_keypair: Keypair,
    pub first_position_nft_keypair: Keypair,
    pub second_position_nft_keypair: Keypair,
}

pub struct MigrateDammV2Transaction {
    pub transaction: Transaction,
    pub damm_pool: String,
    pub first_position: String,
    pub second_position: String,
}

/// Derive the pool authority PDA
fn derive_pool_authority(program_id: &Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(&[POOL_AUTHORITY_SEED], program_id)
}

/// Derive the migration metadata PDA
fn derive_migration_metadata(virtual_pool: &Pubkey, program_id: &Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(
        &[DAMM_V2_METADATA_PREFIX, virtual_pool.as_ref()],
        program_id,
    )
}

/// Derive DAMM V2 pool address
fn derive_damm_v2_pool(
    config: &Pubkey,
    token_a_mint: &Pubkey,
    token_b_mint: &Pubkey,
) -> (Pubkey, u8) {
    let damm_program = Pubkey::from_str(DAMM_V2_PROGRAM_ID).unwrap();
    Pubkey::find_program_address(
        &[
            DAMM_V2_POOL_SEED,
            config.as_ref(),
            token_a_mint.as_ref(),
            token_b_mint.as_ref(),
        ],
        &damm_program,
    )
}

/// Derive DAMM V2 position address
fn derive_position(position_nft_mint: &Pubkey) -> (Pubkey, u8) {
    let damm_program = Pubkey::from_str(DAMM_V2_PROGRAM_ID).unwrap();
    Pubkey::find_program_address(
        &[DAMM_V2_POSITION_SEED, position_nft_mint.as_ref()],
        &damm_program,
    )
}

/// Derive position NFT account (associated token account)
fn derive_position_nft_account(position_nft_mint: &Pubkey) -> (Pubkey, u8) {
    let damm_program = Pubkey::from_str(DAMM_V2_PROGRAM_ID).unwrap();
    Pubkey::find_program_address(
        &[
            DAMM_V2_POSITION_NFT_ACCOUNT_SEED,
            position_nft_mint.as_ref(),
        ],
        &damm_program,
    )
}

/// Derive DAMM V2 token vault
fn derive_token_vault(token_mint: &Pubkey, pool: &Pubkey) -> (Pubkey, u8) {
    let damm_program = Pubkey::from_str(DAMM_V2_PROGRAM_ID).unwrap();
    Pubkey::find_program_address(
        &[DAMM_V2_TOKEN_VAULT_SEED, token_mint.as_ref(), pool.as_ref()],
        &damm_program,
    )
}

/// Derive DAMM V2 event authority
fn derive_damm_v2_event_authority() -> (Pubkey, u8) {
    let damm_program = Pubkey::from_str(DAMM_V2_PROGRAM_ID).unwrap();
    Pubkey::find_program_address(&[DAMM_V2_EVENT_AUTHORITY_SEED], &damm_program)
}

/// Virtual pool state
#[derive(Debug)]
struct VirtualPoolState {
    pub config: Pubkey,
    pub base_mint: Pubkey,
    pub base_vault: Pubkey,
    pub quote_vault: Pubkey,
}

/// Fetch and parse virtual pool state from on-chain account
fn fetch_virtual_pool_state(
    rpc_client: &RpcClient,
    virtual_pool: &Pubkey,
) -> Result<VirtualPoolState, Box<dyn std::error::Error>> {
    let account = rpc_client.get_account(virtual_pool)?;
    let data = &account.data;

    let virtual_pool = decode_virtual_pool(data).unwrap();

    Ok(VirtualPoolState {
        config: virtual_pool.config,
        base_mint: virtual_pool.base_mint,
        base_vault: virtual_pool.base_vault,
        quote_vault: virtual_pool.quote_vault,
    })
}

/// Build the migration_damm_v2 instruction
#[allow(clippy::too_many_arguments)]
fn build_migration_instruction(
    virtual_pool: &Pubkey,
    migration_metadata: &Pubkey,
    config: &Pubkey,
    pool_authority: &Pubkey,
    damm_pool: &Pubkey,
    first_position_nft_mint: &Pubkey,
    first_position: &Pubkey,
    first_position_nft_account: &Pubkey,
    second_position_nft_mint: &Pubkey,
    second_position: &Pubkey,
    second_position_nft_account: &Pubkey,
    damm_pool_authority: &Pubkey,
    base_mint: &Pubkey,
    quote_mint: &Pubkey,
    token_a_vault: &Pubkey,
    token_b_vault: &Pubkey,
    base_vault: &Pubkey,
    quote_vault: &Pubkey,
    payer: &Pubkey,
    token_base_program: &Pubkey,
    token_quote_program: &Pubkey,
    damm_event_authority: &Pubkey,
    damm_config: &Pubkey,
    program_id: &Pubkey,
) -> Instruction {
    let damm_program = Pubkey::from_str(DAMM_V2_PROGRAM_ID).unwrap();
    let token_2022_program = Pubkey::from_str(TOKEN_2022_PROGRAM).unwrap();
    let system_program = Pubkey::from_str(SYSTEM_PROGRAM).unwrap();

    let accounts = vec![
        AccountMeta {
            pubkey: *virtual_pool,
            is_signer: false,
            is_writable: true,
        },
        AccountMeta::new_readonly(*migration_metadata, false),
        AccountMeta::new_readonly(*config, false),
        AccountMeta {
            pubkey: *pool_authority,
            is_signer: false,
            is_writable: true,
        },
        AccountMeta {
            pubkey: *damm_pool,
            is_signer: false,
            is_writable: true,
        },
        AccountMeta {
            pubkey: *first_position_nft_mint,
            is_signer: true,
            is_writable: true,
        },
        AccountMeta {
            pubkey: *first_position_nft_account,
            is_signer: false,
            is_writable: true,
        },
        AccountMeta {
            pubkey: *first_position,
            is_signer: false,
            is_writable: true,
        },
        AccountMeta {
            pubkey: *second_position_nft_mint,
            is_signer: true,
            is_writable: true,
        },
        AccountMeta {
            pubkey: *second_position_nft_account,
            is_signer: false,
            is_writable: true,
        },
        AccountMeta {
            pubkey: *second_position,
            is_signer: false,
            is_writable: true,
        },
        AccountMeta {
            pubkey: *damm_pool_authority,
            is_signer: false,
            is_writable: false,
        },
        AccountMeta {
            pubkey: damm_program,
            is_signer: false,
            is_writable: false,
        },
        AccountMeta {
            pubkey: *base_mint,
            is_signer: false,
            is_writable: true,
        },
        AccountMeta {
            pubkey: *quote_mint,
            is_signer: false,
            is_writable: true,
        },
        AccountMeta {
            pubkey: *token_a_vault,
            is_signer: false,
            is_writable: true,
        },
        AccountMeta {
            pubkey: *token_b_vault,
            is_signer: false,
            is_writable: true,
        },
        AccountMeta {
            pubkey: *base_vault,
            is_signer: false,
            is_writable: true,
        },
        AccountMeta {
            pubkey: *quote_vault,
            is_signer: false,
            is_writable: true,
        },
        AccountMeta {
            pubkey: *payer,
            is_signer: true,
            is_writable: true,
        },
        AccountMeta::new_readonly(*token_base_program, false),
        AccountMeta::new_readonly(*token_quote_program, false),
        AccountMeta::new_readonly(token_2022_program, false),
        AccountMeta::new_readonly(*damm_event_authority, false),
        AccountMeta::new_readonly(system_program, false),
        AccountMeta::new_readonly(*damm_config, false),
    ];

    // Build instruction data: just the discriminator
    let mut data = Vec::new();
    data.extend_from_slice(&MIGRATION_DAMM_V2_DISCRIMINATOR);

    Instruction {
        program_id: *program_id,
        accounts,
        data,
    }
}

/// Build a complete migration_damm_v2 transaction
pub fn build_migration_damm_v2_transaction(
    params: MigrateDammV2Params,
    rpc_client: &RpcClient,
) -> Result<MigrateDammV2Transaction, Box<dyn std::error::Error>> {
    let payer = params.payer_keypair.pubkey();
    let virtual_pool = Pubkey::from_str(&params.virtual_pool)?;
    let damm_config = Pubkey::from_str(&params.damm_config)?;
    let program_id = Pubkey::from_str(STREAM_FUN_PROGRAM_ID)?;

    // Fetch virtual pool state
    let virtual_pool_state = fetch_virtual_pool_state(rpc_client, &virtual_pool)?;

    let quote_mint = Pubkey::from_str("So11111111111111111111111111111111111111112")?;

    // Derive all PDAs
    let (pool_authority, _) = derive_pool_authority(&program_id);

    let (migration_metadata, _) = derive_migration_metadata(&virtual_pool, &program_id);

    let (damm_pool, _) =
        derive_damm_v2_pool(&damm_config, &virtual_pool_state.base_mint, &quote_mint);

    // First position NFT
    let first_position_nft_mint = params.first_position_nft_keypair.pubkey();
    let (first_position, _) = derive_position(&first_position_nft_mint);
    let (first_position_nft_account, _) = derive_position_nft_account(&first_position_nft_mint);

    // Second position NFT
    let second_position_nft_mint = params.second_position_nft_keypair.pubkey();
    let (second_position, _) = derive_position(&second_position_nft_mint);
    let (second_position_nft_account, _) = derive_position_nft_account(&second_position_nft_mint);

    // DAMM V2 accounts
    let damm_pool_authority = Pubkey::from_str(POOL_AUTHORITY)?;
    let (token_a_vault, _) = derive_token_vault(&virtual_pool_state.base_mint, &damm_pool);
    let (token_b_vault, _) = derive_token_vault(&quote_mint, &damm_pool);
    let (damm_event_authority, _) = derive_damm_v2_event_authority();

    // Determine token programs based on token type
    // let token_base_program = if config_state.token_type == 0 {
    //     Pubkey::from_str(TOKEN_PROGRAM)?
    // } else {
    //     Pubkey::from_str(TOKEN_2022_PROGRAM)?
    // };

    // let token_quote_program = if config_state.quote_token_flag == 0 {
    //     Pubkey::from_str(TOKEN_PROGRAM)?
    // } else {
    //     Pubkey::from_str(TOKEN_2022_PROGRAM)?
    // };
    let token_base_program = Pubkey::from_str(TOKEN_2022_PROGRAM)?;
    let token_quote_program = Pubkey::from_str(TOKEN_PROGRAM)?;

    // Build instructions
    let mut instructions = Vec::new();

    // Add compute budget instruction (500k compute units like in TS example)
    instructions.push(ComputeBudgetInstruction::set_compute_unit_limit(500_000));

    // Build the migration instruction
    let migration_ix = build_migration_instruction(
        &virtual_pool,
        &migration_metadata,
        &virtual_pool_state.config,
        &pool_authority,
        &damm_pool,
        &first_position_nft_mint,
        &first_position,
        &first_position_nft_account,
        &second_position_nft_mint,
        &second_position,
        &second_position_nft_account,
        &damm_pool_authority,
        &virtual_pool_state.base_mint,
        &quote_mint,
        &token_a_vault,
        &token_b_vault,
        &virtual_pool_state.base_vault,
        &virtual_pool_state.quote_vault,
        &payer,
        &token_base_program,
        &token_quote_program,
        &damm_event_authority,
        &damm_config,
        &program_id,
    );

    instructions.push(migration_ix);

    // Get recent blockhash
    let recent_blockhash = rpc_client.get_latest_blockhash()?;

    // Create message and transaction
    let message = Message::new(&instructions, Some(&payer));
    let mut transaction = Transaction::new_unsigned(message);

    // Sign with all required signers
    transaction.sign(
        &[
            &params.payer_keypair,
            &params.first_position_nft_keypair,
            &params.second_position_nft_keypair,
        ],
        recent_blockhash,
    );

    Ok(MigrateDammV2Transaction {
        transaction,
        damm_pool: damm_pool.to_string(),
        first_position: first_position.to_string(),
        second_position: second_position.to_string(),
    })
}
