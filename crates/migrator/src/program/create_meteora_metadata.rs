use std::str::FromStr;

use solana_client::rpc_client::RpcClient;
use solana_sdk::{
    instruction::{AccountMeta, Instruction},
    message::Message,
    pubkey::Pubkey,
    signature::Keypair,
    signer::Signer,
    transaction::Transaction,
};

const STREAM_FUN_PROGRAM_ID: &str = "strm93uSeKKANshaWbKGzMvJMUM7gqzdQWpjAx95tEW";
const SYSTEM_PROGRAM: &str = "11111111111111111111111111111111";

// Instruction discriminator for migration_damm_v2_create_metadata
const MIGRATION_DAMM_V2_CREATE_METADATA_DISCRIMINATOR: [u8; 8] =
    [109, 189, 19, 36, 195, 183, 222, 82];

// Seed prefix for the migration metadata PDA
const DAMM_V2_METADATA_PREFIX: &[u8] = b"damm_v2";
const DAMM_V2_EVENT_AUTHORITY_SEED: &[u8] = b"__event_authority";

pub struct MigrationDammV2Params {
    pub virtual_pool: String,
    pub config: String,
    pub payer_keypair: Keypair,
}

pub struct MigrationDammV2Transaction {
    pub transaction: Transaction,
    pub migration_metadata: String,
}

/// Derive the migration metadata PDA
fn derive_migration_metadata_pda(virtual_pool: &Pubkey, program_id: &Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(
        &[DAMM_V2_METADATA_PREFIX, virtual_pool.as_ref()],
        program_id,
    )
}

/// Derive DAMM V2 event authority
fn derive_damm_v2_event_authority() -> (Pubkey, u8) {
    let damm_program = Pubkey::from_str(STREAM_FUN_PROGRAM_ID).unwrap();
    Pubkey::find_program_address(&[DAMM_V2_EVENT_AUTHORITY_SEED], &damm_program)
}

/// Build the migration_damm_v2_create_metadata instruction
fn build_migration_instruction(
    virtual_pool: &Pubkey,
    config: &Pubkey,
    migration_metadata: &Pubkey,
    payer: &Pubkey,
    system_program: &Pubkey,
    event_authority: &Pubkey,
    program_id: &Pubkey,
) -> Instruction {
    let accounts = vec![
        AccountMeta::new_readonly(*virtual_pool, false),
        AccountMeta::new_readonly(*config, false),
        AccountMeta {
            pubkey: *migration_metadata,
            is_signer: false,
            is_writable: true,
        },
        AccountMeta {
            pubkey: *payer,
            is_signer: true,
            is_writable: true,
        },
        AccountMeta::new_readonly(*system_program, false),
        AccountMeta::new_readonly(*event_authority, false),
        AccountMeta::new_readonly(*program_id, false),
    ];

    // Build instruction data: just the discriminator for this simple instruction
    let mut data = Vec::new();
    data.extend_from_slice(&MIGRATION_DAMM_V2_CREATE_METADATA_DISCRIMINATOR);

    Instruction {
        program_id: *program_id,
        accounts,
        data,
    }
}

/// Build a complete migration_damm_v2_create_metadata transaction
pub fn build_metadata_damm_v2_transaction(
    params: MigrationDammV2Params,
    rpc_client: &RpcClient,
) -> Result<MigrationDammV2Transaction, Box<dyn std::error::Error>> {
    let payer = params.payer_keypair.pubkey();
    let virtual_pool = Pubkey::from_str(&params.virtual_pool)?;
    let config = Pubkey::from_str(&params.config)?;
    let program_id = Pubkey::from_str(STREAM_FUN_PROGRAM_ID)?;
    let system_program = Pubkey::from_str(SYSTEM_PROGRAM)?;

    // Derive the migration metadata PDA
    let (migration_metadata, _) = derive_migration_metadata_pda(&virtual_pool, &program_id);

    let (event_authority, _) = derive_damm_v2_event_authority();

    // Check if the virtual_pool account exists and validate it
    match rpc_client.get_account(&virtual_pool) {
        Ok(account) => {
            // Optionally validate the account data here
            if account.owner != program_id {
                return Err(format!(
                    "Virtual Pool account is not owned by the program. Owner: {}",
                    account.owner
                )
                .into());
            }
        }
        Err(e) => {
            return Err(format!("Virtual Pool account not found: {e}").into());
        }
    }

    // Check if the config account exists
    match rpc_client.get_account(&config) {
        Ok(account) => {
            if account.owner != program_id {
                return Err(format!(
                    "Config account is not owned by the program. Owner: {}",
                    account.owner
                )
                .into());
            }
        }
        Err(e) => {
            return Err(format!("Config account not found: {e}").into());
        }
    }

    // Build the instruction
    let instruction = build_migration_instruction(
        &virtual_pool,
        &config,
        &migration_metadata,
        &payer,
        &system_program,
        &event_authority,
        &program_id,
    );

    // Get recent blockhash
    let recent_blockhash = rpc_client.get_latest_blockhash()?;

    // Create message and transaction
    let message = Message::new(&[instruction], Some(&payer));
    let mut transaction = Transaction::new_unsigned(message);
    transaction.sign(&[&params.payer_keypair], recent_blockhash);

    Ok(MigrationDammV2Transaction {
        transaction,
        migration_metadata: migration_metadata.to_string(),
    })
}

pub enum TransactionType {
    Metadata,
    Migrate,
}

// /// Send the transaction to the network
pub fn send_migration_transaction(
    transaction: &Transaction,
    rpc_client: &RpcClient,
    transaction_type: TransactionType,
) -> Result<String, Box<dyn std::error::Error>> {
    use solana_commitment_config::CommitmentConfig;

    let signature = rpc_client.send_and_confirm_transaction_with_spinner_and_config(
        transaction,
        match transaction_type {
            TransactionType::Metadata => CommitmentConfig::finalized(),
            TransactionType::Migrate => CommitmentConfig::confirmed(),
        },
        solana_client::rpc_config::RpcSendTransactionConfig {
            skip_preflight: false,
            ..Default::default()
        },
    )?;

    Ok(signature.to_string())
}
