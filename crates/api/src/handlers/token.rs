use axum::{
    extract::{Multipart, Path, Query, State},
    response::Json,
    Extension,
};
use base64::{engine::general_purpose, Engine as _};
use futures::future::join_all;
use privy::PrivyError;
use reqwest::Client;
use rust_decimal::{
    prelude::{FromPrimitive, ToPrimitive},
    Decimal,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use shared::types::{TokenDetailsData, WebSocketMessage};
use shared::{AppError, CorrelationId, Result};
use sqlx::Row;
use std::{
    collections::{HashMap, HashSet},
    str::FromStr,
};
use utoipa::{IntoParams, ToSchema};
use uuid::Uuid;

use cache::modules::token_details_cache::CachedTokenDetails;
use cache::CacheClient;
use db::DatabaseManager;

use crate::services::clickhouse::ClickHouseClient;
use crate::services::sol_price::get_sol_price_usd;
use crate::services::solana_tracker_tokens::{fetch_exact_tracker_token, SolanaTrackerTokenRecord};
use crate::services::token_market::{
    build_market_profile, majors_allowlist_from_env, owned_read_majors_allowlist_from_env,
};
use crate::services::token_stats::{resolve_market_cap, TokenStatsResolver};
use crate::state::AppState;

use borsh::BorshDeserialize;
use indexer::parse::parse_virtual_pool::decode_virtual_pool;
use solana_sdk::{
    instruction::{AccountMeta, Instruction},
    message::Message,
    pubkey::Pubkey,
    transaction::Transaction,
};
use spl_associated_token_account::{
    get_associated_token_address_with_program_id, instruction::create_associated_token_account,
};
use token_trading::Pubkey as TradingPubkey;
use token_trading::{
    client::SolanaClient,
    program::{SPL_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID},
    update_ps_base_amount_instruction,
};

// Locker program ID and account discriminators
const LOCKER_PROGRAM_ID: &str = "LocpQgucEQHbqNABEYvBvwoxCPsSbG91A1QaQhQQqjn";
const VESTING_ESCROW_DISCRIMINATOR: [u8; 8] = [244, 119, 183, 4, 73, 116, 135, 195];

#[derive(Debug, Clone, BorshDeserialize)]
pub struct VestingEscrow {
    pub _recipient: Pubkey,
    pub _token_mint: Pubkey,
    pub _creator: Pubkey,
    pub base: Pubkey,
    pub _escrow_bump: u8,
    pub _update_recipient_mode: u8,
    pub _cancel_mode: u8,
    pub _token_program_flag: u8,
    pub _padding_0: [u8; 4],
    pub cliff_time: u64,
    pub frequency: u64,
    pub cliff_unlock_amount: u64,
    pub amount_per_period: u64,
    pub number_of_period: u64,
    pub total_claimed_amount: u64,
    pub _vesting_start_time: u64,
    pub cancelled_at: u64,
    pub _padding_1: u64,
    pub _buffer: [u128; 5],
}

fn calculate_claimable_amount(escrow: &VestingEscrow, current_time: Option<i64>) -> Result<u64> {
    let now = current_time.unwrap_or_else(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64
    });
    if now < 0 {
        return Err(AppError::Internal(
            "Current time is before Unix epoch".to_string(),
        ));
    }
    let now = now as u64;

    // If cancelled, no more claims
    if escrow.cancelled_at > 0 {
        return Ok(0);
    }

    // Before cliff time
    if now < escrow.cliff_time {
        return Ok(0);
    }

    if escrow.frequency == 0 {
        return Err(AppError::Internal(
            "Invalid vesting schedule: frequency must be greater than zero".to_string(),
        ));
    }

    // Calculate total vested amount
    let mut total_vested = escrow.cliff_unlock_amount;

    let time_since_cliff = now.saturating_sub(escrow.cliff_time);
    let periods_passed = time_since_cliff / escrow.frequency;

    let vested_periods = std::cmp::min(periods_passed, escrow.number_of_period);

    total_vested =
        total_vested.saturating_add(vested_periods.saturating_mul(escrow.amount_per_period));

    // Subtract already claimed amount
    Ok(total_vested.saturating_sub(escrow.total_claimed_amount))
}

#[derive(Debug, Serialize, ToSchema)]
pub struct TokenVolumeMetrics {
    pub vol_5m: f64,
    pub vol_1h: f64,
    pub vol_6h: f64,
    pub vol_24h: f64,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct TokenPnlMetrics {
    pub pnl_5m: f64,
    pub pnl_1h: f64,
    pub pnl_6h: f64,
    pub pnl_24h: f64,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct TokenAnalyticsResponse {
    // pub price_usd: f64,
    pub price_sol: f64,
    pub price_usd: f64,
    pub token_name: String,
    pub token_symbol: String,
    pub token_description: String,
    pub token_image_url: String,
    pub token_metadata_url: String,
    pub creator_address: String,
    pub config_address: String,
    pub pool_address: String,
    pub volume: TokenVolumeMetrics,
    pub pnl: TokenPnlMetrics,
    pub trades: Value,
    // pub correlation_id: uuid::Uuid,
}

/// Response for token vesting/locker info
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct TokenVestingInfoResponse {
    /// Base locker PDA (locker base account)
    pub base_locker: String,
    pub escrow_address: String,
    pub cliff_time: u64,
    pub frequency: u64,
    pub cliff_unlock_amount: u64,
    pub amount_per_period: u64,
    pub number_of_period: u64,
    pub total_claimed_amount: u64,
    pub claimable_amount: u64,
}

#[utoipa::path(
    get,
    path = "/api/v1/token/{token_mint}/vesting",
    params(("token_mint" = String, Path, description = "Token mint address")),
    responses(
        (status = 200, description = "Token vesting/locker info", body = TokenVestingInfoResponse),
        (status = 404, description = "Token or vesting info not found"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Token"
)]
pub async fn get_token_vesting_info(
    State(state): State<AppState>,
    Extension(_correlation_id): Extension<CorrelationId>,
    Path(token_mint): Path<String>,
) -> Result<Json<TokenVestingInfoResponse>> {
    // 1. Check cache first
    if let Some(cache_service) = &state.cache_service {
        if let Ok(Some(cached)) = cache_service
            .token_cache
            .get_token_vesting::<TokenVestingInfoResponse>(&token_mint)
            .await
        {
            tracing::debug!(token_mint = %token_mint, "Cache hit for token vesting info");
            return Ok(Json(cached));
        }
    }

    tracing::debug!(token_mint = %token_mint, "Cache miss for token vesting info");

    // 2. Look up indexed token (ensures creator is querying an existing token)
    let token = state
        .token_indexing_queries
        .get_token_by_mint(&token_mint)
        .await
        .map_err(|e| AppError::Internal(format!("DB error: {e}")))?
        .ok_or_else(|| AppError::NotFound(format!("Token {token_mint} not found")))?;

    let escrow_address = token
        .escrow_address
        .ok_or_else(|| AppError::NotFound("No locker/escrow recorded for this token".into()))?;

    let escrow_pubkey = Pubkey::from_str(&escrow_address).map_err(|_| {
        AppError::BadRequest(format!(
            "Invalid escrow address stored for token: {escrow_address}"
        ))
    })?;

    // 3. Fetch vesting escrow account from Solana using shared Solana client config
    let sol_client = SolanaClient::from_env();
    let account_data = sol_client
        .get_account_data(&escrow_pubkey)
        .await
        .map_err(|e| AppError::ServiceUnavailable(format!("Solana RPC error: {e}")))?;

    if account_data.len() < 8 {
        return Err(AppError::Internal(
            "Escrow account data too short to contain discriminator".into(),
        ));
    }

    let disc = &account_data[0..8];
    if disc != VESTING_ESCROW_DISCRIMINATOR {
        return Err(AppError::NotFound(format!(
            "Account {escrow_address} is not a vesting escrow"
        )));
    }

    let escrow = VestingEscrow::try_from_slice(&account_data[8..]).map_err(|e| {
        AppError::Internal(format!(
            "Failed to decode vesting escrow account {escrow_address}: {e}"
        ))
    })?;

    let claimable_amount = calculate_claimable_amount(&escrow, None)?;

    let response = TokenVestingInfoResponse {
        base_locker: escrow.base.to_string(),
        escrow_address,
        cliff_time: escrow.cliff_time,
        frequency: escrow.frequency,
        cliff_unlock_amount: escrow.cliff_unlock_amount,
        amount_per_period: escrow.amount_per_period,
        number_of_period: escrow.number_of_period,
        total_claimed_amount: escrow.total_claimed_amount,
        claimable_amount,
    };

    // 4. Cache the response (fire-and-forget, don't fail on cache error)
    if let Some(cache_service) = &state.cache_service {
        if let Err(e) = cache_service
            .token_cache
            .cache_token_vesting(&token_mint, &response)
            .await
        {
            tracing::warn!(error = %e, "Failed to cache token vesting info");
        }
    }

    Ok(Json(response))
}

/// Request to claim vested tokens
#[derive(Debug, Deserialize, ToSchema)]
pub struct ClaimVestingRequest {
    /// Maximum amount to claim (optional, defaults to all claimable)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_amount: Option<String>,
}

/// Response from claiming vested tokens
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ClaimVestingResponse {
    /// Transaction signature
    pub signature: String,
    /// Amount claimed
    pub amount_claimed: String,
    /// Escrow address
    pub escrow_address: String,
}

/// Build claim_v2 instruction for Token-2022 support
fn build_claim_v2_instruction(
    escrow_address: &Pubkey,
    recipient: &Pubkey,
    token_mint: &Pubkey,
    max_amount: u64,
    token_program_id: &Pubkey,
) -> Result<Instruction> {
    let program_id = Pubkey::from_str(LOCKER_PROGRAM_ID)
        .map_err(|_| AppError::Internal("Invalid locker program ID".into()))?;

    // Derive escrow token account PDA
    let escrow_token_pda = Pubkey::find_program_address(
        &[
            escrow_address.as_ref(),
            token_program_id.as_ref(),
            token_mint.as_ref(),
        ],
        &spl_associated_token_account::id(),
    )
    .0;

    // Get recipient token account
    let recipient_token_account =
        get_associated_token_address_with_program_id(recipient, token_mint, token_program_id);

    // Derive event authority PDA
    let event_authority = Pubkey::find_program_address(&[b"__event_authority"], &program_id).0;

    // Memo program
    let memo_program = Pubkey::from_str("MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr")
        .map_err(|_| AppError::Internal("Invalid memo program ID".into()))?;

    // Build instruction data (discriminator + max_amount + remaining_accounts_info)
    let mut data = Vec::with_capacity(17);
    data.extend_from_slice(&[229, 87, 46, 162, 21, 157, 231, 114]); // claim_v2 discriminator
    data.extend_from_slice(&max_amount.to_le_bytes());
    data.push(0); // None for remaining_accounts_info

    let accounts = vec![
        AccountMeta::new(*escrow_address, false),
        AccountMeta::new_readonly(*token_mint, false),
        AccountMeta::new(escrow_token_pda, false),
        AccountMeta::new(*recipient, true),
        AccountMeta::new(recipient_token_account, false),
        AccountMeta::new_readonly(memo_program, false),
        AccountMeta::new_readonly(*token_program_id, false),
        AccountMeta::new_readonly(event_authority, false),
        AccountMeta::new_readonly(program_id, false),
    ];

    Ok(Instruction {
        program_id,
        accounts,
        data,
    })
}

#[utoipa::path(
    post,
    path = "/api/v1/token/{token_mint}/vesting/claim",
    params(("token_mint" = String, Path, description = "Token mint address")),
    request_body = ClaimVestingRequest,
    responses(
        (status = 200, description = "Tokens claimed successfully", body = ClaimVestingResponse),
        (status = 400, description = "Bad request (invalid amount, no claimable tokens, etc.)"),
        (status = 403, description = "Forbidden (not the token creator)"),
        (status = 404, description = "Token or vesting info not found"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Token"
)]
pub async fn claim_token_vesting(
    State(state): State<AppState>,
    Extension(_correlation_id): Extension<CorrelationId>,
    user: crate::middleware::TradingUser,
    Path(token_mint): Path<String>,
    Json(request): Json<ClaimVestingRequest>,
) -> Result<Json<ClaimVestingResponse>> {
    tracing::info!(
        user_id = %user.user_id,
        token_mint = %token_mint,
        "Claiming vested tokens"
    );

    // 1. Get Privy client
    let privy_client = state
        .privy_client
        .as_ref()
        .ok_or_else(|| AppError::ServiceUnavailable("Privy client not available".into()))?;

    // 2. Get server wallet info
    let server_wallet_id = user
        .server_wallet_id
        .as_ref()
        .ok_or_else(|| AppError::Forbidden("Server wallet not configured".into()))?;
    let server_wallet_address = user
        .server_wallet_address
        .as_ref()
        .ok_or_else(|| AppError::Forbidden("Server wallet address not found".into()))?;

    let recipient_pubkey = Pubkey::from_str(server_wallet_address)
        .map_err(|_| AppError::BadRequest("Invalid server wallet address".into()))?;

    // 3. Look up indexed token and validate creator
    let token = state
        .token_indexing_queries
        .get_token_by_mint(&token_mint)
        .await
        .map_err(|e| AppError::Internal(format!("DB error: {e}")))?
        .ok_or_else(|| AppError::NotFound(format!("Token {token_mint} not found")))?;

    // Validate that the user is the creator
    if token.creator_address != *server_wallet_address {
        return Err(AppError::Forbidden(
            "Only the token creator can claim vested tokens".into(),
        ));
    }

    let escrow_address = token
        .escrow_address
        .ok_or_else(|| AppError::NotFound("No locker/escrow recorded for this token".into()))?;

    let escrow_pubkey = Pubkey::from_str(&escrow_address).map_err(|_| {
        AppError::BadRequest(format!(
            "Invalid escrow address stored for token: {escrow_address}"
        ))
    })?;

    // 4. Fetch vesting escrow account from Solana
    let sol_client = SolanaClient::from_env();
    let account_data = sol_client
        .get_account_data(&escrow_pubkey)
        .await
        .map_err(|e| AppError::ServiceUnavailable(format!("Solana RPC error: {e}")))?;

    if account_data.len() < 8 {
        return Err(AppError::Internal(
            "Escrow account data too short to contain discriminator".into(),
        ));
    }

    let disc = &account_data[0..8];
    if disc != VESTING_ESCROW_DISCRIMINATOR {
        return Err(AppError::NotFound(format!(
            "Account {escrow_address} is not a vesting escrow"
        )));
    }

    let escrow = VestingEscrow::try_from_slice(&account_data[8..]).map_err(|e| {
        AppError::Internal(format!(
            "Failed to decode vesting escrow account {escrow_address}: {e}"
        ))
    })?;

    // 5. Calculate claimable amount
    let claimable_amount = calculate_claimable_amount(&escrow, None)?;

    if claimable_amount == 0 {
        return Err(AppError::BadRequest("No tokens available to claim".into()));
    }

    // Use requested max_amount if provided, otherwise use claimable amount
    let max_amount = if let Some(ref max_amount_str) = request.max_amount {
        max_amount_str
            .parse::<u64>()
            .map_err(|_| AppError::BadRequest("Invalid max_amount format".into()))?
    } else {
        claimable_amount
    };

    if max_amount == 0 {
        return Err(AppError::BadRequest(
            "max_amount must be greater than 0".into(),
        ));
    }

    if max_amount > claimable_amount {
        return Err(AppError::BadRequest(format!(
            "Requested amount {max_amount} exceeds claimable amount {claimable_amount}"
        )));
    }

    // 6. Token program is always Token-2022
    let token_mint_pubkey = Pubkey::from_str(&token_mint)
        .map_err(|_| AppError::BadRequest("Invalid token mint address".into()))?;

    let token_program = TOKEN_2022_PROGRAM_ID;

    // 7. Check if recipient token account exists
    let recipient_token_account = get_associated_token_address_with_program_id(
        &recipient_pubkey,
        &token_mint_pubkey,
        &token_program,
    );

    let mut instructions = Vec::new();

    // Create token account if it doesn't exist
    // Check if recipient ATA exists by trying to get its data
    let recipient_ata_exists =
        (sol_client.get_account_data(&recipient_token_account).await).is_ok();

    if !recipient_ata_exists {
        tracing::info!("Creating recipient token account");
        let create_ata_ix = create_associated_token_account(
            &recipient_pubkey,
            &recipient_pubkey,
            &token_mint_pubkey,
            &token_program,
        );
        instructions.push(create_ata_ix);
    }

    // 8. Build claim instruction
    let claim_ix = build_claim_v2_instruction(
        &escrow_pubkey,
        &recipient_pubkey,
        &token_mint_pubkey,
        max_amount,
        &token_program,
    )?;
    instructions.push(claim_ix);

    // 9. Build transaction
    let recent_blockhash = sol_client.get_latest_blockhash().await.map_err(|e| {
        AppError::ServiceUnavailable(format!(
            "Failed to get blockhash: {}",
            match e {
                token_trading::TradingError::RpcError(msg) => msg,
                _ => format!("{e}"),
            }
        ))
    })?;

    let message = Message::new(&instructions, Some(&recipient_pubkey));
    let mut transaction = Transaction::new_unsigned(message);
    transaction.message.recent_blockhash = recent_blockhash;

    // 10. Serialize transaction to base64
    let tx_bytes = bincode::serialize(&transaction)
        .map_err(|e| AppError::Internal(format!("Failed to serialize transaction: {e}")))?;
    let tx_base64 = general_purpose::STANDARD.encode(&tx_bytes);

    // 11. Sign transaction with Privy
    let use_mainnet = std::env::var("SOLANA_NETWORK")
        .map(|n| n.to_lowercase() == "mainnet")
        .unwrap_or(false);

    let signed_tx_base64 = privy_client
        .server_wallet_sign(server_wallet_id, &tx_base64, use_mainnet)
        .await
        .map_err(|e| {
            tracing::error!(
                error = %e,
                server_wallet_id = %server_wallet_id,
                "Failed to sign claim transaction via server wallet"
            );
            AppError::Internal(format!("Transaction signing failed: {e}"))
        })?;

    tracing::info!(
        server_wallet_id = %server_wallet_id,
        "Claim transaction signed, now submitting..."
    );

    // 12. Send signed transaction
    let signature = sol_client
        .send_raw_transaction(&signed_tx_base64)
        .await
        .map_err(|e| {
            AppError::ServiceUnavailable(format!(
                "Failed to send transaction: {}",
                match e {
                    token_trading::TradingError::TransactionFailed(msg) => msg,
                    token_trading::TradingError::RpcError(msg) => msg,
                    _ => format!("{e}"),
                }
            ))
        })?;

    tracing::info!(
        signature = %signature,
        amount_claimed = max_amount,
        "Tokens claimed successfully"
    );

    Ok(Json(ClaimVestingResponse {
        signature,
        amount_claimed: max_amount.to_string(),
        escrow_address,
    }))
}

/// Response from initializing user token account
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct InitializeUserTokenAccountResponse {
    /// Transaction signature
    pub signature: String,
    /// User token account PDA address
    pub user_token_account: String,
}

/// Request to update private stream base token amount (`ps_base_amount`) for a pool
#[derive(Debug, Deserialize, ToSchema)]
pub struct UpdatePrivateStreamTokenAmountRequest {
    /// Token mint address (Token-2022)
    pub token_mint: String,
    /// New private stream base token amount
    pub ps_base_amount: u64,
}

/// Response from updating private stream base token amount
#[derive(Debug, Serialize, ToSchema)]
pub struct UpdatePrivateStreamTokenAmountResponse {
    /// Transaction signature
    pub signature: String,
}

/// Per-token trading fee item for a creator
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct CreatorTokenTradingFeeItem {
    /// Token mint address
    pub token_mint: String,
    /// Virtual pool address
    pub pool_address: String,
    /// Available to claim (unclaimed) creator quote fee in SOL.
    /// This is derived from on-chain `creator_quote_fee` and becomes 0 after claiming.
    pub creator_quote_fee_sol: f64,
    /// Total earned creator quote fee in SOL (claimed + unclaimed).
    pub total_earned_sol: f64,
}

/// Aggregated trading fees for all tokens minted by a creator
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct GetCreatorTradingFeesResponse {
    /// Creator wallet address
    pub creator: String,
    /// Sum of available-to-claim (unclaimed) creator_quote_fee across all tokens in SOL
    pub total_creator_quote_fee_sol: f64,
    /// Sum of total earned (claimed + unclaimed) across all tokens in SOL
    pub total_earned_sol: f64,
    /// Per-token breakdown
    pub tokens: Vec<CreatorTokenTradingFeeItem>,
}

#[utoipa::path(
    post,
    path = "/api/v1/token/private-stream/update-amount",
    request_body = UpdatePrivateStreamTokenAmountRequest,
    responses(
        (status = 200, description = "Private stream base token amount updated", body = UpdatePrivateStreamTokenAmountResponse),
        (status = 400, description = "Bad request"),
        (status = 403, description = "Forbidden"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Token",
    security(("bearer_auth" = []))
)]
pub async fn update_private_stream_token_amount(
    State(state): State<AppState>,
    Extension(_correlation_id): Extension<CorrelationId>,
    user: crate::middleware::TradingUser,
    Json(request): Json<UpdatePrivateStreamTokenAmountRequest>,
) -> Result<Json<UpdatePrivateStreamTokenAmountResponse>> {
    tracing::info!(
        user_id = %user.user_id,
        token_mint = %request.token_mint,
        ps_base_amount = request.ps_base_amount,
        "Updating private stream base token amount"
    );

    // 1. Get Privy client
    let privy_client = state
        .privy_client
        .as_ref()
        .ok_or_else(|| AppError::ServiceUnavailable("Privy client not available".into()))?;

    // 2. Get server wallet info (token creator)
    let server_wallet_id = user
        .server_wallet_id
        .as_ref()
        .ok_or_else(|| AppError::Forbidden("Server wallet not configured".into()))?;
    let server_wallet_address = user
        .server_wallet_address
        .as_ref()
        .ok_or_else(|| AppError::Forbidden("Server wallet address not found".into()))?;

    let creator_pubkey = Pubkey::from_str(server_wallet_address)
        .map_err(|_| AppError::BadRequest("Invalid server wallet address".into()))?;

    // 3. Look up indexed token by mint to find pool + creator
    let token_mint = request.token_mint.clone();
    let token = state
        .token_indexing_queries
        .get_token_by_mint(&token_mint)
        .await
        .map_err(|e| AppError::Internal(format!("DB error: {e}")))?
        .ok_or_else(|| AppError::NotFound(format!("Token {token_mint} not found")))?;

    // Ensure requesting wallet is the token creator
    if token.creator_address != creator_pubkey.to_string() {
        return Err(AppError::Forbidden(
            "Only the token creator can update private stream amount".into(),
        ));
    }

    let pool_address = token.virtual_pool_address.ok_or_else(|| {
        AppError::Internal("No virtual_pool_address recorded for this token".into())
    })?;

    let pool_pubkey = Pubkey::from_str(&pool_address).map_err(|_| {
        AppError::Internal(format!(
            "Invalid virtual_pool_address stored for token: {pool_address}"
        ))
    })?;

    // 4. Build update_ps_base_amount instruction
    let update_ix =
        update_ps_base_amount_instruction(&pool_pubkey, &creator_pubkey, request.ps_base_amount)
            .map_err(|e| AppError::Internal(format!("Failed to build instruction: {e}")))?;

    // 5. Build transaction
    let sol_client = SolanaClient::from_env();
    let recent_blockhash = sol_client.get_latest_blockhash().await.map_err(|e| {
        AppError::ServiceUnavailable(format!(
            "Failed to get blockhash: {}",
            match e {
                token_trading::TradingError::RpcError(msg) => msg,
                _ => format!("{e}"),
            }
        ))
    })?;

    let message = Message::new(&[update_ix], Some(&creator_pubkey));
    let mut transaction = Transaction::new_unsigned(message);
    transaction.message.recent_blockhash = recent_blockhash;

    // 6. Serialize and sign transaction
    let tx_bytes = bincode::serialize(&transaction)
        .map_err(|e| AppError::Internal(format!("Failed to serialize transaction: {e}")))?;
    let tx_base64 = general_purpose::STANDARD.encode(&tx_bytes);

    let use_mainnet = std::env::var("SOLANA_NETWORK")
        .map(|n| n.to_lowercase() == "mainnet")
        .unwrap_or(false);

    let signed_tx_base64 = privy_client
        .server_wallet_sign(server_wallet_id, &tx_base64, use_mainnet)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "Failed to sign transaction");
            AppError::Internal(format!("Transaction signing failed: {e}"))
        })?;

    // 7. Get trading service
    let trading_service = state
        .trading_service
        .as_ref()
        .ok_or_else(|| AppError::ServiceUnavailable("Trading service not available".into()))?;

    // 8. Send transaction
    let signature = trading_service
        .send_signed_transaction(&signed_tx_base64)
        .await
        .map_err(|e| {
            AppError::ServiceUnavailable(format!(
                "Failed to send transaction: {}",
                match e {
                    token_trading::TradingError::TransactionFailed(msg) => msg,
                    token_trading::TradingError::RpcError(msg) => msg,
                    _ => format!("{e}"),
                }
            ))
        })?;

    tracing::info!(
        signature = %signature,
        "Transaction submitted, waiting for confirmation..."
    );

    // 9. Wait for confirmation
    trading_service
        .confirm_transaction(&signature, token_trading::CONFIRMATION_TIMEOUT_SECS)
        .await
        .map_err(|e| {
            tracing::error!(
                error = %e,
                signature = %signature,
                "Transaction confirmation failed or timed out"
            );
            AppError::ServiceUnavailable(format!(
                "Transaction failed: {}",
                match e {
                    token_trading::TradingError::TransactionFailed(msg) => msg,
                    token_trading::TradingError::RpcError(msg) => msg,
                    _ => format!("{e}"),
                }
            ))
        })?;

    Ok(Json(UpdatePrivateStreamTokenAmountResponse { signature }))
}

/// GET /api/v1/token/creator/trading-fees
///
/// Returns current creator trading fees (using on-chain `creator_quote_fee`)
/// for all tokens minted by the authenticated creator.
#[derive(Debug, Deserialize, IntoParams)]
pub struct CreatorTradingFeesQuery {
    /// Optional token mint. If provided, response is scoped to this token only.
    #[serde(rename = "tokenMint")]
    pub token_mint: Option<String>,
}

#[utoipa::path(
    get,
    path = "/api/v1/token/creator/trading-fees",
    params(CreatorTradingFeesQuery),
    responses(
        (status = 200, description = "Creator trading fees retrieved", body = GetCreatorTradingFeesResponse),
        (status = 403, description = "Forbidden"),
        (status = 404, description = "Token not found"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Token",
    security(("bearer_auth" = []))
)]
pub async fn get_creator_trading_fees(
    State(state): State<AppState>,
    Query(query): Query<CreatorTradingFeesQuery>,
    Extension(_correlation_id): Extension<CorrelationId>,
    user: crate::middleware::TradingUser,
) -> Result<Json<GetCreatorTradingFeesResponse>> {
    // Resolve creator wallet address (server wallet)
    let creator_address = user
        .server_wallet_address
        .as_ref()
        .ok_or_else(|| AppError::Forbidden("Server wallet address not found".into()))?
        .clone();

    tracing::info!(
        user_id = %user.user_id,
        creator_address = %creator_address,
        token_mint = ?query.token_mint,
        "Getting creator trading fees"
    );

    // 0. Cache check
    if let Some(cache_service) = &state.cache_service {
        if let Some(ref token_mint) = query.token_mint {
            if let Ok(Some(cached)) = cache_service
                .token_cache
                .get_creator_trading_fees_for_token::<GetCreatorTradingFeesResponse>(
                    &creator_address,
                    token_mint,
                )
                .await
            {
                tracing::debug!(
                    creator_address = %creator_address,
                    token_mint = %token_mint,
                    "Cache hit for creator trading fees (token-scoped)"
                );
                return Ok(Json(cached));
            }
        } else if let Ok(Some(cached)) = cache_service
            .token_cache
            .get_creator_trading_fees::<GetCreatorTradingFeesResponse>(&creator_address)
            .await
        {
            tracing::debug!(
                creator_address = %creator_address,
                "Cache hit for creator trading fees"
            );
            return Ok(Json(cached));
        }
    }

    tracing::debug!(
        creator_address = %creator_address,
        "Cache miss for creator trading fees"
    );

    // 1. Get all tokens launched by this creator (mint + pool)
    let tokens = state
        .token_indexing_queries
        .get_tokens_by_creator(&creator_address)
        .await
        .map_err(|e| AppError::Internal(format!("DB error: {e}")))?;

    // If token_mint was provided, scope to that token only
    let tokens = if let Some(ref token_mint) = query.token_mint {
        let scoped: Vec<(String, String)> = tokens
            .into_iter()
            .filter(|(mint, _)| mint == token_mint)
            .collect();
        if scoped.is_empty() {
            return Err(AppError::NotFound(format!(
                "Token {token_mint} not found for creator"
            )));
        }
        scoped
    } else {
        tokens
    };

    // 1b. Ensure token_rewards rows exist so total earned can be computed (claimed + unclaimed).
    let token_mints: Vec<String> = tokens.iter().map(|(m, _)| m.clone()).collect();
    state
        .token_indexing_queries
        .upsert_token_rewards_for_creator(&creator_address, &token_mints)
        .await
        .map_err(|e| AppError::Internal(format!("DB error upserting token rewards: {e}")))?;

    let claimed_map = state
        .token_indexing_queries
        .get_claimed_lamports_by_token_mints(&token_mints)
        .await
        .map_err(|e| AppError::Internal(format!("DB error loading token rewards: {e}")))?;

    let sol_client = SolanaClient::from_env();
    let mut items: Vec<CreatorTokenTradingFeeItem> = Vec::new();
    let mut total_fee_lamports: u128 = 0;
    let mut total_earned_lamports: u128 = 0;

    // 2. For each pool, decode VirtualPool and read creator_quote_fee
    for (token_mint, pool_address) in tokens {
        if pool_address.is_empty() {
            continue;
        }

        let pool_pubkey = match TradingPubkey::from_str(&pool_address) {
            Ok(p) => p,
            Err(_) => {
                tracing::warn!(
                    pool_address = %pool_address,
                    "Skipping token with invalid pool address in DB"
                );
                continue;
            }
        };

        let account_data = match sol_client.get_account_data(&pool_pubkey).await {
            Ok(data) => data,
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    pool_address = %pool_address,
                    "Failed to fetch virtual pool account data; skipping"
                );
                continue;
            }
        };

        let decoded = match decode_virtual_pool(&account_data) {
            Some(v) => v,
            None => {
                tracing::warn!(
                    pool_address = %pool_address,
                    "Failed to decode virtual pool; skipping"
                );
                continue;
            }
        };

        let fee_lamports = decoded.creator_quote_fee as u128;
        if fee_lamports == 0 && query.token_mint.is_none() {
            continue;
        }

        total_fee_lamports += fee_lamports;

        let claimed_lamports = claimed_map
            .get(&token_mint)
            .and_then(|d| d.to_u128())
            .unwrap_or(0);
        let earned_lamports = claimed_lamports + fee_lamports;
        total_earned_lamports += earned_lamports;

        // Convert lamports to SOL
        let fee_sol = (fee_lamports as f64) / 1_000_000_000.0;
        let total_earned_sol = (earned_lamports as f64) / 1_000_000_000.0;
        items.push(CreatorTokenTradingFeeItem {
            token_mint,
            pool_address,
            creator_quote_fee_sol: fee_sol,
            total_earned_sol,
        });
    }

    let total_fee_sol = (total_fee_lamports as f64) / 1_000_000_000.0;
    let total_earned_sol = (total_earned_lamports as f64) / 1_000_000_000.0;

    let response = GetCreatorTradingFeesResponse {
        creator: creator_address.clone(),
        total_creator_quote_fee_sol: total_fee_sol,
        total_earned_sol,
        tokens: items,
    };

    // 3. Cache result
    if let Some(cache_service) = &state.cache_service {
        if let Some(ref token_mint) = query.token_mint {
            if let Err(e) = cache_service
                .token_cache
                .cache_creator_trading_fees_for_token(&creator_address, token_mint, &response)
                .await
            {
                tracing::warn!(error = %e, "Failed to cache creator trading fees (token-scoped)");
            }
        } else if let Err(e) = cache_service
            .token_cache
            .cache_creator_trading_fees(&creator_address, &response)
            .await
        {
            tracing::warn!(error = %e, "Failed to cache creator trading fees");
        }
    }

    Ok(Json(response))
}

/// Response from redeeming trading fees for a specific token
#[derive(Debug, Serialize, ToSchema)]
pub struct RedeemTradingFeesResponse {
    /// Transaction signature
    pub signature: String,
}

#[utoipa::path(
    post,
    path = "/api/v1/token/{token_mint}/creator/trading-fees/redeem",
    params(
        ("token_mint" = String, Path, description = "Token mint address (Token-2022)")
    ),
    responses(
        (status = 200, description = "Creator trading fees redeemed", body = RedeemTradingFeesResponse),
        (status = 400, description = "Bad request"),
        (status = 403, description = "Forbidden"),
        (status = 404, description = "Token not found"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Token",
    security(("bearer_auth" = []))
)]
pub async fn redeem_trading_fees_for_token(
    State(state): State<AppState>,
    Extension(_correlation_id): Extension<CorrelationId>,
    user: crate::middleware::TradingUser,
    Path(token_mint): Path<String>,
) -> Result<Json<RedeemTradingFeesResponse>> {
    tracing::info!(
        user_id = %user.user_id,
        token_mint = %token_mint,
        "Redeeming creator trading fees for token"
    );

    // 1. Privy client
    let privy_client = state
        .privy_client
        .as_ref()
        .ok_or_else(|| AppError::ServiceUnavailable("Privy client not available".into()))?;

    // 2. Creator wallet (server wallet)
    let server_wallet_id = user
        .server_wallet_id
        .as_ref()
        .ok_or_else(|| AppError::Forbidden("Server wallet not configured".into()))?;
    let server_wallet_address = user
        .server_wallet_address
        .as_ref()
        .ok_or_else(|| AppError::Forbidden("Server wallet address not found".into()))?;

    let creator_pubkey = Pubkey::from_str(server_wallet_address)
        .map_err(|_| AppError::BadRequest("Invalid server wallet address".into()))?;

    // 3. Lookup token by mint to get pool + creator
    let token = state
        .token_indexing_queries
        .get_token_by_mint(&token_mint)
        .await
        .map_err(|e| AppError::Internal(format!("DB error: {e}")))?
        .ok_or_else(|| AppError::NotFound(format!("Token {token_mint} not found")))?;

    // Enforce creator
    if token.creator_address != creator_pubkey.to_string() {
        return Err(AppError::Forbidden(
            "Only the token creator can redeem trading fees".into(),
        ));
    }

    let pool_address = token.virtual_pool_address.ok_or_else(|| {
        AppError::Internal("No virtual_pool_address recorded for this token".into())
    })?;

    let pool_pubkey = Pubkey::from_str(&pool_address).map_err(|_| {
        AppError::Internal(format!(
            "Invalid virtual_pool_address stored for token: {pool_address}"
        ))
    })?;
    let base_mint_pubkey = Pubkey::from_str(&token_mint)
        .map_err(|_| AppError::BadRequest("Invalid token mint address".into()))?;

    // 4. Fetch current creator_quote_fee from on-chain virtual pool
    let sol_client = SolanaClient::from_env();
    let pool_account_data = sol_client
        .get_account_data(&pool_pubkey)
        .await
        .map_err(|e| {
            AppError::ServiceUnavailable(format!(
                "Failed to fetch virtual pool account data: {}",
                match e {
                    token_trading::TradingError::RpcError(msg) => msg,
                    _ => format!("{e}"),
                }
            ))
        })?;

    let decoded_pool = decode_virtual_pool(&pool_account_data).ok_or_else(|| {
        AppError::Internal("Failed to decode virtual pool account for trading fees".into())
    })?;

    let creator_quote_fee = decoded_pool.creator_quote_fee;
    if creator_quote_fee == 0 {
        return Err(AppError::BadRequest(
            "No creator trading fees available to redeem".into(),
        ));
    }

    // 5. Ensure creator ATAs exist for base & quote (idempotent creation)
    let base_ata = get_associated_token_address_with_program_id(
        &creator_pubkey,
        &base_mint_pubkey,
        &TOKEN_2022_PROGRAM_ID,
    );
    let quote_ata = get_associated_token_address_with_program_id(
        &creator_pubkey,
        &token_trading::QUOTE_MINT,
        &SPL_TOKEN_PROGRAM_ID,
    );

    // Convert ATAs to sdk Pubkey for SolanaClient
    let base_ata_sdk = Pubkey::new_from_array(base_ata.to_bytes());
    let quote_ata_sdk = Pubkey::new_from_array(quote_ata.to_bytes());

    let mut instructions = Vec::new();

    // Create base ATA if missing (even though we currently only claim quote)
    if sol_client.get_account_data(&base_ata_sdk).await.is_err() {
        let ix = create_associated_token_account(
            &creator_pubkey,
            &creator_pubkey,
            &base_mint_pubkey,
            &TOKEN_2022_PROGRAM_ID,
        );
        instructions.push(ix);
    }

    // Create quote ATA if missing
    if sol_client.get_account_data(&quote_ata_sdk).await.is_err() {
        let ix = create_associated_token_account(
            &creator_pubkey,
            &creator_pubkey,
            &token_trading::QUOTE_MINT,
            &SPL_TOKEN_PROGRAM_ID,
        );
        instructions.push(ix);
    }

    // 6. Build on-chain instruction (claim only quote fees)
    let claim_ix = token_trading::claim_creator_trading_fee_instruction(
        &pool_pubkey,
        &base_mint_pubkey,
        &creator_pubkey,
        creator_quote_fee,
    )
    .map_err(|e| AppError::Internal(format!("Failed to build instruction: {e}")))?;

    instructions.push(claim_ix);

    // 7. Build transaction
    let recent_blockhash = sol_client.get_latest_blockhash().await.map_err(|e| {
        AppError::ServiceUnavailable(format!(
            "Failed to get blockhash: {}",
            match e {
                token_trading::TradingError::RpcError(msg) => msg,
                _ => format!("{e}"),
            }
        ))
    })?;

    let message = Message::new(&instructions, Some(&creator_pubkey));
    let mut transaction = Transaction::new_unsigned(message);
    transaction.message.recent_blockhash = recent_blockhash;

    // 6. Serialize and sign transaction
    let tx_bytes = bincode::serialize(&transaction)
        .map_err(|e| AppError::Internal(format!("Failed to serialize transaction: {e}")))?;
    let tx_base64 = general_purpose::STANDARD.encode(&tx_bytes);

    let use_mainnet = std::env::var("SOLANA_NETWORK")
        .map(|n| n.to_lowercase() == "mainnet")
        .unwrap_or(false);

    let signed_tx_base64 = privy_client
        .server_wallet_sign(server_wallet_id, &tx_base64, use_mainnet)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "Failed to sign transaction");
            AppError::Internal(format!("Transaction signing failed: {e}"))
        })?;

    // 7. Trading service
    let trading_service = state
        .trading_service
        .as_ref()
        .ok_or_else(|| AppError::ServiceUnavailable("Trading service not available".into()))?;

    // 8. Send transaction
    let signature = trading_service
        .send_signed_transaction(&signed_tx_base64)
        .await
        .map_err(|e| {
            AppError::ServiceUnavailable(format!(
                "Failed to send transaction: {}",
                match e {
                    token_trading::TradingError::TransactionFailed(msg) => msg,
                    token_trading::TradingError::RpcError(msg) => msg,
                    _ => format!("{e}"),
                }
            ))
        })?;

    tracing::info!(
        signature = %signature,
        "Transaction submitted, waiting for confirmation..."
    );

    // 9. Wait for confirmation
    trading_service
        .confirm_transaction(&signature, token_trading::CONFIRMATION_TIMEOUT_SECS)
        .await
        .map_err(|e| {
            tracing::error!(
                error = %e,
                signature = %signature,
                "Transaction confirmation failed or timed out"
            );
            AppError::ServiceUnavailable(format!(
                "Transaction failed: {}",
                match e {
                    token_trading::TradingError::TransactionFailed(msg) => msg,
                    token_trading::TradingError::RpcError(msg) => msg,
                    _ => format!("{e}"),
                }
            ))
        })?;

    // 10. Invalidate creator trading fees cache
    if let Some(cache_service) = &state.cache_service {
        if let Err(e) = cache_service
            .token_cache
            .invalidate_creator_trading_fees(
                user.server_wallet_address.as_deref().unwrap_or_default(),
            )
            .await
        {
            tracing::warn!(
                error = %e,
                "Failed to invalidate creator trading fees cache after redeem"
            );
        }

        // Also invalidate token-scoped cache for this token
        if let Some(creator_address) = user.server_wallet_address.as_deref() {
            if let Err(e) = cache_service
                .token_cache
                .invalidate_creator_trading_fees_for_token(creator_address, &token_mint)
                .await
            {
                tracing::warn!(
                    error = %e,
                    token_mint = %token_mint,
                    "Failed to invalidate creator trading fees (token-scoped) cache after redeem"
                );
            }
        }
    }

    // 11. Persist claimed amount so total earned remains stable after claim.
    // Best-effort: the on-chain claim already happened; if this fails we log but still return success.
    if let Err(e) = state
        .token_indexing_queries
        .add_claimed_lamports_for_token(server_wallet_address, &token_mint, creator_quote_fee)
        .await
    {
        tracing::warn!(
            error = %e,
            token_mint = %token_mint,
            "Failed to persist claimed lamports to token_rewards"
        );
    }

    Ok(Json(RedeemTradingFeesResponse { signature }))
}

#[utoipa::path(
    post,
    path = "/api/v1/token/{token_mint}/initialize-account",
    params(("token_mint" = String, Path, description = "Token mint address")),
    responses(
        (status = 200, description = "User token account initialized successfully", body = InitializeUserTokenAccountResponse),
        (status = 400, description = "Bad request"),
        (status = 403, description = "Forbidden"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Token",
    security(("bearer_auth" = []))
)]
pub async fn initialize_user_token_account(
    State(state): State<AppState>,
    Extension(_correlation_id): Extension<CorrelationId>,
    user: crate::middleware::TradingUser,
    Path(token_mint): Path<String>,
) -> Result<Json<InitializeUserTokenAccountResponse>> {
    tracing::info!(
        user_id = %user.user_id,
        token_mint = %token_mint,
        "Initializing user token account"
    );

    // 1. Get Privy client
    let privy_client = state
        .privy_client
        .as_ref()
        .ok_or_else(|| AppError::ServiceUnavailable("Privy client not available".into()))?;

    // 2. Get server wallet info
    let server_wallet_id = user
        .server_wallet_id
        .as_ref()
        .ok_or_else(|| AppError::Forbidden("Server wallet not configured".into()))?;
    let server_wallet_address = user
        .server_wallet_address
        .as_ref()
        .ok_or_else(|| AppError::Forbidden("Server wallet address not found".into()))?;

    let payer_pubkey = Pubkey::from_str(server_wallet_address)
        .map_err(|_| AppError::BadRequest("Invalid server wallet address".into()))?;

    // 3. Parse token mint
    let token_mint_pubkey = Pubkey::from_str(&token_mint)
        .map_err(|_| AppError::BadRequest("Invalid token mint address".into()))?;

    // 4. Derive user token account PDA
    let (user_token_account, _) =
        token_trading::pda::derive_user_token_account_pda(&payer_pubkey, &token_mint_pubkey);

    // 5. Check if account already exists
    let sol_client = SolanaClient::from_env();
    let account_exists = sol_client
        .get_account_data(&user_token_account)
        .await
        .is_ok();

    if account_exists {
        tracing::info!(
            user_token_account = %user_token_account,
            "User token account already exists"
        );
        return Ok(Json(InitializeUserTokenAccountResponse {
            signature: "already_initialized".to_string(),
            user_token_account: user_token_account.to_string(),
        }));
    }

    // 6. Build initialize instruction
    let init_ix = token_trading::build_initialize_user_token_account_instruction(
        &payer_pubkey,
        &token_mint_pubkey,
    )
    .map_err(|e| AppError::Internal(format!("Failed to build instruction: {e}")))?;

    // 7. Build transaction
    let recent_blockhash = sol_client.get_latest_blockhash().await.map_err(|e| {
        AppError::ServiceUnavailable(format!(
            "Failed to get blockhash: {}",
            match e {
                token_trading::TradingError::RpcError(msg) => msg,
                _ => format!("{e}"),
            }
        ))
    })?;

    let message = Message::new(&[init_ix], Some(&payer_pubkey));
    let mut transaction = Transaction::new_unsigned(message);
    transaction.message.recent_blockhash = recent_blockhash;

    // 8. Serialize transaction to base64
    let tx_bytes = bincode::serialize(&transaction)
        .map_err(|e| AppError::Internal(format!("Failed to serialize transaction: {e}")))?;
    let tx_base64 = general_purpose::STANDARD.encode(&tx_bytes);

    // 9. Sign transaction with Privy
    let use_mainnet = std::env::var("SOLANA_NETWORK")
        .map(|n| n.to_lowercase() == "mainnet")
        .unwrap_or(false);

    let signed_tx_base64 = privy_client
        .server_wallet_sign(server_wallet_id, &tx_base64, use_mainnet)
        .await
        .map_err(|e| {
            tracing::error!(
                error = %e,
                server_wallet_id = %server_wallet_id,
                "Failed to sign transaction via server wallet"
            );
            AppError::Internal(format!("Transaction signing failed: {e}"))
        })?;

    tracing::info!(
        server_wallet_id = %server_wallet_id,
        "Transaction signed, now submitting..."
    );

    // 10. Send signed transaction
    let signature = sol_client
        .send_raw_transaction(&signed_tx_base64)
        .await
        .map_err(|e| {
            AppError::ServiceUnavailable(format!(
                "Failed to send transaction: {}",
                match e {
                    token_trading::TradingError::TransactionFailed(msg) => msg,
                    token_trading::TradingError::RpcError(msg) => msg,
                    _ => format!("{e}"),
                }
            ))
        })?;

    tracing::info!(
        signature = %signature,
        user_token_account = %user_token_account,
        "User token account initialized successfully"
    );

    Ok(Json(InitializeUserTokenAccountResponse {
        signature,
        user_token_account: user_token_account.to_string(),
    }))
}

/// Response from checking user token account status
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct UserTokenAccountStatusResponse {
    /// Whether the user token account exists
    pub exists: bool,
    /// User token account PDA address
    pub user_token_account: String,
}

#[derive(Debug, Deserialize, IntoParams)]
pub struct UserTokenAccountStatusQuery {
    /// Wallet address to check (defaults to authenticated user's server wallet if not provided)
    pub wallet_address: Option<String>,
}

#[utoipa::path(
    get,
    path = "/api/v1/token/{token_mint}/account-status",
    params(
        ("token_mint" = String, Path, description = "Token mint address"),
        UserTokenAccountStatusQuery
    ),
    responses(
        (status = 200, description = "User token account status", body = UserTokenAccountStatusResponse),
        (status = 400, description = "Bad request"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Token"
)]
pub async fn get_user_token_account_status(
    State(_state): State<AppState>,
    Extension(_correlation_id): Extension<CorrelationId>,
    Path(token_mint): Path<String>,
    Query(params): Query<UserTokenAccountStatusQuery>,
) -> Result<Json<UserTokenAccountStatusResponse>> {
    tracing::debug!(
        token_mint = %token_mint,
        "Checking user token account status"
    );

    // 1. Get wallet address from query parameter
    let wallet_address = params
        .wallet_address
        .ok_or_else(|| AppError::BadRequest("wallet_address query parameter is required".into()))?;

    let payer_pubkey = Pubkey::from_str(&wallet_address)
        .map_err(|_| AppError::BadRequest("Invalid wallet address".into()))?;

    // 2. Parse token mint
    let token_mint_pubkey = Pubkey::from_str(&token_mint)
        .map_err(|_| AppError::BadRequest("Invalid token mint address".into()))?;

    // 3. Derive user token account PDA
    let (user_token_account, _) =
        token_trading::pda::derive_user_token_account_pda(&payer_pubkey, &token_mint_pubkey);

    // 4. Check if account exists
    let sol_client = SolanaClient::from_env();
    let exists = sol_client
        .get_account_data(&user_token_account)
        .await
        .is_ok();

    tracing::debug!(
        user_token_account = %user_token_account,
        exists = exists,
        "User token account status checked"
    );

    Ok(Json(UserTokenAccountStatusResponse {
        exists,
        user_token_account: user_token_account.to_string(),
    }))
}

#[utoipa::path(
    get,
    path = "/api/v1/token/analytics/{token_mint}",
    params(("token_mint" = String, Path, description = "Token mint address")),
    responses(
        (status = 200, description = "Token analytics", body = TokenAnalyticsResponse),
        (status = 404, description = "Token not found"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Token"
)]
pub async fn get_token_analytics(
    State(state): State<AppState>,
    Extension(_correlation_id): Extension<CorrelationId>,
    Path(token_mint): Path<String>,
) -> Result<Json<TokenAnalyticsResponse>> {
    let http_client = Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .map_err(|e| AppError::Internal(format!("HTTP client error: {e}")))?;

    // Validate token exists first
    let token_details = state
        .token_indexing_queries
        .get_token_by_mint(&token_mint)
        .await
        .map_err(|e| AppError::Internal(format!("DB error: {e}")))?
        .ok_or_else(|| AppError::NotFound(format!("Token {token_mint} not found")))?;

    // Get SOL/USD price from cache (refreshed by background job every 30s)
    let sol_usd_price = get_sol_price_usd(state.cache_client.as_deref(), "token_analytics").await;

    // Get the details from the token metadata json
    let response = http_client
        .get(&token_details.token_uri)
        .send()
        .await
        .map_err(|e| AppError::Internal(format!("Error getting token metadata: {e}")))?;

    let response_text = response
        .text()
        .await
        .map_err(|e| AppError::Internal(format!("Error parsing token metadata: {e}")))?;

    let mut token_description = String::new();
    let mut token_image_url = String::new();

    // Parse token metadata JSON
    if let Ok(meta_json) = serde_json::from_str::<serde_json::Value>(&response_text) {
        token_description = meta_json
            .get("description")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        token_image_url = meta_json
            .get("image")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
    } else {
        tracing::warn!("Failed to parse token metadata JSON");
    }

    let token_metrics = state
        .trade_indexing_queries
        .get_token_metrics(&token_mint, sol_usd_price)
        .await
        .map_err(|e| AppError::Internal(format!("DB error: {e}")))?;

    let price_sol = token_metrics.current_price_in_sol.to_f64().unwrap_or(0.0);

    let volume = TokenVolumeMetrics {
        vol_5m: token_metrics.volume_5m.to_f64().unwrap_or(0.0),
        vol_1h: token_metrics.volume_1h.to_f64().unwrap_or(0.0),
        vol_6h: token_metrics.volume_6h.to_f64().unwrap_or(0.0),
        vol_24h: token_metrics.volume_24h.to_f64().unwrap_or(0.0),
    };

    let pnl = TokenPnlMetrics {
        pnl_5m: token_metrics.pnl_5m.to_f64().unwrap_or(0.0),
        pnl_1h: token_metrics.pnl_1h.to_f64().unwrap_or(0.0),
        pnl_6h: token_metrics.pnl_6h.to_f64().unwrap_or(0.0),
        pnl_24h: token_metrics.pnl_24h.to_f64().unwrap_or(0.0),
    };

    Ok(Json(TokenAnalyticsResponse {
        token_name: token_details.token_name.clone(),
        token_symbol: token_details.token_symbol.clone(),
        token_description,
        token_image_url,
        token_metadata_url: token_details.token_uri.clone(),
        creator_address: token_details.creator_address.clone(),
        config_address: token_details.config_address.unwrap_or_default(),
        pool_address: token_details.virtual_pool_address.unwrap_or_default(),
        price_sol,
        price_usd: price_sol * sol_usd_price,
        volume,
        pnl,
        trades: token_metrics.trades,
    }))
}

/// Response for optimized token details endpoint
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct TokenDetailsResponse {
    pub token_mint: String,
    pub token_name: String,
    pub token_symbol: String,
    pub token_description: String,
    pub token_image_url: String,
    pub price_sol: f64,
    pub price_usd: f64,
    pub market_cap: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_cap_usd: Option<f64>,
    pub change_24h: f64,
    pub volume_24h: f64,
    pub bonding_curve_progress: f64,
    /// Creator wallet address
    pub creator_address: String,
    /// Token creation time (ISO 8601 format)
    pub created_at: String,
    /// All-Time High price in USD (at the time of ATH)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ath_usd: Option<f64>,
    /// Number of current holders (users with net-positive balance)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub holder_count: Option<i64>,
}

async fn resolve_token_market_profile(
    app_state: &AppState,
    token_mint: &str,
) -> crate::services::token_market::TokenMarketProfile {
    let policy = db::TradeV2Queries::new(app_state.db_manager.read_pool().clone())
        .get_token_policy(token_mint)
        .await
        .ok()
        .flatten();
    let pool_exists = db::VirtualPoolQueries::new(app_state.db_manager.read_pool().clone())
        .get_pool_by_token(token_mint)
        .await
        .map(|pool| pool.is_some())
        .unwrap_or(false);

    build_market_profile(
        policy.as_ref(),
        pool_exists,
        &majors_allowlist_from_env(),
        &owned_read_majors_allowlist_from_env(),
        token_mint,
    )
}

fn tracker_token_to_ws_details(
    token_mint: &str,
    tracker: &SolanaTrackerTokenRecord,
    sol_usd_price: f64,
    ath_usd: Option<f64>,
) -> TokenDetailsData {
    let price_usd = tracker.price_usd.unwrap_or_default();
    let price_sol = if price_usd > 0.0 && sol_usd_price.is_finite() && sol_usd_price > 0.0 {
        Some((price_usd / sol_usd_price).to_string())
    } else {
        None
    };

    TokenDetailsData {
        token_mint: token_mint.to_string(),
        price_usd: price_usd.to_string(),
        price_sol,
        market_cap_usd: tracker.market_cap_usd.unwrap_or_default().to_string(),
        ath_usd: ath_usd.map(|value| value.to_string()),
        price_change_pct_24h: tracker.price_change_pct_24h.unwrap_or_default().to_string(),
        ts: tracker
            .updated_at_ms
            .unwrap_or_else(|| chrono::Utc::now().timestamp_millis()),
    }
}

async fn load_external_tracker_snapshot(
    app_state: &AppState,
    token_mint: &str,
) -> Result<Option<TokenDetailsData>> {
    let token_stats_resolver = TokenStatsResolver::from_state(app_state);
    let sol_usd_price = token_stats_resolver
        .get_sol_usd_price("external_token_snapshot")
        .await;
    let client = Client::builder()
        .timeout(std::time::Duration::from_secs(4))
        .build()
        .map_err(|e| AppError::Internal(format!("HTTP client error: {e}")))?;
    let tracker = fetch_exact_tracker_token(&client, None, token_mint).await;
    let ath_usd = token_stats_resolver.get_ath_usd(token_mint, true).await;
    let snapshot = tracker
        .map(|tracker| tracker_token_to_ws_details(token_mint, &tracker, sol_usd_price, ath_usd));

    if let (Some(trading_cache), Some(details)) =
        (app_state.trading_cache.as_ref(), snapshot.as_ref())
    {
        let cached = CachedTokenDetails {
            token_mint: details.token_mint.clone(),
            price_sol: details.price_sol.clone().unwrap_or_default(),
            price_usd: details.price_usd.clone(),
            market_cap_usd: details.market_cap_usd.clone(),
            ath_usd: details.ath_usd.clone(),
            price_change_pct_24h: details.price_change_pct_24h.clone(),
            updated_at: details.ts,
        };
        if let Err(error) = trading_cache.token_details.set(&cached).await {
            tracing::debug!(
                token_mint = %token_mint,
                error = %error,
                "Failed to seed external token details cache from tracker snapshot"
            );
        }
    }

    Ok(snapshot)
}

async fn load_external_token_metadata(
    http_client: &Client,
    token_uri: Option<&str>,
) -> (String, String) {
    let Some(token_uri) = token_uri.filter(|value| !value.trim().is_empty()) else {
        return (String::new(), String::new());
    };

    match http_client.get(token_uri).send().await {
        Ok(response) => match response.text().await {
            Ok(body) => match serde_json::from_str::<serde_json::Value>(&body) {
                Ok(json) => (
                    json.get("description")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string(),
                    json.get("image")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string(),
                ),
                Err(_) => (String::new(), String::new()),
            },
            Err(_) => (String::new(), String::new()),
        },
        Err(_) => (String::new(), String::new()),
    }
}

pub(crate) async fn build_token_channel_snapshot_from_db(
    app_state: &AppState,
    token_mint: &str,
) -> Result<Option<TokenDetailsData>> {
    let market_profile = resolve_token_market_profile(app_state, token_mint).await;
    if market_profile.is_external_spl() {
        return load_external_tracker_snapshot(app_state, token_mint).await;
    }

    let token_exists = app_state
        .token_indexing_queries
        .get_token_by_mint(token_mint)
        .await
        .map_err(|e| AppError::Internal(format!("DB error loading token for WS snapshot: {e}")))?
        .is_some();
    if !token_exists {
        return Ok(None);
    }

    let token_stats_resolver = TokenStatsResolver::from_state(app_state);

    let sol_usd_price =
        get_sol_price_usd(app_state.cache_client.as_deref(), "token_ws_snapshot").await;

    let metrics = app_state
        .trade_indexing_queries
        .get_token_metrics(token_mint, sol_usd_price)
        .await
        .map_err(|e| {
            AppError::Internal(format!(
                "DB error loading token metrics for WS snapshot: {e}"
            ))
        })?;

    let headline = app_state
        .trade_indexing_queries
        .get_token_headline_metrics(&[token_mint.to_string()])
        .await
        .map_err(|e| {
            AppError::Internal(format!(
                "DB error loading headline metrics for WS snapshot: {e}"
            ))
        })?
        .into_iter()
        .next();

    let latest_snapshots = token_stats_resolver
        .load_latest_trade_snapshots(&[token_mint.to_string()], sol_usd_price)
        .await;
    let latest_market_cap = latest_snapshots
        .get(token_mint)
        .and_then(|snapshot| snapshot.market_cap);
    let hot_store_market_cap = token_stats_resolver
        .get_hot_store_market_cap(token_mint)
        .await;
    let live_details = token_stats_resolver
        .load_live_token_details_override(token_mint)
        .await;
    let details_metrics = app_state
        .trade_indexing_queries
        .get_token_details_metrics(token_mint)
        .await
        .ok();

    let resolved_market_cap = resolve_market_cap(
        live_details.and_then(|details| details.market_cap_usd),
        headline
            .as_ref()
            .and_then(|h| h.market_cap.as_ref().and_then(|d| d.to_f64())),
        latest_market_cap,
        hot_store_market_cap,
        sol_usd_price,
    );

    tracing::debug!(
        token_mint = %token_mint,
        market_cap_source = resolved_market_cap.source,
        snapshot_source = "db_fallback",
        "Built token channel snapshot from DB fallback"
    );

    let price_sol = live_details
        .and_then(|details| details.price_sol)
        .unwrap_or_else(|| metrics.current_price_in_sol.to_f64().unwrap_or(0.0));
    let price_usd = live_details
        .and_then(|details| details.price_usd)
        .unwrap_or_else(|| {
            metrics
                .current_price_in_usd
                .to_f64()
                .unwrap_or(price_sol * sol_usd_price)
        });

    Ok(Some(TokenDetailsData {
        token_mint: token_mint.to_string(),
        price_usd: price_usd.to_string(),
        price_sol: Some(price_sol.to_string()),
        market_cap_usd: resolved_market_cap
            .market_cap_usd
            .unwrap_or(0.0)
            .to_string(),
        ath_usd: details_metrics
            .as_ref()
            .and_then(|m| m.ath_usd.as_ref().and_then(|d| d.to_f64()))
            .map(|v| v.to_string()),
        price_change_pct_24h: metrics.pnl_24h.normalize().to_string(),
        ts: chrono::Utc::now().timestamp_millis(),
    }))
}

#[utoipa::path(
    get,
    path = "/api/v1/token/{token_mint}/details",
    params(("token_mint" = String, Path, description = "Token mint address")),
    responses(
        (status = 200, description = "Token details", body = TokenDetailsResponse),
        (status = 404, description = "Token not found"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Token"
)]
pub async fn get_token_details(
    State(state): State<AppState>,
    Extension(_correlation_id): Extension<CorrelationId>,
    Path(token_mint): Path<String>,
) -> Result<Json<TokenDetailsResponse>> {
    let token_stats_resolver = TokenStatsResolver::from_state(&state);
    let market_profile = resolve_token_market_profile(&state, &token_mint).await;

    // 1. Check cache first for non-external tokens only.
    if !market_profile.is_external_spl() {
        if let Some(cache_service) = &state.cache_service {
            if let Ok(Some(cached)) = cache_service
                .token_cache
                .get_token_details::<TokenDetailsResponse>(&token_mint)
                .await
            {
                tracing::debug!(token_mint = %token_mint, "Cache hit for token details");
                return Ok(Json(cached));
            }
        }
        tracing::debug!(token_mint = %token_mint, "Cache miss for token details");
    }

    if market_profile.is_external_spl() {
        let sol_usd_price = token_stats_resolver
            .get_sol_usd_price("external_token_details")
            .await;
        let client = Client::builder()
            .timeout(std::time::Duration::from_secs(4))
            .build()
            .map_err(|e| AppError::Internal(format!("HTTP client error: {e}")))?;
        let tracker = fetch_exact_tracker_token(&client, None, &token_mint)
            .await
            .ok_or_else(|| {
                AppError::ServiceUnavailable(format!(
                    "External token details unavailable for {token_mint}"
                ))
            })?;
        let db_token = state
            .token_indexing_queries
            .get_token_by_mint(&token_mint)
            .await
            .map_err(|e| AppError::Internal(format!("DB error: {e}")))?;

        let http_client = Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .map_err(|e| AppError::Internal(format!("HTTP client error: {e}")))?;
        let (token_description, mut token_image_url) = load_external_token_metadata(
            &http_client,
            db_token.as_ref().map(|token| token.token_uri.as_str()),
        )
        .await;
        if token_image_url.is_empty() {
            token_image_url = tracker.image_url.clone().unwrap_or_default();
        }

        let details_metrics = state
            .trade_indexing_queries
            .get_token_details_metrics(&token_mint)
            .await
            .ok();

        let price_usd = tracker.price_usd.unwrap_or_default();
        let price_sol = if price_usd > 0.0 && sol_usd_price.is_finite() && sol_usd_price > 0.0 {
            price_usd / sol_usd_price
        } else {
            0.0
        };
        let market_cap_usd = tracker.market_cap_usd;
        let ath_usd = token_stats_resolver.get_ath_usd(&token_mint, true).await;
        let response = TokenDetailsResponse {
            token_mint: token_mint.clone(),
            token_name: db_token
                .as_ref()
                .map(|token| token.token_name.clone())
                .or_else(|| tracker.name.clone())
                .unwrap_or_else(|| token_mint.clone()),
            token_symbol: db_token
                .as_ref()
                .map(|token| token.token_symbol.clone())
                .or_else(|| tracker.symbol.clone())
                .unwrap_or_default(),
            token_description,
            token_image_url,
            price_sol,
            price_usd,
            market_cap: market_cap_usd
                .map(|value| {
                    if sol_usd_price.is_finite() && sol_usd_price > 0.0 {
                        value / sol_usd_price
                    } else {
                        0.0
                    }
                })
                .unwrap_or(0.0),
            market_cap_usd,
            change_24h: tracker.price_change_pct_24h.unwrap_or_default(),
            volume_24h: 0.0,
            bonding_curve_progress: 0.0,
            creator_address: db_token
                .as_ref()
                .map(|token| token.creator_address.clone())
                .unwrap_or_default(),
            created_at: db_token
                .as_ref()
                .map(|token| token.created_at.to_rfc3339())
                .unwrap_or_default(),
            ath_usd,
            holder_count: details_metrics.map(|m| m.holder_count),
        };

        return Ok(Json(response));
    }

    // 2. Validate token exists
    let token = state
        .token_indexing_queries
        .get_token_by_mint(&token_mint)
        .await
        .map_err(|e| AppError::Internal(format!("DB error: {e}")))?
        .ok_or_else(|| AppError::NotFound(format!("Token {token_mint} not found")))?;

    // 3. Get SOL/USD price from cache (refreshed by background job every 30s)
    let sol_usd_price = get_sol_price_usd(state.cache_client.as_deref(), "token_details").await;

    // 4. Get token metrics (includes current_price_in_usd already computed)
    let metrics = state
        .trade_indexing_queries
        .get_token_metrics(&token_mint, sol_usd_price)
        .await
        .map_err(|e| AppError::Internal(format!("DB error: {e}")))?;

    // 5. Get headline metrics (returns Vec, extract first element for single mint)
    let headline = state
        .trade_indexing_queries
        .get_token_headline_metrics(std::slice::from_ref(&token_mint))
        .await
        .map_err(|e| AppError::Internal(format!("DB error: {e}")))?
        .into_iter()
        .next();

    // 6. Fetch metadata (best-effort, don't fail on broken token_uri)
    let http_client = Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .map_err(|e| AppError::Internal(format!("HTTP client error: {e}")))?;

    let (token_description, token_image_url) = match http_client.get(&token.token_uri).send().await
    {
        Ok(response) => match response.text().await {
            Ok(body) => match serde_json::from_str::<serde_json::Value>(&body) {
                Ok(json) => (
                    json.get("description")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string(),
                    json.get("image")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string(),
                ),
                Err(e) => {
                    tracing::warn!(token_mint = %token_mint, error = %e, "Failed to parse metadata");
                    (String::new(), String::new())
                }
            },
            Err(e) => {
                tracing::warn!(token_mint = %token_mint, error = %e, "Failed to read metadata body");
                (String::new(), String::new())
            }
        },
        Err(e) => {
            tracing::warn!(token_mint = %token_mint, error = %e, "Failed to fetch metadata");
            (String::new(), String::new())
        }
    };

    // 7. Fetch details-specific metrics (holder count, ATH USD)
    let details_metrics = state
        .trade_indexing_queries
        .get_token_details_metrics(&token_mint)
        .await
        .ok();

    let latest_trade_snapshots = token_stats_resolver
        .load_latest_trade_snapshots(&[token_mint.clone()], sol_usd_price)
        .await;
    let latest_trade_market_cap = latest_trade_snapshots
        .get(&token_mint)
        .and_then(|snapshot| snapshot.market_cap);
    let hot_store_market_cap = token_stats_resolver
        .get_hot_store_market_cap(&token_mint)
        .await;
    let live_details = token_stats_resolver
        .load_live_token_details_override(&token_mint)
        .await;

    let resolved_market_cap = resolve_market_cap(
        live_details.and_then(|details| details.market_cap_usd),
        headline
            .as_ref()
            .and_then(|h| h.market_cap.as_ref().and_then(|d| d.to_f64())),
        latest_trade_market_cap,
        hot_store_market_cap,
        sol_usd_price,
    );

    tracing::debug!(
        token_mint = %token_mint,
        market_cap_source = resolved_market_cap.source,
        "Resolved token details market cap"
    );

    // 8. Build response
    let price_sol = live_details
        .and_then(|details| details.price_sol)
        .unwrap_or_else(|| metrics.current_price_in_sol.to_f64().unwrap_or(0.0));
    let price_usd = live_details
        .and_then(|details| details.price_usd)
        .unwrap_or_else(|| {
            metrics
                .current_price_in_usd
                .to_f64()
                .unwrap_or(price_sol * sol_usd_price)
        });

    let response = TokenDetailsResponse {
        token_mint: token_mint.clone(),
        token_name: token.token_name,
        token_symbol: token.token_symbol,
        token_description,
        token_image_url,
        price_sol,
        price_usd,
        market_cap: resolved_market_cap.market_cap.unwrap_or(0.0),
        market_cap_usd: resolved_market_cap.market_cap_usd,
        change_24h: metrics.pnl_24h.to_f64().unwrap_or(0.0),
        volume_24h: metrics.volume_24h.to_f64().unwrap_or(0.0),
        bonding_curve_progress: headline
            .as_ref()
            .and_then(|h| h.bonding_curve_progress.as_ref().and_then(|d| d.to_f64()))
            .unwrap_or(0.0),
        creator_address: token.creator_address,
        created_at: token.created_at.to_rfc3339(),
        ath_usd: details_metrics
            .as_ref()
            .and_then(|m| m.ath_usd.as_ref().and_then(|d| d.to_f64())),
        holder_count: details_metrics.map(|m| m.holder_count),
    };

    // 9. Cache the response (fire-and-forget, don't fail on cache error)
    if let Some(cache_service) = &state.cache_service {
        if let Err(e) = cache_service
            .token_cache
            .cache_token_details(&token_mint, &response)
            .await
        {
            tracing::warn!(error = %e, "Failed to cache token details");
        }
    }

    Ok(Json(response))
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct HeldTokenPreview {
    pub token_mint: String,
    pub name: String,
    pub symbol: String,
    pub image_url: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct MyRank {
    pub rank: u64,
    pub pnl_usd: f64,
    pub pnl_sol: f64,
    pub user_id: Uuid,
    pub username: String,
    pub avatar_url: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct TopTrader {
    pub rank: u64,
    pub user_id: Uuid,
    pub username: String,
    pub display_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avatar_url: Option<String>,
    pub pnl_usd: f64,
    pub pnl_sol: f64,
    pub held_token_count: u64,
    pub held_tokens_preview: Vec<HeldTokenPreview>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct TopTradersResponse {
    pub traders: Vec<TopTrader>,
    pub has_more: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    pub my_rank: Option<MyRank>,
}

#[derive(Debug, Deserialize, IntoParams)]
pub struct TopTradersQuery {
    #[param(default = 10)]
    pub limit: Option<i64>,
    /// Timeframe for ranking by trader PnL.
    /// Canonical values: `24h`, `7d`, `30d`, `all`.
    /// Compatibility alias: `1d` is treated as `24h`.
    pub timeframe: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

#[utoipa::path(
    get,
    path = "/api/v1/token/top-traders",
    params(TopTradersQuery),
    responses(
        (status = 200, description = "Top traders by PnL", body = TopTradersResponse),
        (status = 500, description = "Internal server error")
    ),
    tag = "Token",
    security(("bearer_auth" = []))
)]
pub async fn get_top_traders(
    State(state): State<AppState>,
    Extension(_correlation_id): Extension<CorrelationId>,
    user: crate::middleware::OptionalAuthenticatedUser,
    Query(params): Query<TopTradersQuery>,
) -> Result<Json<TopTradersResponse>> {
    let limit = params.limit.unwrap_or(10).clamp(1, 50);
    let cursor_str = params.cursor.as_deref();

    let timeframe_canonical = canonicalize_top_traders_timeframe(&params.timeframe)?;
    let timeframe_for_cache = timeframe_canonical;

    // Get SOL/USD price from cache (refreshed by background job every 30s)
    let sol_usd_price = get_sol_price_usd(state.cache_client.as_deref(), "token_top_traders").await;
    let sol_usd_price_decimal = Decimal::from_f64(sol_usd_price).unwrap_or(Decimal::ZERO);
    let auth_user = user.0;

    // 1. Check existing cache (token_cache)
    if let Some(cache_service) = &state.cache_service {
        if let Ok(Some(cached)) = cache_service
            .token_cache
            .get_top_traders::<TopTradersResponse>(timeframe_for_cache, cursor_str, limit)
            .await
        {
            tracing::debug!(
                timeframe = %timeframe_for_cache,
                cursor = ?cursor_str,
                limit = limit,
                "Returning cached top traders response"
            );
            if auth_user.is_none() {
                return Ok(Json(cached));
            }
        }
    }

    // 2. Cache miss - compute response
    let cursor = cursor_str.and_then(decode_trader_cursor);

    let clickhouse_client = ClickHouseClient::from_env().ok_or_else(|| {
        AppError::ServiceUnavailable(
            "clickhouse_failure_class=disabled; token_top_traders requires ClickHouse".to_string(),
        )
    })?;

    const HOUR_MS: i64 = 60 * 60 * 1000;
    let now_ms = chrono::Utc::now().timestamp_millis();

    // Select the latest `as_of_bucket_ts` with any ranking data, independent of cursor pagination,
    // so both the leaderboard page and "my rank" use the same window.
    let mut selected_from_bucket_ts: Option<i64> = None;
    let mut selected_as_of_bucket_ts: Option<i64> = None;

    for hour_back in 0..=12 {
        let as_of_bucket_ts = bucket_ts_hourly(now_ms - hour_back * HOUR_MS);
        let from_bucket_ts = match timeframe_canonical {
            "all" => None,
            "24h" => Some(as_of_bucket_ts.saturating_sub((24 - 1) as i64 * HOUR_MS)),
            "7d" => Some(as_of_bucket_ts.saturating_sub((7 * 24 - 1) as i64 * HOUR_MS)),
            "30d" => Some(as_of_bucket_ts.saturating_sub((30 * 24 - 1) as i64 * HOUR_MS)),
            _ => None,
        };

        let probe_rows = clickhouse_client
            .fetch_top_traders_pnl_timeframe(from_bucket_ts, as_of_bucket_ts, 1, None)
            .await
            .map_err(|e| AppError::Internal(format!("ClickHouse error: {e}")))?;

        if !probe_rows.is_empty() {
            selected_from_bucket_ts = from_bucket_ts;
            selected_as_of_bucket_ts = Some(as_of_bucket_ts);
            break;
        }
    }

    let mut top_rows = if let Some(as_of_bucket_ts) = selected_as_of_bucket_ts {
        clickhouse_client
            .fetch_top_traders_pnl_timeframe(
                selected_from_bucket_ts,
                as_of_bucket_ts,
                limit as usize,
                cursor,
            )
            .await
            .map_err(|e| AppError::Internal(format!("ClickHouse error: {e}")))?
    } else {
        Vec::new()
    };
    // If we have more than `limit`, the ClickHouse method already requested `limit + 1`.
    let has_more = top_rows.len() > limit as usize;
    if has_more {
        top_rows.truncate(limit as usize);
    }

    // No data: return empty list, but still provide stable cursor/pagination metadata.
    if top_rows.is_empty() {
        let mut response = TopTradersResponse {
            traders: vec![],
            has_more: false,
            next_cursor: None,
            my_rank: None,
        };

        // Compute authenticated user's real rank even if they're not on the current page.
        if let Some(auth) = auth_user.as_ref() {
            if let Some(as_of_bucket_ts) = selected_as_of_bucket_ts {
                let my_rank_row = clickhouse_client
                    .fetch_user_top_trader_rank_pnl_timeframe(
                        auth.user_id,
                        selected_from_bucket_ts,
                        as_of_bucket_ts,
                    )
                    .await
                    .map_err(|e| AppError::Internal(format!("ClickHouse error: {e}")))?;

                if let Some(row) = my_rank_row {
                    // Best-effort avatar.
                    let avatar_url: Option<String> = sqlx::query_scalar(
                        r#"
                        SELECT avatar_url
                        FROM user_profiles
                        WHERE user_id = $1
                        LIMIT 1
                        "#,
                    )
                    .bind(auth.user_id)
                    .fetch_one(state.db_manager.read_pool())
                    .await
                    .ok()
                    .flatten();

                    response.my_rank = Some(MyRank {
                        rank: row.rank,
                        pnl_usd: row.pnl_usd,
                        pnl_sol: row.pnl_sol,
                        user_id: row.user_id,
                        username: auth.username.clone(),
                        avatar_url,
                    });
                }
            }
        }

        return Ok(Json(response));
    }

    let user_ids: Vec<Uuid> = top_rows.iter().map(|r| r.user_id).collect();

    // 3. Enrich traders with Postgres user identity + avatar
    let user_profile_rows = sqlx::query(
        r#"
        SELECT
            u.id,
            u.username,
            up.avatar_url
        FROM users u
        LEFT JOIN user_profiles up ON up.user_id = u.id
        WHERE u.deleted_at IS NULL
          AND u.id = ANY($1::uuid[])
        "#,
    )
    .bind(&user_ids)
    .fetch_all(state.db_manager.read_pool())
    .await
    .map_err(|e| AppError::Internal(format!("DB error (user profiles): {e}")))?;

    #[derive(Debug)]
    struct TraderProfile {
        username: String,
        avatar_url: Option<String>,
    }

    let mut profiles_by_id: HashMap<Uuid, TraderProfile> = HashMap::new();
    for row in user_profile_rows {
        let user_id: Uuid = row.get("id");
        let username: String = row.get("username");
        let avatar_url: Option<String> = row.get("avatar_url");
        profiles_by_id.insert(
            user_id,
            TraderProfile {
                username,
                avatar_url,
            },
        );
    }

    // 4. Held tokens preview per trader (current holdings derived from user_metrics + latest token prices).
    //    Preview tokens are filtered by `token_usd > 5` (per-wallet position) to match your holdings threshold.
    let held_preview_rows =
        fetch_traders_held_tokens_preview(&state.db_manager, &user_ids, sol_usd_price_decimal)
            .await?;

    // 5. Resolve preview token image URLs (best-effort + Redis cache).
    let token_uri_by_mint: HashMap<String, String> = held_preview_rows
        .values()
        .flat_map(|hp| {
            hp.preview_tokens
                .iter()
                .map(|t| (t.token_mint.clone(), t.token_uri.clone()))
        })
        .collect();

    let image_by_mint =
        resolve_token_images_with_cache(state.cache_client.as_deref(), &token_uri_by_mint).await;

    // 6. Build response payload.
    let next_cursor = if has_more {
        top_rows
            .last()
            .map(|r| encode_trader_cursor(r.pnl_sol, r.user_id))
    } else {
        None
    };

    let traders: Vec<TopTrader> = top_rows
        .into_iter()
        .map(|row| {
            let profile = profiles_by_id.get(&row.user_id);
            let username = profile.map(|p| p.username.clone()).unwrap_or_default();
            let display_name = username.clone();
            let avatar_url = profile.and_then(|p| p.avatar_url.clone());

            let held = held_preview_rows.get(&row.user_id);
            let held_token_count = held.map(|h| h.held_token_count).unwrap_or(0);
            let held_tokens_preview = held
                .map(|h| {
                    h.preview_tokens
                        .iter()
                        .map(|t| HeldTokenPreview {
                            token_mint: t.token_mint.clone(),
                            name: t.name.clone(),
                            symbol: t.symbol.clone(),
                            image_url: image_by_mint
                                .get(&t.token_mint)
                                .cloned()
                                .unwrap_or_default(),
                        })
                        .collect()
                })
                .unwrap_or_default();

            TopTrader {
                rank: row.rank,
                user_id: row.user_id,
                username,
                display_name,
                avatar_url,
                pnl_usd: row.pnl_usd,
                pnl_sol: row.pnl_sol,
                held_token_count,
                held_tokens_preview,
            }
        })
        .collect();

    let mut response = TopTradersResponse {
        traders,
        has_more,
        next_cursor,
        my_rank: None,
    };

    // 7. Cache the response
    if let Some(cache_service) = &state.cache_service {
        if let Err(e) = cache_service
            .token_cache
            .cache_top_traders(timeframe_for_cache, cursor_str, limit, &response)
            .await
        {
            tracing::warn!(error = %e, "Failed to cache top traders response");
        }
    }

    // Fill authenticated user's real rank.
    if let Some(auth) = auth_user.as_ref() {
        if let Some(as_of_bucket_ts) = selected_as_of_bucket_ts {
            let my_rank_row = clickhouse_client
                .fetch_user_top_trader_rank_pnl_timeframe(
                    auth.user_id,
                    selected_from_bucket_ts,
                    as_of_bucket_ts,
                )
                .await
                .map_err(|e| AppError::Internal(format!("ClickHouse error: {e}")))?;

            if let Some(row) = my_rank_row {
                let avatar_url: Option<String> = sqlx::query_scalar(
                    r#"
                    SELECT avatar_url
                    FROM user_profiles
                    WHERE user_id = $1
                    LIMIT 1
                    "#,
                )
                .bind(auth.user_id)
                .fetch_one(state.db_manager.read_pool())
                .await
                .ok()
                .flatten();

                response.my_rank = Some(MyRank {
                    rank: row.rank,
                    pnl_usd: row.pnl_usd,
                    pnl_sol: row.pnl_sol,
                    user_id: row.user_id,
                    username: auth.username.clone(),
                    avatar_url,
                });
            }
        }
    }

    Ok(Json(response))
}

fn bucket_ts_hourly(now_ms: i64) -> i64 {
    const BUCKET_MS: i64 = 60 * 60 * 1000;
    (now_ms / BUCKET_MS) * BUCKET_MS
}

fn canonicalize_top_traders_timeframe(raw: &str) -> Result<&'static str> {
    match raw.to_ascii_lowercase().as_str() {
        "24h" | "1d" => Ok("24h"),
        "7d" => Ok("7d"),
        "30d" => Ok("30d"),
        "all" => Ok("all"),
        other => Err(AppError::BadRequest(format!(
            "Unsupported timeframe '{other}'. Allowed: 24h, 7d, 30d, all (and alias 1d)."
        ))),
    }
}

#[derive(Debug, Clone)]
struct HeldTokenPreviewUnresolved {
    token_mint: String,
    name: String,
    symbol: String,
    token_uri: String,
}

#[derive(Debug, Clone)]
struct TraderHeldPreview {
    held_token_count: u64,
    preview_tokens: Vec<HeldTokenPreviewUnresolved>,
}

async fn fetch_traders_held_tokens_preview(
    db_manager: &DatabaseManager,
    user_ids: &[Uuid],
    sol_usd_price_decimal: Decimal,
) -> Result<HashMap<Uuid, TraderHeldPreview>> {
    if user_ids.is_empty() {
        return Ok(HashMap::new());
    }

    let rows = sqlx::query(
        r#"
        WITH
          user_set AS (
            SELECT id, wallet_address, server_wallet_address
            FROM users
            WHERE deleted_at IS NULL
              AND id = ANY($1::uuid[])
          ),
          wallets AS (
            SELECT
              u.id AS user_id,
              LOWER(u.wallet_address) AS wallet_address
            FROM user_set u
            WHERE u.wallet_address IS NOT NULL AND u.wallet_address <> ''

            UNION ALL

            SELECT
              u.id AS user_id,
              LOWER(u.server_wallet_address) AS wallet_address
            FROM user_set u
            WHERE u.server_wallet_address IS NOT NULL AND u.server_wallet_address <> ''
          ),
          net_tokens AS (
            SELECT
              w.user_id,
              w.wallet_address,
              um.token_mint,
              SUM(
                CASE
                  WHEN um.transaction_type = 'buy' THEN um.total_token_spent
                  ELSE -um.total_token_spent
                END
              ) AS net_tokens
            FROM wallets w
            JOIN user_metrics um ON LOWER(um.user_address) = w.wallet_address
            GROUP BY w.user_id, w.wallet_address, um.token_mint
          ),
          relevant_tokens AS (
            SELECT DISTINCT token_mint FROM net_tokens
          ),
          current_prices AS (
            SELECT DISTINCT ON (token_mint)
              token_mint,
              current_price_in_sol
            FROM indexed_trades
            WHERE token_mint IN (SELECT token_mint FROM relevant_tokens)
            ORDER BY token_mint, created_at DESC
          ),
          qualified AS (
            SELECT
              nt.user_id,
              nt.token_mint,
              nt.net_tokens,
              cp.current_price_in_sol,
              (nt.net_tokens * cp.current_price_in_sol * $2::numeric) AS token_usd
            FROM net_tokens nt
            JOIN current_prices cp ON cp.token_mint = nt.token_mint
            WHERE nt.net_tokens > 0
          ),
          filtered AS (
            SELECT *
            FROM qualified
            WHERE token_usd > 5::numeric
          ),
          token_qualified_per_user AS (
            -- Roll up wallet-level qualification to a per-user unique token list.
            -- For ordering, we sum USD across all qualifying wallets.
            SELECT
              user_id,
              token_mint,
              SUM(token_usd) AS token_usd_total
            FROM filtered
            GROUP BY user_id, token_mint
          ),
          held_counts AS (
            SELECT
              user_id,
              COUNT(*)::bigint AS held_token_count
            FROM token_qualified_per_user
            GROUP BY user_id
          ),
          preview_ranked AS (
            SELECT
              t.user_id,
              t.token_mint,
              it.token_name,
              it.token_symbol,
              it.token_uri,
              t.token_usd_total AS token_usd,
              ROW_NUMBER() OVER (
                PARTITION BY t.user_id
                ORDER BY t.token_usd_total DESC, t.token_mint ASC
              ) AS rn
            FROM token_qualified_per_user t
            JOIN indexed_tokens it ON it.token_mint = t.token_mint
          )
        SELECT
          u.id AS user_id,
          COALESCE(hc.held_token_count, 0)::bigint AS held_token_count,
          pr.token_mint,
          pr.token_name,
          pr.token_symbol,
          pr.token_uri,
          pr.rn
        FROM user_set u
        LEFT JOIN held_counts hc ON hc.user_id = u.id
        LEFT JOIN preview_ranked pr
          ON pr.user_id = u.id
         AND pr.rn <= 3
        ORDER BY u.id ASC, pr.rn ASC
        "#,
    )
    .bind(user_ids)
    .bind(sol_usd_price_decimal)
    .fetch_all(db_manager.read_pool())
    .await
    .map_err(|e| AppError::Internal(format!("DB error (held preview): {e}")))?;

    let mut out: HashMap<Uuid, TraderHeldPreview> = HashMap::new();

    for row in rows {
        let user_id: Uuid = row.get("user_id");
        let held_token_count: i64 = row.get::<i64, _>("held_token_count");
        let entry = out.entry(user_id).or_insert_with(|| TraderHeldPreview {
            held_token_count: held_token_count.max(0) as u64,
            preview_tokens: vec![],
        });
        entry.held_token_count = held_token_count.max(0) as u64;

        let token_mint: Option<String> = row.get("token_mint");
        if let Some(token_mint) = token_mint {
            let name: String = row.get("token_name");
            let symbol: String = row.get("token_symbol");
            let token_uri: String = row.get("token_uri");

            entry.preview_tokens.push(HeldTokenPreviewUnresolved {
                token_mint,
                name,
                symbol,
                token_uri,
            });
        }
    }

    Ok(out)
}

async fn resolve_token_images_with_cache(
    cache_client: Option<&CacheClient>,
    token_uri_by_mint: &HashMap<String, String>,
) -> HashMap<String, String> {
    if token_uri_by_mint.is_empty() {
        return HashMap::new();
    }

    const TTL_SECS: u64 = 60 * 60 * 6;

    let http_client = match Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .build()
    {
        Ok(client) => client,
        Err(_) => return HashMap::new(),
    };

    let mut image_by_mint: HashMap<String, String> = HashMap::new();

    for (token_mint, token_uri) in token_uri_by_mint {
        if token_uri.is_empty() {
            continue;
        }

        let cache_key = format!(
            "browse:token_image:v1:{}",
            general_purpose::URL_SAFE_NO_PAD.encode(token_uri)
        );

        if let Some(cache_client) = cache_client {
            if let Ok(Some(cached_image_url)) = cache_client.get::<String>(&cache_key).await {
                if !cached_image_url.is_empty() {
                    image_by_mint.insert(token_mint.clone(), cached_image_url);
                    continue;
                }
            }
        }

        let resolved = fetch_image_from_token_uri(&http_client, token_uri)
            .await
            .unwrap_or_else(|| token_uri.clone());

        image_by_mint.insert(token_mint.clone(), resolved.clone());

        if let Some(cache_client) = cache_client {
            let _ = cache_client
                .set(
                    &cache_key,
                    &resolved,
                    std::time::Duration::from_secs(TTL_SECS as u64),
                )
                .await;
        }
    }

    image_by_mint
}

async fn fetch_image_from_token_uri(http_client: &Client, token_uri: &str) -> Option<String> {
    let response = http_client.get(token_uri).send().await.ok()?;
    let body = response.text().await.ok()?;
    let json = serde_json::from_str::<Value>(&body).ok()?;
    json.get("image")
        .and_then(|value| value.as_str())
        .map(str::to_string)
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct TrendingToken {
    pub token_mint: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata_uri: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_uri: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bonding_curve_progress: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_cap: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_cap_usd: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price_usd: Option<f64>,
    pub total_holders: i64,
    pub volume_usd: f64,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct TrendingTokensResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tokens_1h: Option<Vec<TrendingToken>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tokens_6h: Option<Vec<TrendingToken>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tokens_24h: Option<Vec<TrendingToken>>,
}

#[derive(Debug, Deserialize, IntoParams)]
pub struct TrendingTokensQuery {
    #[param(default = 10)]
    pub limit: Option<i64>,
    /// Timeframe for trending tokens: "1hr", "6hr", "24hr", or "all" (default: "all")
    #[serde(default = "default_trending_timeframe")]
    pub timeframe: String,
}

fn default_trending_timeframe() -> String {
    "all".to_string()
}

#[utoipa::path(
    get,
    path = "/api/v1/token/trending",
    params(TrendingTokensQuery),
    responses(
        (status = 200, description = "Trending tokens by volume", body = TrendingTokensResponse),
        (status = 400, description = "Invalid timeframe parameter"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Token"
)]
pub async fn get_trending_tokens(
    State(state): State<AppState>,
    Extension(_correlation_id): Extension<CorrelationId>,
    Query(params): Query<TrendingTokensQuery>,
) -> Result<Json<TrendingTokensResponse>> {
    // Always return at least three tokens, even if caller supplies a smaller limit.
    let limit = params.limit.unwrap_or(10).max(3);

    // Validate timeframe parameter
    let timeframe = params.timeframe.to_lowercase();
    if timeframe != "1hr" && timeframe != "6hr" && timeframe != "24hr" && timeframe != "all" {
        return Err(AppError::BadRequest(format!(
            "Invalid timeframe parameter: {}. Must be '1hr', '6hr', '24hr', or 'all'",
            params.timeframe
        )));
    }

    // Get SOL/USD price from cache (refreshed by background job every 30s)
    let sol_usd_price = get_sol_price_usd(state.cache_client.as_deref(), "token_trending").await;

    // 0. Try Redis hot store first (if enabled and single timeframe)
    if timeframe != "all" {
        if let Some(ref trading_cache) = state.trading_cache {
            // Map timeframe to hot store format
            let hot_store_timeframe = match timeframe.as_str() {
                "1hr" => "1h",
                "6hr" => "6h",
                "24hr" => "24h",
                _ => &timeframe,
            };

            if let Ok(cached_tokens) = trading_cache
                .get_trending(hot_store_timeframe, limit as isize)
                .await
            {
                if !cached_tokens.is_empty() {
                    tracing::debug!(
                        timeframe = %timeframe,
                        limit = limit,
                        "Returning trending tokens from Redis hot store"
                    );

                    // Enrich with metadata from Postgres
                    let token_mints: Vec<String> =
                        cached_tokens.iter().map(|t| t.token_mint.clone()).collect();

                    let tokens_metadata = state
                        .token_indexing_queries
                        .get_tokens_by_mints(&token_mints)
                        .await
                        .unwrap_or_default();

                    let metadata_map: HashMap<String, _> = tokens_metadata
                        .into_iter()
                        .map(|t| (t.token_mint.clone(), t))
                        .collect();

                    let headline_metrics = state
                        .trade_indexing_queries
                        .get_token_headline_metrics(&token_mints)
                        .await
                        .unwrap_or_default();
                    let headline_map: HashMap<String, _> = headline_metrics
                        .into_iter()
                        .map(|m| (m.token_mint.clone(), m))
                        .collect();

                    let token_stats_resolver = TokenStatsResolver::from_state(&state);
                    let latest_trade_snapshots = token_stats_resolver
                        .load_latest_trade_snapshots(&token_mints, sol_usd_price)
                        .await;

                    let tokens: Vec<TrendingToken> = cached_tokens
                        .into_iter()
                        .map(|cached| {
                            let metadata = metadata_map.get(&cached.token_mint);
                            let headline = headline_map.get(&cached.token_mint);
                            let latest_snapshot = latest_trade_snapshots.get(&cached.token_mint);
                            let resolved_market_cap = resolve_market_cap(
                                None,
                                headline
                                    .and_then(|h| h.market_cap.as_ref().and_then(|d| d.to_f64())),
                                latest_snapshot.and_then(|snapshot| snapshot.market_cap),
                                None,
                                sol_usd_price,
                            );

                            tracing::debug!(
                                token_mint = %cached.token_mint,
                                market_cap_source = resolved_market_cap.source,
                                "Resolved hot-store trending market cap"
                            );

                            TrendingToken {
                                token_mint: cached.token_mint,
                                token_name: metadata.map(|m| m.token_name.clone()),
                                token_symbol: metadata.map(|m| m.token_symbol.clone()),
                                metadata_uri: metadata.map(|m| m.token_uri.clone()),
                                image_uri: None, // Would need separate fetch
                                bonding_curve_progress: None, // Not in hot store cache
                                market_cap: resolved_market_cap.market_cap,
                                market_cap_usd: resolved_market_cap.market_cap_usd,
                                price_usd: latest_snapshot.and_then(|snapshot| snapshot.price_usd),
                                total_holders: 0, // Not in hot store cache
                                volume_usd: cached.volume_usd,
                            }
                        })
                        .collect();

                    let response = match timeframe.as_str() {
                        "1hr" => TrendingTokensResponse {
                            tokens_1h: Some(tokens),
                            tokens_6h: None,
                            tokens_24h: None,
                        },
                        "6hr" => TrendingTokensResponse {
                            tokens_1h: None,
                            tokens_6h: Some(tokens),
                            tokens_24h: None,
                        },
                        "24hr" => TrendingTokensResponse {
                            tokens_1h: None,
                            tokens_6h: None,
                            tokens_24h: Some(tokens),
                        },
                        _ => unreachable!(),
                    };

                    return Ok(Json(response));
                }
            }
        }
    }

    // 1. Check existing cache (token_cache)
    if let Some(cache_service) = &state.cache_service {
        if let Ok(Some(cached)) = cache_service
            .token_cache
            .get_trending::<TrendingTokensResponse>(&timeframe, limit)
            .await
        {
            tracing::debug!(timeframe = %timeframe, limit = limit, "Returning cached trending tokens response");
            return Ok(Json(cached));
        }
    }

    // 2. Cache miss - compute response
    // HTTP client for fetching token metadata
    let http_client = Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .map_err(|e| AppError::Internal(format!("HTTP client error: {e}")))?;

    // Fetch trending tokens based on timeframe
    let response = match timeframe.as_str() {
        "1hr" => {
            let tokens_1h =
                build_trending_tokens(&state, &http_client, 1, limit, sol_usd_price, "1h").await?;

            TrendingTokensResponse {
                tokens_1h: Some(tokens_1h),
                tokens_6h: None,
                tokens_24h: None,
            }
        }
        "6hr" => {
            let tokens_6h =
                build_trending_tokens(&state, &http_client, 6, limit, sol_usd_price, "6h").await?;

            TrendingTokensResponse {
                tokens_1h: None,
                tokens_6h: Some(tokens_6h),
                tokens_24h: None,
            }
        }
        "24hr" => {
            let tokens_24h =
                build_trending_tokens(&state, &http_client, 24, limit, sol_usd_price, "24h")
                    .await?;

            TrendingTokensResponse {
                tokens_1h: None,
                tokens_6h: None,
                tokens_24h: Some(tokens_24h),
            }
        }
        "all" => {
            let tokens_1h =
                build_trending_tokens(&state, &http_client, 1, limit, sol_usd_price, "1h").await?;

            let tokens_6h =
                build_trending_tokens(&state, &http_client, 6, limit, sol_usd_price, "6h").await?;

            let tokens_24h =
                build_trending_tokens(&state, &http_client, 24, limit, sol_usd_price, "24h")
                    .await?;

            TrendingTokensResponse {
                tokens_1h: Some(tokens_1h),
                tokens_6h: Some(tokens_6h),
                tokens_24h: Some(tokens_24h),
            }
        }
        _ => unreachable!(), // Already validated above
    };

    // 3. Cache the response
    if let Some(cache_service) = &state.cache_service {
        if let Err(e) = cache_service
            .token_cache
            .cache_trending(&timeframe, limit, &response)
            .await
        {
            tracing::warn!(error = %e, "Failed to cache trending tokens response");
        }
    }

    Ok(Json(response))
}

async fn build_trending_tokens(
    state: &AppState,
    http_client: &Client,
    hours: i64,
    limit: i64,
    sol_usd_price: f64,
    label: &str,
) -> Result<Vec<TrendingToken>> {
    let base_tokens = state
        .trade_indexing_queries
        .get_trending_tokens_by_volume(hours, limit, sol_usd_price)
        .await
        .map_err(|e| AppError::Internal(format!("DB error getting {label} trending: {e}")))?;

    let mut tokens = enrich_trending_tokens(state, http_client, base_tokens, sol_usd_price).await?;

    // Ensure at least three tokens by falling back to the most recently created tokens.
    const MIN_TOKENS: usize = 3;
    if tokens.len() < MIN_TOKENS {
        let needed = MIN_TOKENS - tokens.len();
        // Fetch a few extra to account for filtering out already-included mints.
        let fallback_limit = std::cmp::max(limit, MIN_TOKENS as i64) * 2;

        let latest_tokens = state
            .token_indexing_queries
            .get_new_tokens(fallback_limit)
            .await
            .map_err(|e| {
                AppError::Internal(format!(
                    "DB error loading fallback tokens for {label} trending: {e}"
                ))
            })?;

        let existing_mints: HashSet<String> = tokens.iter().map(|t| t.token_mint.clone()).collect();

        let fallback_base: Vec<(String, Decimal)> = latest_tokens
            .into_iter()
            .filter(|t| !existing_mints.contains(&t.token_mint))
            .map(|t| (t.token_mint, Decimal::ZERO))
            .take(needed)
            .collect();

        if !fallback_base.is_empty() {
            let mut enriched_fallback =
                enrich_trending_tokens(state, http_client, fallback_base, sol_usd_price).await?;
            tokens.append(&mut enriched_fallback);
        }
    }

    Ok(tokens)
}

async fn enrich_trending_tokens(
    state: &AppState,
    http_client: &Client,
    base_tokens: Vec<(String, Decimal)>,
    sol_usd_price: f64,
) -> Result<Vec<TrendingToken>> {
    if base_tokens.is_empty() {
        return Ok(Vec::new());
    }

    let token_mints: Vec<String> = base_tokens.iter().map(|(mint, _)| mint.clone()).collect();

    let tokens_metadata = state
        .token_indexing_queries
        .get_tokens_by_mints(&token_mints)
        .await
        .map_err(|e| AppError::Internal(format!("DB error loading token metadata: {e}")))?;

    let metadata_map = tokens_metadata
        .into_iter()
        .map(|token| (token.token_mint.clone(), token))
        .collect::<HashMap<_, _>>();

    let headline_metrics = state
        .trade_indexing_queries
        .get_token_headline_metrics(&token_mints)
        .await
        .map_err(|e| AppError::Internal(format!("DB error loading token headline metrics: {e}")))?;

    let metrics_map = headline_metrics
        .into_iter()
        .map(|metrics| (metrics.token_mint.clone(), metrics))
        .collect::<HashMap<_, _>>();

    let token_stats_resolver = TokenStatsResolver::from_state(state);
    let latest_trade_snapshots = token_stats_resolver
        .load_latest_trade_snapshots(&token_mints, sol_usd_price)
        .await;

    let metadata_requests = metadata_map
        .iter()
        .map(|(mint, token)| (mint.clone(), token.token_uri.clone()))
        .collect::<Vec<_>>();

    let image_map = fetch_token_images(http_client, metadata_requests).await;

    let tokens = base_tokens
        .into_iter()
        .map(|(token_mint, volume)| {
            let metadata = metadata_map.get(&token_mint);
            let headline = metrics_map.get(&token_mint);
            let latest_snapshot = latest_trade_snapshots.get(&token_mint);

            let bonding_curve_progress = headline
                .and_then(|m| m.bonding_curve_progress.as_ref().and_then(|d| d.to_f64()))
                .unwrap_or(0.0);
            let resolved_market_cap = resolve_market_cap(
                None,
                headline.and_then(|m| m.market_cap.as_ref().and_then(|d| d.to_f64())),
                latest_snapshot.and_then(|snapshot| snapshot.market_cap),
                None,
                sol_usd_price,
            );
            let price_usd = headline
                .and_then(|m| m.current_price_in_sol.as_ref().and_then(|p| p.to_f64()))
                .map(|price_sol| price_sol * sol_usd_price)
                .or_else(|| latest_snapshot.and_then(|snapshot| snapshot.price_usd));

            tracing::debug!(
                token_mint = %token_mint,
                market_cap_source = resolved_market_cap.source,
                "Resolved trending token market cap"
            );

            TrendingToken {
                token_mint: token_mint.clone(),
                token_name: metadata.map(|m| m.token_name.clone()),
                token_symbol: metadata.map(|m| m.token_symbol.clone()),
                metadata_uri: metadata.map(|m| m.token_uri.clone()),
                image_uri: image_map.get(&token_mint).and_then(|uri| uri.clone()),
                bonding_curve_progress: Some(bonding_curve_progress),
                market_cap: resolved_market_cap.market_cap,
                market_cap_usd: resolved_market_cap.market_cap_usd,
                price_usd,
                total_holders: headline.map(|m| m.total_holders).unwrap_or(0),
                volume_usd: volume.to_f64().unwrap_or(0.0),
            }
        })
        .collect();

    Ok(tokens)
}

async fn fetch_token_images(
    http_client: &Client,
    tokens: Vec<(String, String)>,
) -> HashMap<String, Option<String>> {
    if tokens.is_empty() {
        return HashMap::new();
    }

    let fetches = tokens.into_iter().map(|(token_mint, metadata_uri)| {
        let client = http_client.clone();
        async move {
            let mint_for_logs = token_mint.clone();
            let image_uri = match client.get(&metadata_uri).send().await {
                Ok(response) => match response.text().await {
                    Ok(body) => match serde_json::from_str::<Value>(&body) {
                        Ok(json) => json
                            .get("image")
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_string()),
                        Err(err) => {
                            tracing::warn!(
                                token_mint = %mint_for_logs,
                                error = %err,
                                "Failed to parse token metadata for trending token"
                            );
                            None
                        }
                    },
                    Err(err) => {
                        tracing::warn!(
                            token_mint = %mint_for_logs,
                            error = %err,
                            "Failed to read token metadata body for trending token"
                        );
                        None
                    }
                },
                Err(err) => {
                    tracing::warn!(
                        token_mint = %mint_for_logs,
                        error = %err,
                        "Failed to fetch token metadata for trending token"
                    );
                    None
                }
            };

            (token_mint, image_uri)
        }
    });

    let mut image_map = HashMap::new();
    for (token_mint, image_uri) in join_all(fetches).await {
        image_map.insert(token_mint, image_uri);
    }

    image_map
}

fn encode_trader_cursor(pnl_sol: f64, user_id: Uuid) -> String {
    // Use enough precision for stable float round-tripping.
    let raw = format!("{pnl_sol:.17}|{user_id}");
    general_purpose::STANDARD.encode(raw)
}

fn decode_trader_cursor(cursor: &str) -> Option<(f64, Uuid)> {
    let decoded = general_purpose::STANDARD.decode(cursor).ok()?;
    let decoded_str = String::from_utf8(decoded).ok()?;
    let mut parts = decoded_str.splitn(2, '|');
    let pnl_str = parts.next()?;
    let user_id_str = parts.next()?;
    let pnl_sol = pnl_str.parse::<f64>().ok()?;
    let user_id = Uuid::parse_str(user_id_str).ok()?;
    Some((pnl_sol, user_id))
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct NewToken {
    pub token_mint: String,
    pub token_name: String,
    pub token_symbol: String,
    pub token_uri: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_uri: Option<String>,
    pub bonding_curve_progress: f64,
    pub market_cap: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_cap_usd: Option<f64>,
    pub creator_address: String,
    pub created_at: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct NewTokensResponse {
    pub tokens: Vec<NewToken>,
}

#[derive(Debug, Deserialize, IntoParams)]
pub struct NewTokensQuery {
    #[param(default = 10)]
    pub limit: Option<i64>,
}

#[utoipa::path(
    get,
    path = "/api/v1/token/new",
    params(NewTokensQuery),
    responses(
        (status = 200, description = "New tokens", body = NewTokensResponse),
        (status = 500, description = "Internal server error")
    ),
    tag = "Token"
)]
pub async fn get_new_tokens(
    State(state): State<AppState>,
    Extension(_correlation_id): Extension<CorrelationId>,
    Query(params): Query<NewTokensQuery>,
) -> Result<Json<NewTokensResponse>> {
    let limit = params.limit.unwrap_or(10);

    // 1. Check cache first
    if let Some(cache_service) = &state.cache_service {
        if let Ok(Some(cached)) = cache_service
            .token_cache
            .get_new_tokens::<NewTokensResponse>(limit)
            .await
        {
            tracing::debug!(limit = limit, "Returning cached new tokens response");
            return Ok(Json(cached));
        }
    }

    // 2. Cache miss - compute response
    let http_client = Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .map_err(|e| AppError::Internal(format!("HTTP client error: {e}")))?;

    let new_tokens = state
        .token_indexing_queries
        .get_new_tokens(limit)
        .await
        .map_err(|e| AppError::Internal(format!("DB error: {e}")))?;

    if new_tokens.is_empty() {
        let response = NewTokensResponse { tokens: Vec::new() };
        // Cache empty response too
        if let Some(cache_service) = &state.cache_service {
            if let Err(e) = cache_service
                .token_cache
                .cache_new_tokens(limit, &response)
                .await
            {
                tracing::warn!(error = %e, "Failed to cache new tokens response");
            }
        }
        return Ok(Json(response));
    }

    let token_mints: Vec<String> = new_tokens
        .iter()
        .map(|token| token.token_mint.clone())
        .collect();

    let headline_metrics = state
        .trade_indexing_queries
        .get_token_headline_metrics(&token_mints)
        .await
        .map_err(|e| {
            AppError::Internal(format!(
                "DB error loading token headline metrics for new tokens: {e}"
            ))
        })?;

    let metrics_map = headline_metrics
        .into_iter()
        .map(|metrics| (metrics.token_mint.clone(), metrics))
        .collect::<HashMap<_, _>>();

    let sol_usd_price = get_sol_price_usd(state.cache_client.as_deref(), "token_new_tokens").await;
    let token_stats_resolver = TokenStatsResolver::from_state(&state);
    let latest_trade_snapshots = token_stats_resolver
        .load_latest_trade_snapshots(&token_mints, sol_usd_price)
        .await;

    let metadata_requests = new_tokens
        .iter()
        .map(|token| (token.token_mint.clone(), token.token_uri.clone()))
        .collect::<Vec<_>>();

    let image_map = fetch_token_images(&http_client, metadata_requests).await;

    let tokens: Vec<NewToken> = new_tokens
        .into_iter()
        .map(|token| {
            let headline = metrics_map.get(&token.token_mint);
            let latest_snapshot = latest_trade_snapshots.get(&token.token_mint);
            let resolved_market_cap = resolve_market_cap(
                None,
                headline.and_then(|m| m.market_cap.as_ref().and_then(|d| d.to_f64())),
                latest_snapshot.and_then(|snapshot| snapshot.market_cap),
                None,
                sol_usd_price,
            );

            tracing::debug!(
                token_mint = %token.token_mint,
                market_cap_source = resolved_market_cap.source,
                "Resolved new token market cap"
            );

            NewToken {
                token_mint: token.token_mint.clone(),
                token_name: token.token_name,
                token_symbol: token.token_symbol,
                token_uri: token.token_uri,
                image_uri: image_map.get(&token.token_mint).and_then(|uri| uri.clone()),
                bonding_curve_progress: headline
                    .and_then(|m| m.bonding_curve_progress.as_ref().and_then(|d| d.to_f64()))
                    .unwrap_or(0.0),
                market_cap: resolved_market_cap.market_cap.unwrap_or(0.0),
                market_cap_usd: resolved_market_cap.market_cap_usd,
                creator_address: token.creator_address,
                created_at: token.created_at.to_rfc3339(),
            }
        })
        .collect();

    let response = NewTokensResponse { tokens };

    // 3. Cache the response
    if let Some(cache_service) = &state.cache_service {
        if let Err(e) = cache_service
            .token_cache
            .cache_new_tokens(limit, &response)
            .await
        {
            tracing::warn!(error = %e, "Failed to cache new tokens response");
        }
    }

    Ok(Json(response))
}

/// Create a new token with virtual pool (Phase 3)
///
/// This endpoint builds, signs, and submits a Token-2022 mint + virtual pool transaction
/// using the user's delegated server wallet, then **returns immediately** with a
/// `status: "pending"` response. The final on-chain status and full token details are
/// delivered asynchronously via the unified WebSocket `notifications` channel as a
/// `notification` message with `notification_type: "token_create_status"`.
///
/// Requires the user to have granted delegation to their Privy embedded wallet.
#[utoipa::path(
    post,
    path = "/api/v1/token/create",
    request_body = token_trading::CreateTokenRequest,
    responses(
        (
            status = 200,
            description = "Token creation request accepted. Returns a CreateTokenResponse with status=\"pending\"; final status and full details are sent via WebSocket notification (notification_type=\"token_create_status\") on the authenticated user's notifications channel.",
            body = token_trading::CreateTokenResponse
        ),
        (status = 400, description = "Invalid request"),
        (status = 403, description = "Wallet not delegated"),
        (status = 500, description = "Server error")
    ),
    tag = "Token",
    security(("bearer_auth" = []))
)]
pub async fn create_token(
    State(state): State<AppState>,
    Extension(_correlation_id): Extension<CorrelationId>,
    user: crate::middleware::TradingUser,
    Json(request): Json<token_trading::CreateTokenRequest>,
) -> Result<Json<token_trading::CreateTokenResponse>> {
    tracing::info!(
        user_id = %user.user_id,
        name = %request.name,
        symbol = %request.symbol,
        ps_base_token_amount = %request.ps_base_token_amount,
        "Creating token"
    );

    // 1. Validate request using the comprehensive validation method
    request.validate().map_err(AppError::BadRequest)?;

    // 2. Get trading service
    let trading_service = state
        .trading_service
        .as_ref()
        .ok_or_else(|| AppError::ServiceUnavailable("Trading service not available".into()))?;

    // 3. Get Privy client
    let privy_client = state
        .privy_client
        .as_ref()
        .ok_or_else(|| AppError::ServiceUnavailable("Privy client not available".into()))?;

    // 4. Get user's server wallet address for trading (creator address)
    let server_wallet_address = user.server_wallet_address.as_ref().ok_or_else(|| {
        AppError::Forbidden("Server wallet not set up. Please re-authenticate.".into())
    })?;

    let creator_wallet = token_trading::Pubkey::from_str(server_wallet_address)
        .map_err(|_| AppError::BadRequest("Invalid server wallet address".into()))?;

    // 5. Get server wallet ID for signing
    let server_wallet_id = user.server_wallet_id.as_ref().ok_or_else(|| {
        AppError::Forbidden("Server wallet not set up. Please re-authenticate.".into())
    })?;

    // 6. Get vanity keypair from database pool (atomic consume operation)
    // Store the keypair ID for potential rollback on failure
    let vanity_keypair = state
        .vanity_keypair_queries
        .consume_one(Some(user.user_id))
        .await
        .map_err(|e| AppError::Internal(format!("Failed to get vanity keypair: {e}")))?
        .ok_or_else(|| {
            AppError::ServiceUnavailable(
                "No vanity keypairs available. Please try again later.".into(),
            )
        })?;

    let vanity_keypair_id = vanity_keypair.id;

    // Convert to (public_key_bytes, secret_key_bytes) tuple
    let vanity_keypair_tuple = (
        bs58::decode(&vanity_keypair.public_key)
            .into_vec()
            .map_err(|_| AppError::Internal("Invalid public key".into()))?,
        vanity_keypair.secret_key,
    );

    // 7. Build, sign, and submit transaction (return immediately after submission)
    let (tx_bytes, mint_address, pool_address) = trading_service
        .create_token(&creator_wallet, &request, vanity_keypair_tuple)
        .await
        .map_err(|e| {
            // Rollback keypair on build failure
            let state_clone = state.clone();
            let vanity_keypair_id_clone = vanity_keypair_id;
            tokio::spawn(async move {
                if let Err(rollback_err) = state_clone
                    .vanity_keypair_queries
                    .return_keypair(vanity_keypair_id_clone)
                    .await
                {
                    tracing::error!(
                        error = %rollback_err,
                        keypair_id = %vanity_keypair_id_clone,
                        "Failed to rollback vanity keypair after build failure"
                    );
                }
            });
            map_trading_error_to_app_error(e)
        })?;

    // Convert transaction to base64 for Privy API
    let tx_base64 = general_purpose::STANDARD.encode(&tx_bytes);

    // Determine if we're on mainnet based on environment
    let use_mainnet = std::env::var("SOLANA_NETWORK")
        .map(|n| n.to_lowercase() == "mainnet")
        .unwrap_or(false);

    // Sign transaction with server wallet
    let signed_tx_base64 = privy_client
        .server_wallet_sign(server_wallet_id, &tx_base64, use_mainnet)
        .await
        .map_err(|e| {
            tracing::error!(
                error = %e,
                server_wallet_id = %server_wallet_id,
                "Failed to sign transaction via server wallet"
            );
            // Rollback keypair on sign failure
            let state_clone = state.clone();
            let vanity_keypair_id_clone = vanity_keypair_id;
            tokio::spawn(async move {
                if let Err(rollback_err) = state_clone
                    .vanity_keypair_queries
                    .return_keypair(vanity_keypair_id_clone)
                    .await
                {
                    tracing::error!(
                        error = %rollback_err,
                        keypair_id = %vanity_keypair_id_clone,
                        "Failed to rollback vanity keypair after sign failure"
                    );
                }
            });
            AppError::Internal(format!(
                "Failed to sign transaction: {}",
                map_privy_error_to_trading_error(e)
            ))
        })?;

    tracing::info!(
        server_wallet_id = %server_wallet_id,
        "Transaction signed by server wallet, now submitting..."
    );

    // Submit the signed transaction
    let signature = trading_service
        .send_signed_transaction(&signed_tx_base64)
        .await
        .map_err(|e| {
            // Rollback keypair on submit failure
            let state_clone = state.clone();
            let vanity_keypair_id_clone = vanity_keypair_id;
            tokio::spawn(async move {
                if let Err(rollback_err) = state_clone
                    .vanity_keypair_queries
                    .return_keypair(vanity_keypair_id_clone)
                    .await
                {
                    tracing::error!(
                        error = %rollback_err,
                        keypair_id = %vanity_keypair_id_clone,
                        "Failed to rollback vanity keypair after submit failure"
                    );
                }
            });
            map_trading_error_to_app_error(e)
        })?;

    tracing::info!(
        signature = %signature,
        mint = %mint_address,
        pool = %pool_address,
        "Token creation transaction submitted"
    );

    // Send initial "pending" notification to the authenticated user
    if let Some(ws_manager) = &state.websocket_manager {
        let payload = serde_json::json!({
            "event": "token_create_status",
            "status": "pending",
            "signature": signature,
            "token_mint": mint_address,
            "pool_address": pool_address,
        });

        if let Err(e) = ws_manager
            .broadcast_user_notification(
                user.user_id,
                WebSocketMessage::UserNotification {
                    notification_type: "token_create_status".to_string(),
                    payload,
                },
            )
            .await
        {
            tracing::warn!(
                error = %e,
                user_id = %user.user_id,
                "Failed to broadcast pending token_create_status notification"
            );
        }
    }

    // Spawn background task to wait for confirmation and send updates via notifications channel
    let trading_service_clone = trading_service.clone();
    let privy_client_clone = privy_client.clone();
    let state_clone = state.clone();
    let server_wallet_id_clone = server_wallet_id.clone();
    let server_wallet_address_clone = server_wallet_address.clone();
    let creator_wallet_clone = creator_wallet;
    let mint_address_clone = mint_address.clone();
    let pool_address_clone = pool_address.clone();
    let signature_clone = signature.clone();
    let user_id_clone = user.user_id;
    let token_name_clone = request.name.clone();
    let token_symbol_clone = request.symbol.clone();
    let token_uri_clone = request.uri.clone();

    tokio::spawn(async move {
        // Wait for confirmation (30 second timeout)
        let confirm_result = trading_service_clone
            .confirm_transaction(&signature_clone, token_trading::CONFIRMATION_TIMEOUT_SECS)
            .await;

        match confirm_result {
            Ok(_) => {
                tracing::info!(
                    signature = %signature_clone,
                    "Transaction confirmed on-chain"
                );

                if let Some(cache_service) = state_clone.cache_service.clone() {
                    let user_id_for_cache = user_id_clone;
                    let mint_for_cache = mint_address_clone.clone();
                    let signature_for_cache = signature_clone.clone();
                    tokio::spawn(async move {
                        let retry_schedule_seconds = [0u64, 15u64, 45u64];
                        let schedule_start = tokio::time::Instant::now();

                        for (idx, scheduled_second) in retry_schedule_seconds.iter().enumerate() {
                            let attempt = idx + 1;
                            let elapsed = schedule_start.elapsed().as_secs();
                            if *scheduled_second > elapsed {
                                tokio::time::sleep(std::time::Duration::from_secs(
                                    *scheduled_second - elapsed,
                                ))
                                .await;
                            }

                            match cache_service
                                .token_cache
                                .invalidate_discovery_caches()
                                .await
                            {
                                Ok(deleted) => {
                                    tracing::info!(
                                        user_id = %user_id_for_cache,
                                        token_mint = %mint_for_cache,
                                        signature = %signature_for_cache,
                                        attempt = attempt,
                                        deleted = deleted,
                                        "Invalidated token discovery caches after token confirmation"
                                    );
                                }
                                Err(e) => {
                                    tracing::warn!(
                                        user_id = %user_id_for_cache,
                                        token_mint = %mint_for_cache,
                                        signature = %signature_for_cache,
                                        attempt = attempt,
                                        error = %e,
                                        "Failed to invalidate token discovery caches after token confirmation"
                                    );
                                }
                            }

                            match cache_service
                                .profile_cache
                                .invalidate_for_user(user_id_for_cache)
                                .await
                            {
                                Ok(invalidated) => {
                                    tracing::info!(
                                        user_id = %user_id_for_cache,
                                        token_mint = %mint_for_cache,
                                        signature = %signature_for_cache,
                                        attempt = attempt,
                                        invalidated = invalidated,
                                        "Invalidated profile cache after token confirmation"
                                    );
                                }
                                Err(e) => {
                                    tracing::warn!(
                                        user_id = %user_id_for_cache,
                                        token_mint = %mint_for_cache,
                                        signature = %signature_for_cache,
                                        attempt = attempt,
                                        error = %e,
                                        "Failed to invalidate profile cache after token confirmation"
                                    );
                                }
                            }

                            match cache_service
                                .invalidate_user_profile_responses(user_id_for_cache)
                                .await
                            {
                                Ok(deleted) => {
                                    tracing::info!(
                                        user_id = %user_id_for_cache,
                                        token_mint = %mint_for_cache,
                                        signature = %signature_for_cache,
                                        attempt = attempt,
                                        deleted = deleted,
                                        "Invalidated paginated profile caches after token confirmation"
                                    );
                                }
                                Err(e) => {
                                    tracing::warn!(
                                        user_id = %user_id_for_cache,
                                        token_mint = %mint_for_cache,
                                        signature = %signature_for_cache,
                                        attempt = attempt,
                                        error = %e,
                                        "Failed to invalidate paginated profile caches after token confirmation"
                                    );
                                }
                            }
                        }
                    });
                } else {
                    tracing::warn!(
                        user_id = %user_id_clone,
                        token_mint = %mint_address_clone,
                        signature = %signature_clone,
                        "Cache service unavailable, skipping token creation cache invalidation retries"
                    );
                }

                match state_clone
                    .token_indexing_queries
                    .upsert_token(
                        &mint_address_clone,
                        &signature_clone,
                        &server_wallet_address_clone,
                        &token_name_clone,
                        &token_symbol_clone,
                        &token_uri_clone,
                        Some(&pool_address_clone),
                        None,
                        None,
                        Some(chrono::Utc::now()),
                    )
                    .await
                {
                    Ok(_) => {
                        tracing::info!(
                            user_id = %user_id_clone,
                            token_mint = %mint_address_clone,
                            signature = %signature_clone,
                            "Upserted indexed token row after token confirmation"
                        );
                    }
                    Err(e) => {
                        tracing::warn!(
                            user_id = %user_id_clone,
                            token_mint = %mint_address_clone,
                            signature = %signature_clone,
                            error = %e,
                            "Failed to upsert indexed token row after token confirmation"
                        );
                    }
                }

                // Derive vault addresses
                let mint_pubkey = match token_trading::Pubkey::from_str(&mint_address_clone) {
                    Ok(pk) => pk,
                    Err(e) => {
                        tracing::error!(
                            error = %e,
                            mint = %mint_address_clone,
                            "Failed to parse mint address"
                        );
                        return;
                    }
                };
                let pool_pubkey = match token_trading::Pubkey::from_str(&pool_address_clone) {
                    Ok(pk) => pk,
                    Err(e) => {
                        tracing::error!(
                            error = %e,
                            pool = %pool_address_clone,
                            "Failed to parse pool address"
                        );
                        return;
                    }
                };

                let (base_vault, _) = token_trading::derive_base_vault(&mint_pubkey, &pool_pubkey);
                let (quote_vault, _) =
                    token_trading::derive_quote_vault(&token_trading::QUOTE_MINT, &pool_pubkey);

                // Store pool record in database
                let sol_reserve = token_trading::DEFAULT_VIRTUAL_SOL_RESERVE;
                let token_reserve = token_trading::DEFAULT_VIRTUAL_TOKEN_RESERVE;

                let mut pool_storage_warning: Option<String> = None;
                let mut last_error = None;

                for attempt in 1..=3 {
                    match trading_service_clone
                        .store_pool_record(
                            &pool_address_clone,
                            &mint_address_clone,
                            &server_wallet_address_clone,
                            &base_vault.to_string(),
                            &quote_vault.to_string(),
                            sol_reserve,
                            token_reserve,
                            &signature_clone,
                        )
                        .await
                    {
                        Ok(_) => {
                            if attempt > 1 {
                                tracing::info!(
                                    pool = %pool_address_clone,
                                    attempt = attempt,
                                    "Pool record stored successfully after retry"
                                );
                            }
                            last_error = None;
                            break;
                        }
                        Err(e) => {
                            last_error = Some(e.to_string());
                            if attempt < 3 {
                                tracing::warn!(
                                    error = %e,
                                    pool = %pool_address_clone,
                                    attempt = attempt,
                                    "Failed to store pool record, retrying..."
                                );
                                tokio::time::sleep(std::time::Duration::from_millis(
                                    100 * attempt as u64,
                                ))
                                .await;
                            }
                        }
                    }
                }

                if let Some(e) = last_error {
                    tracing::error!(
                        error = %e,
                        pool = %pool_address_clone,
                        mint = %mint_address_clone,
                        signature = %signature_clone,
                        metric_name = "trading.pool_storage_failed",
                        "CRITICAL: Failed to store pool record after 3 attempts"
                    );
                    pool_storage_warning = Some(format!(
                        "Pool record storage failed - quotes/analytics may be temporarily unavailable for this token. Contact support with signature: {signature_clone}"
                    ));
                }

                // Calculate initial price
                let initial_price =
                    token_trading::calculate_initial_price(sol_reserve, token_reserve);

                // Best-effort locker creation
                let mut warnings: Vec<String> =
                    pool_storage_warning.map(|w| vec![w]).unwrap_or_default();
                let mut locker_address: Option<String> = None;
                let mut escrow_address: Option<String> = None;
                let mut escrow_ata: Option<String> = None;

                let locker_priority_fee = token_trading::priority_fee::calculate_priority_fee(None);
                let use_mainnet = std::env::var("SOLANA_NETWORK")
                    .map(|n| n.to_lowercase() == "mainnet")
                    .unwrap_or(false);

                match trading_service_clone
                    .create_locker(
                        &creator_wallet_clone,
                        &mint_pubkey,
                        &pool_pubkey,
                        locker_priority_fee,
                    )
                    .await
                {
                    Ok((locker_tx_bytes, locker_addr, escrow_addr, escrow_ata_addr)) => {
                        let locker_tx_base64 = general_purpose::STANDARD.encode(&locker_tx_bytes);
                        match privy_client_clone
                            .server_wallet_sign(
                                &server_wallet_id_clone,
                                &locker_tx_base64,
                                use_mainnet,
                            )
                            .await
                        {
                            Ok(signed_tx_base64) => {
                                match trading_service_clone
                                    .send_signed_transaction(&signed_tx_base64)
                                    .await
                                {
                                    Ok(locker_signature) => {
                                        if let Err(e) = trading_service_clone
                                            .confirm_transaction(
                                                &locker_signature,
                                                token_trading::CONFIRMATION_TIMEOUT_SECS,
                                            )
                                            .await
                                        {
                                            warnings
                                                .push(format!("Locker confirmation failed: {e}"));
                                        } else {
                                            locker_address = Some(locker_addr);
                                            escrow_address = Some(escrow_addr);
                                            escrow_ata = Some(escrow_ata_addr);
                                        }
                                    }
                                    Err(e) => warnings.push(format!("Locker submit failed: {e}")),
                                }
                            }
                            Err(e) => warnings.push(format!(
                                "Locker signing failed: {}",
                                map_privy_error_to_trading_error(e)
                            )),
                        }
                    }
                    Err(e) => warnings.push(format!("Locker build failed: {e}")),
                }

                // Build confirmed payload
                let payload = serde_json::json!({
                    "event": "token_create_status",
                    "status": "confirmed",
                    "signature": signature_clone,
                    "token_mint": mint_address_clone,
                    "pool_address": pool_address_clone,
                    "base_vault": base_vault.to_string(),
                    "quote_vault": quote_vault.to_string(),
                    "initial_price": format!("{initial_price:.10}"),
                    "virtual_sol_reserve": sol_reserve.to_string(),
                    "virtual_token_reserve": token_reserve.to_string(),
                    "locker_address": locker_address,
                    "escrow_address": escrow_address,
                    "escrow_ata": escrow_ata,
                    "warnings": if warnings.is_empty() { None } else { Some(warnings) },
                });

                // Send confirmed status via notifications channel
                if let Some(ws_manager) = &state_clone.websocket_manager {
                    if let Err(e) = ws_manager
                        .broadcast_user_notification(
                            user_id_clone,
                            WebSocketMessage::UserNotification {
                                notification_type: "token_create_status".to_string(),
                                payload,
                            },
                        )
                        .await
                    {
                        tracing::warn!(
                            error = %e,
                            user_id = %user_id_clone,
                            "Failed to broadcast confirmed token_create_status notification"
                        );
                    }
                }
            }
            Err(e) => {
                tracing::error!(
                    error = %e,
                    signature = %signature_clone,
                    mint = %mint_address_clone,
                    "Token creation confirmation failed"
                );

                // Send failed status via notifications channel
                if let Some(ws_manager) = &state_clone.websocket_manager {
                    let payload = serde_json::json!({
                        "event": "token_create_status",
                        "status": "failed",
                        "signature": signature_clone,
                        "token_mint": mint_address_clone,
                        "pool_address": pool_address_clone,
                        "error": e.to_string(),
                    });

                    if let Err(e) = ws_manager
                        .broadcast_user_notification(
                            user_id_clone,
                            WebSocketMessage::UserNotification {
                                notification_type: "token_create_status".to_string(),
                                payload,
                            },
                        )
                        .await
                    {
                        tracing::warn!(
                            error = %e,
                            user_id = %user_id_clone,
                            "Failed to broadcast failed token_create_status notification"
                        );
                    }
                }

                // Note: We don't rollback the keypair here because the transaction was submitted
                // and may still confirm later even though we timed out waiting
            }
        }
    });

    // Return immediate response with "pending" status
    let response = token_trading::CreateTokenResponse {
        signature: signature.clone(),
        token_mint: mint_address.clone(),
        pool_address: pool_address.clone(),
        base_vault: "pending".to_string(), // Will be updated via WebSocket
        quote_vault: "pending".to_string(), // Will be updated via WebSocket
        initial_price: "pending".to_string(), // Will be updated via WebSocket
        status: "pending".to_string(),
        virtual_sol_reserve: None,
        virtual_token_reserve: None,
        locker_address: None,
        escrow_address: None,
        escrow_ata: None,
        warnings: None,
    };

    // Fire-and-forget token_event launch notification for followers (best-effort).
    if let Some(producer) = &state.notifications_producer {
        let creator_id = user.user_id;
        let token_mint_str = mint_address.clone();
        let token_symbol = request.symbol.clone();

        tokio::spawn({
            let producer = producer.clone();
            async move {
                if let Err(e) = producer
                    .send_token_event_launch(creator_id, token_mint_str, token_symbol)
                    .await
                {
                    tracing::warn!(
                        ?e,
                        "Failed to produce token_event_launch notification event"
                    );
                }
            }
        });
    }

    Ok(Json(response))
}

/// Map PrivyError to TradingError preserving error semantics
fn map_privy_error_to_trading_error(e: PrivyError) -> token_trading::TradingError {
    match e {
        PrivyError::RateLimited {
            retry_after_seconds,
        } => token_trading::TradingError::RateLimitedRetry {
            retry_after_seconds,
        },
        PrivyError::InvalidRequest(msg) => token_trading::TradingError::InvalidRequest(msg),
        PrivyError::SigningFailed(msg) => token_trading::TradingError::SigningFailed(msg),
        PrivyError::Network(e) => {
            token_trading::TradingError::ServiceUnavailable(format!("Privy network error: {e}"))
        }
        PrivyError::ApiError { status, message } => {
            // Map HTTP status codes to appropriate error types
            if status == 429 {
                // Default to 60s retry if not specified in message
                token_trading::TradingError::RateLimitedRetry {
                    retry_after_seconds: 60,
                }
            } else if (400..500).contains(&status) {
                token_trading::TradingError::InvalidRequest(message)
            } else {
                token_trading::TradingError::SigningFailed(message)
            }
        }
        _ => token_trading::TradingError::SigningFailed(e.to_string()),
    }
}

/// Map TradingError to AppError
fn map_trading_error_to_app_error(e: token_trading::TradingError) -> AppError {
    match e {
        token_trading::TradingError::InvalidRequest(msg) => AppError::BadRequest(msg),
        token_trading::TradingError::InvalidAmount(msg) => AppError::BadRequest(msg),
        token_trading::TradingError::TokenNotFound(msg) => AppError::NotFound(msg),
        token_trading::TradingError::PoolNotFound(msg) => AppError::NotFound(msg),
        token_trading::TradingError::InsufficientBalance(msg) => AppError::BadRequest(msg),
        token_trading::TradingError::SlippageExceededDetail { expected, actual } => {
            AppError::BadRequest(format!(
                "Slippage exceeded: expected {expected}, got {actual}"
            ))
        }
        token_trading::TradingError::SlippageExceeded(msg) => {
            AppError::BadRequest(format!("Slippage exceeded: {msg}"))
        }
        token_trading::TradingError::RpcError(msg) => {
            AppError::ServiceUnavailable(format!("Solana RPC error: {msg}"))
        }
        token_trading::TradingError::ServiceUnavailable(msg) => AppError::ServiceUnavailable(msg),
        token_trading::TradingError::RateLimitedRetry {
            retry_after_seconds,
        } => {
            AppError::TooManyRequests(format!("Rate limited - retry after {retry_after_seconds}s"))
        }
        token_trading::TradingError::RateLimited(msg) => {
            AppError::TooManyRequests(format!("Rate limited: {msg}"))
        }
        token_trading::TradingError::SigningFailed(msg) => {
            AppError::Internal(format!("Signing failed: {msg}"))
        }
        token_trading::TradingError::SimulationFailed(msg) => {
            AppError::BadRequest(format!("Transaction simulation failed: {msg}"))
        }
        token_trading::TradingError::TransactionFailed(msg) => {
            AppError::Internal(format!("Transaction failed: {msg}"))
        }
        token_trading::TradingError::TransactionExpired => {
            AppError::ServiceUnavailable("Transaction expired - please retry".to_string())
        }
        token_trading::TradingError::PoolUnavailable(msg) => {
            AppError::ServiceUnavailable(format!("Pool unavailable: {msg}"))
        }
        token_trading::TradingError::Internal(msg) => AppError::Internal(msg),
    }
}

/// Response from upload-metadata endpoint
#[derive(Debug, Serialize, ToSchema)]
pub struct UploadMetadataResponse {
    /// IRYS URI for the uploaded image
    pub image_uri: String,
    /// IRYS URI for the uploaded metadata JSON
    pub metadata_uri: String,
    /// Token name
    pub name: String,
    /// Token symbol
    pub symbol: String,
}

/// Upload image and metadata to IRYS in one step.
///
/// This endpoint handles the complete metadata upload flow:
/// 1. Receives image and metadata via multipart form
/// 2. Compresses the image using ffmpeg
/// 3. Uploads compressed image to IRYS
/// 4. Creates metadata JSON with the image URI
/// 5. Uploads metadata JSON to IRYS
/// 6. Returns the metadata URI for use with /api/v1/token/create
#[utoipa::path(
    post,
    path = "/api/v1/token/upload-metadata",
    request_body(content_type = "multipart/form-data"),
    responses(
        (status = 200, description = "Metadata uploaded successfully", body = UploadMetadataResponse),
        (status = 400, description = "Invalid request"),
        (status = 401, description = "Unauthorized"),
        (status = 413, description = "Image too large"),
        (status = 500, description = "Server error"),
        (status = 503, description = "IRYS service unavailable")
    ),
    tag = "Token",
    security(("bearer_auth" = []))
)]
pub async fn upload_metadata(
    State(state): State<AppState>,
    Extension(_correlation_id): Extension<CorrelationId>,
    mut multipart: Multipart,
) -> Result<Json<UploadMetadataResponse>> {
    // Get IRYS client
    let irys_client = state
        .irys_client
        .as_ref()
        .ok_or_else(|| AppError::ServiceUnavailable("IRYS upload service not available".into()))?;

    // Parse multipart fields
    let mut image_data: Option<Vec<u8>> = None;
    let mut image_content_type: Option<String> = None;
    let mut name: Option<String> = None;
    let mut symbol: Option<String> = None;
    let mut description: Option<String> = None;
    let mut twitter: Option<String> = None;
    let mut website: Option<String> = None;

    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|e| AppError::BadRequest(format!("Failed to parse multipart: {e}")))?
    {
        let field_name = field.name().map(String::from);

        match field_name.as_deref() {
            Some("image") => {
                image_content_type = field.content_type().map(String::from);
                image_data = Some(
                    field
                        .bytes()
                        .await
                        .map_err(|e| AppError::BadRequest(format!("Failed to read image: {e}")))?
                        .to_vec(),
                );
            }
            Some("name") => {
                name = Some(
                    field
                        .text()
                        .await
                        .map_err(|e| AppError::BadRequest(format!("Failed to read name: {e}")))?,
                );
            }
            Some("symbol") => {
                symbol =
                    Some(field.text().await.map_err(|e| {
                        AppError::BadRequest(format!("Failed to read symbol: {e}"))
                    })?);
            }
            Some("description") => {
                description = Some(field.text().await.map_err(|e| {
                    AppError::BadRequest(format!("Failed to read description: {e}"))
                })?);
            }
            Some("twitter") => {
                let text = field
                    .text()
                    .await
                    .map_err(|e| AppError::BadRequest(format!("Failed to read twitter: {e}")))?;
                if !text.is_empty() {
                    twitter = Some(text);
                }
            }
            Some("website") => {
                let text = field
                    .text()
                    .await
                    .map_err(|e| AppError::BadRequest(format!("Failed to read website: {e}")))?;
                if !text.is_empty() {
                    website = Some(text);
                }
            }
            _ => {
                // Ignore unknown fields
            }
        }
    }

    // Validate required fields
    let image_data =
        image_data.ok_or_else(|| AppError::BadRequest("Missing required field: image".into()))?;
    let image_content_type = image_content_type
        .ok_or_else(|| AppError::BadRequest("Image content type not provided".into()))?;
    let name = name.ok_or_else(|| AppError::BadRequest("Missing required field: name".into()))?;
    let symbol =
        symbol.ok_or_else(|| AppError::BadRequest("Missing required field: symbol".into()))?;
    let description = description
        .ok_or_else(|| AppError::BadRequest("Missing required field: description".into()))?;

    // Validate field lengths - use constants from token_trading for consistency
    if name.is_empty() || name.len() > token_trading::MAX_TOKEN_NAME_LENGTH {
        return Err(AppError::BadRequest(format!(
            "Token name must be 1-{} characters",
            token_trading::MAX_TOKEN_NAME_LENGTH
        )));
    }
    if symbol.is_empty() || symbol.len() > token_trading::MAX_TOKEN_SYMBOL_LENGTH {
        return Err(AppError::BadRequest(format!(
            "Token symbol must be 1-{} characters",
            token_trading::MAX_TOKEN_SYMBOL_LENGTH
        )));
    }
    if description.is_empty() || description.len() > 500 {
        return Err(AppError::BadRequest(
            "Description must be 1-500 characters".into(),
        ));
    }

    tracing::info!(
        name = %name,
        symbol = %symbol,
        image_size = image_data.len(),
        content_type = %image_content_type,
        "Processing token metadata for IRYS upload"
    );

    // Step 1: Compress the image
    let processor = crate::services::ImageProcessor::from_env();
    let (compressed_data, output_content_type) = processor
        .compress_image(&image_data, &image_content_type)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "Image processing failed");
            match e {
                crate::services::image_processor::ImageProcessorError::ImageTooLarge(size, max) => {
                    AppError::BadRequest(format!(
                        "Image too large: {size} bytes (max: {max} bytes)"
                    ))
                }
                crate::services::image_processor::ImageProcessorError::InvalidFormat(fmt) => {
                    AppError::BadRequest(format!(
                        "Unsupported image format: {fmt}. Supported: JPEG, PNG, GIF, WebP"
                    ))
                }
                _ => AppError::Internal(format!("Image processing failed: {e}")),
            }
        })?;

    tracing::info!(
        original_size = image_data.len(),
        compressed_size = compressed_data.len(),
        output_type = %output_content_type,
        "Image compressed successfully"
    );

    // Step 2: Upload compressed image to IRYS
    let image_upload = irys_client
        .upload_image(&compressed_data, &output_content_type)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "Failed to upload image to IRYS");
            AppError::ServiceUnavailable(format!("Failed to upload image: {e}"))
        })?;

    tracing::info!(
        image_uri = %image_upload.url,
        image_id = %image_upload.id,
        "Image uploaded to IRYS"
    );

    // Step 3: Create metadata JSON
    let metadata = serde_json::json!({
        "name": name,
        "symbol": symbol,
        "description": description,
        "image": image_upload.url,
        "twitter": twitter,
        "website": website
    });

    // Step 4: Upload metadata to IRYS
    let metadata_upload = irys_client.upload_metadata(&metadata).await.map_err(|e| {
        tracing::error!(error = %e, "Failed to upload metadata to IRYS");
        AppError::ServiceUnavailable(format!("Failed to upload metadata: {e}"))
    })?;

    tracing::info!(
        metadata_uri = %metadata_upload.url,
        metadata_id = %metadata_upload.id,
        name = %name,
        symbol = %symbol,
        "Metadata uploaded to IRYS successfully"
    );

    Ok(Json(UploadMetadataResponse {
        image_uri: image_upload.url,
        metadata_uri: metadata_upload.url,
        name,
        symbol,
    }))
}

// ==================== Token Holders Endpoint ====================

/// Query parameters for token holders endpoint
#[derive(Debug, Deserialize, IntoParams)]
pub struct TokenHoldersQuery {
    /// Number of holders to return (default 20, max 100)
    #[param(default = 20)]
    pub limit: Option<i64>,
    /// URL-safe base64 encoded cursor for pagination
    pub cursor: Option<String>,
}

/// Individual holder item in the response
#[derive(Debug, Serialize, ToSchema)]
pub struct HolderItem {
    /// Wallet address of the holder
    pub wallet_address: String,
    /// User ID if the holder is a registered user
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_id: Option<Uuid>,
    /// Username if the holder is a registered user
    #[serde(skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    /// Avatar URL if the holder is a registered user
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avatar_url: Option<String>,
    /// Token balance (as string for precision)
    pub balance: String,
    /// Percentage of total supply (as string for precision)
    pub percentage: String,
    /// Follower count if the holder is a registered user
    #[serde(skip_serializing_if = "Option::is_none")]
    pub follower_count: Option<i32>,
}

/// Response for token holders endpoint
#[derive(Debug, Serialize, ToSchema)]
pub struct TokenHoldersResponse {
    /// List of token holders
    pub holders: Vec<HolderItem>,
    /// Total number of net-positive holders
    pub total_holders: i64,
    /// Whether there are more pages
    pub has_more: bool,
    /// Cursor for next page (if has_more is true)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Get paginated token holders with user profile enrichment
///
/// Returns token holders sorted by balance descending, with optional user profile data
/// for registered users. Uses keyset pagination for consistent results.
#[utoipa::path(
    get,
    path = "/api/v1/token/{token_mint}/holders",
    params(
        ("token_mint" = String, Path, description = "Token mint address"),
        TokenHoldersQuery
    ),
    responses(
        (status = 200, description = "Token holders list", body = TokenHoldersResponse),
        (status = 404, description = "Token not found"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Token"
)]
pub async fn get_token_holders(
    State(state): State<AppState>,
    Extension(_correlation_id): Extension<CorrelationId>,
    Path(token_mint): Path<String>,
    Query(params): Query<TokenHoldersQuery>,
) -> Result<Json<TokenHoldersResponse>> {
    let limit = params.limit.unwrap_or(20).clamp(1, 100);

    // 1. Validate token exists and get total_supply
    let token = state
        .token_indexing_queries
        .get_token_by_mint(&token_mint)
        .await
        .map_err(|e| AppError::Internal(format!("DB error: {e}")))?
        .ok_or_else(|| AppError::NotFound(format!("Token {token_mint} not found")))?;

    let total_supply = token.total_supply;

    // 2. Decode cursor if provided
    let cursor = params.cursor.as_ref().and_then(|c| decode_holder_cursor(c));

    // 3. Get token holders from database
    let (holders, has_more) = state
        .trade_indexing_queries
        .get_token_holders(&token_mint, cursor, limit)
        .await
        .map_err(|e| AppError::Internal(format!("DB error: {e}")))?;

    // 4. Get total holder count (net-positive)
    let total_holders = state
        .trade_indexing_queries
        .get_net_positive_holder_count(&token_mint)
        .await
        .map_err(|e| AppError::Internal(format!("DB error: {e}")))?;

    // 5. Batch fetch user data for holders
    let wallet_addresses: Vec<String> = holders.iter().map(|h| h.user_address.clone()).collect();
    let users_map = state
        .trade_indexing_queries
        .get_users_by_wallets(&wallet_addresses)
        .await
        .map_err(|e| AppError::Internal(format!("DB error: {e}")))?;

    // 6. Build response with percentage calculation
    let holder_items: Vec<HolderItem> = holders
        .iter()
        .map(|holder| {
            let user_info = users_map.get(&holder.user_address.to_lowercase());

            // Calculate percentage: (balance / total_supply) * 100
            let percentage = if total_supply > Decimal::ZERO {
                (holder.net_holdings / total_supply) * Decimal::from(100)
            } else {
                Decimal::ZERO
            };

            HolderItem {
                wallet_address: holder.user_address.clone(),
                user_id: user_info.map(|u| u.user_id),
                username: user_info.map(|u| u.username.clone()),
                avatar_url: user_info.and_then(|u| u.avatar_url.clone()),
                balance: holder.net_holdings.to_string(),
                percentage: percentage.to_string(),
                follower_count: user_info.map(|u| u.follower_count),
            }
        })
        .collect();

    // 7. Generate next cursor if there are more pages
    let next_cursor = if has_more {
        holders
            .last()
            .map(|h| encode_holder_cursor(h.net_holdings, &h.user_address))
    } else {
        None
    };

    Ok(Json(TokenHoldersResponse {
        holders: holder_items,
        total_holders,
        has_more,
        next_cursor,
    }))
}

/// Encode cursor for holder pagination using URL-safe base64
fn encode_holder_cursor(holdings: Decimal, user_address: &str) -> String {
    let raw = format!("{holdings}|{user_address}");
    general_purpose::URL_SAFE_NO_PAD.encode(raw)
}

/// Decode cursor for holder pagination
fn decode_holder_cursor(cursor: &str) -> Option<(Decimal, String)> {
    let decoded = general_purpose::URL_SAFE_NO_PAD.decode(cursor).ok()?;
    let decoded_str = String::from_utf8(decoded).ok()?;
    let mut parts = decoded_str.splitn(2, '|');
    let holdings_str = parts.next()?;
    let user_address = parts.next()?.to_string();
    let holdings = Decimal::from_str(holdings_str).ok()?;
    Some((holdings, user_address))
}

// ==================== Token Activity Endpoint ====================

/// Query parameters for token activity endpoint
#[derive(Debug, Deserialize, IntoParams)]
pub struct TokenActivityQuery {
    /// Filter activities by user ID
    pub user_id: Option<Uuid>,
    /// Base64 encoded cursor for pagination (rfc3339|uuid format)
    pub cursor: Option<String>,
    /// Number of activities to return (default 20, max 100)
    #[param(default = 20)]
    pub limit: Option<i64>,
}

/// Individual activity item in the response
#[derive(Debug, Serialize, ToSchema)]
pub struct TokenActivityItem {
    /// User ID if the trader is a registered user
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_id: Option<Uuid>,
    /// Username if the trader is a registered user
    #[serde(skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    /// Avatar URL if the trader is a registered user
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avatar_url: Option<String>,
    /// Trade side: "buy" or "sell"
    pub side: String,
    /// Token amount (in token units, not raw)
    pub token_amount: f64,
    /// Token decimals (always 6 for SPL tokens)
    pub token_decimals: i32,
    /// SOL amount (in SOL units, not lamports)
    pub sol_amount: f64,
    /// Unix timestamp of the activity
    pub timestamp: i64,
}

/// Response for token activity endpoint
#[derive(Debug, Serialize, ToSchema)]
pub struct TokenActivityResponse {
    /// List of activities
    pub activities: Vec<TokenActivityItem>,
    /// Cursor for next page (if has_more is true)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    /// Whether there are more pages
    pub has_more: bool,
}

/// Encode cursor for activity pagination using base64 (rfc3339|uuid format)
fn encode_activity_cursor(created_at: chrono::DateTime<chrono::Utc>, id: Uuid) -> String {
    general_purpose::STANDARD.encode(format!("{}|{}", created_at.to_rfc3339(), id))
}

/// Decode cursor for activity pagination
fn decode_activity_cursor(cursor: &str) -> Option<(chrono::DateTime<chrono::Utc>, Uuid)> {
    let decoded = general_purpose::STANDARD.decode(cursor).ok()?;
    let s = String::from_utf8(decoded).ok()?;
    let mut parts = s.splitn(2, '|');
    let ts = chrono::DateTime::parse_from_rfc3339(parts.next()?)
        .ok()?
        .with_timezone(&chrono::Utc);
    let id = Uuid::parse_str(parts.next()?).ok()?;
    Some((ts, id))
}

/// Get paginated token buy/sell activities with user profile enrichment
///
/// Returns trade activities sorted by timestamp descending, with optional user profile data
/// for registered users. Uses keyset pagination for consistent results.
#[utoipa::path(
    get,
    path = "/api/v1/token/{token_mint}/activity",
    params(
        ("token_mint" = String, Path, description = "Token mint address"),
        TokenActivityQuery
    ),
    responses(
        (status = 200, description = "Token activities list", body = TokenActivityResponse),
        (status = 404, description = "Token not found"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Token"
)]
pub async fn get_token_activity(
    State(state): State<AppState>,
    Extension(_correlation_id): Extension<CorrelationId>,
    Path(token_mint): Path<String>,
    Query(params): Query<TokenActivityQuery>,
) -> Result<Json<TokenActivityResponse>> {
    let limit = params.limit.unwrap_or(20).clamp(1, 100);

    // 1. Validate token exists
    let _token = state
        .token_indexing_queries
        .get_token_by_mint(&token_mint)
        .await
        .map_err(|e| AppError::Internal(format!("DB error: {e}")))?
        .ok_or_else(|| AppError::NotFound(format!("Token {token_mint} not found")))?;

    // 2. Decode cursor if provided (treat decode failures as no cursor - existing pattern)
    let cursor = params
        .cursor
        .as_ref()
        .and_then(|c| decode_activity_cursor(c));

    // 3. Get token activities with user enrichment
    let (activities, has_more) = state
        .trade_indexing_queries
        .get_token_activities_with_users(&token_mint, params.user_id, cursor, limit)
        .await
        .map_err(|e| AppError::Internal(format!("DB error: {e}")))?;

    // 4. Build response with decimal to f64 conversion
    let activity_items: Vec<TokenActivityItem> = activities
        .iter()
        .map(|activity| TokenActivityItem {
            user_id: activity.user_id,
            username: activity.username.clone(),
            avatar_url: activity.avatar_url.clone(),
            side: activity.transaction_type.clone(),
            token_amount: activity.amount_token.to_f64().unwrap_or(0.0),
            token_decimals: 6, // SPL tokens use 6 decimals
            sol_amount: activity.amount_sol.to_f64().unwrap_or(0.0),
            timestamp: activity.created_at.timestamp(),
        })
        .collect();

    // 5. Generate next cursor if there are more pages
    let next_cursor = if has_more {
        activities
            .last()
            .map(|a| encode_activity_cursor(a.created_at, a.id))
    } else {
        None
    };

    Ok(Json(TokenActivityResponse {
        activities: activity_items,
        next_cursor,
        has_more,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use uuid::Uuid;

    fn sample_escrow() -> VestingEscrow {
        VestingEscrow {
            _recipient: Pubkey::default(),
            _token_mint: Pubkey::default(),
            _creator: Pubkey::default(),
            base: Pubkey::default(),
            _escrow_bump: 0,
            _update_recipient_mode: 0,
            _cancel_mode: 0,
            _token_program_flag: 0,
            _padding_0: [0; 4],
            cliff_time: 1_000,
            frequency: 60,
            cliff_unlock_amount: 100,
            amount_per_period: 10,
            number_of_period: 10,
            total_claimed_amount: 0,
            _vesting_start_time: 0,
            cancelled_at: 0,
            _padding_1: 0,
            _buffer: [0; 5],
        }
    }

    #[test]
    fn calculate_claimable_amount_returns_expected_for_valid_schedule() {
        let escrow = sample_escrow();
        let claimable = calculate_claimable_amount(&escrow, Some(1_000 + (3 * 60))).unwrap();
        // cliff unlock (100) + 3 periods * 10 tokens
        assert_eq!(claimable, 130);
    }

    #[test]
    fn calculate_claimable_amount_rejects_zero_frequency() {
        let mut escrow = sample_escrow();
        escrow.frequency = 0;
        let result = calculate_claimable_amount(&escrow, Some(2_000));

        assert!(matches!(result, Err(AppError::Internal(msg)) if msg.contains("frequency")));
    }

    #[test]
    fn resolve_market_cap_prefers_live_cache_over_other_sources() {
        let resolved = resolve_market_cap(Some(1250.0), Some(12.0), Some(11.0), Some(10.0), 100.0);

        assert_eq!(resolved.market_cap, Some(12.5));
        assert_eq!(resolved.market_cap_usd, Some(1250.0));
        assert_eq!(resolved.source, "live_cache");
    }

    #[test]
    fn resolve_market_cap_prefers_headline_over_other_non_live_sources() {
        let resolved = resolve_market_cap(None, Some(12.0), Some(11.0), Some(10.0), 100.0);

        assert_eq!(resolved.market_cap, Some(12.0));
        assert_eq!(resolved.market_cap_usd, Some(1200.0));
        assert_eq!(resolved.source, "headline");
    }

    #[test]
    fn resolve_market_cap_uses_latest_then_hot_store_then_none() {
        let latest = resolve_market_cap(None, None, Some(9.5), Some(8.5), 200.0);
        assert_eq!(latest.market_cap, Some(9.5));
        assert_eq!(latest.market_cap_usd, Some(1900.0));
        assert_eq!(latest.source, "latest_trade");

        let hot_store = resolve_market_cap(None, None, None, Some(8.5), 200.0);
        assert_eq!(hot_store.market_cap, Some(8.5));
        assert_eq!(hot_store.market_cap_usd, Some(1700.0));
        assert_eq!(hot_store.source, "hot_store");

        let none = resolve_market_cap(None, None, None, None, 200.0);
        assert_eq!(none.market_cap, None);
        assert_eq!(none.market_cap_usd, None);
        assert_eq!(none.source, "none");
    }

    #[test]
    fn resolve_market_cap_rejects_non_positive_candidates() {
        let resolved = resolve_market_cap(None, Some(0.0), Some(-1.0), Some(3.0), 50.0);

        assert_eq!(resolved.market_cap, Some(3.0));
        assert_eq!(resolved.market_cap_usd, Some(150.0));
        assert_eq!(resolved.source, "hot_store");
    }

    #[test]
    fn holder_cursor_roundtrip_and_invalid_cases() {
        let holdings = Decimal::from_str("123.456").unwrap();
        let address = "wallet123";

        let cursor = encode_holder_cursor(holdings, address);
        let (decoded_holdings, decoded_address) =
            decode_holder_cursor(&cursor).expect("cursor should decode");

        assert_eq!(decoded_holdings, holdings);
        assert_eq!(decoded_address, address);

        // Invalid base64 should return None
        assert!(decode_holder_cursor("not-base64").is_none());

        // Missing separator should return None
        let bad_raw = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode("no-separator");
        assert!(decode_holder_cursor(&bad_raw).is_none());
    }

    #[test]
    fn activity_cursor_roundtrip_and_invalid_cases() {
        let ts = Utc::now();
        let id = Uuid::new_v4();

        let cursor = encode_activity_cursor(ts, id);
        let (decoded_ts, decoded_id) =
            decode_activity_cursor(&cursor).expect("activity cursor should decode");

        assert_eq!(decoded_id, id);
        // RFC3339 roundtrip keeps second-level precision
        assert_eq!(decoded_ts.timestamp(), ts.timestamp());

        // Invalid base64 should return None
        assert!(decode_activity_cursor("not-base64").is_none());

        // Malformed payload should return None
        let bad_payload =
            base64::engine::general_purpose::STANDARD.encode("missing-delimiter-and-uuid");
        assert!(decode_activity_cursor(&bad_payload).is_none());
    }
}
