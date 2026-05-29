use std::str::FromStr;
use std::sync::Arc;
use std::sync::RwLock;
use std::time::{Duration, Instant};

use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use chrono::Utc;
use db::{
    CreateTradeOrderV2Params, DatabaseManager, TradeOrderV2, TradeV2Queries,
    TransitionTradeOrderV2Params, UserQueries, VirtualPoolQueries,
};
use reqwest::{Client, StatusCode};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use shared::{
    types::{Environment, TradeExecutionStrategy, TradeRouteLegData, TradeRouteType},
    AppError,
};
use solana_sdk::instruction::{AccountMeta as SolAccountMeta, Instruction as SolInstruction};
use solana_sdk::message::Message;
use solana_sdk::signature::Signature;
use solana_sdk::signer::keypair::Keypair;
use solana_sdk::signer::Signer;
use solana_sdk::transaction::{Transaction, VersionedTransaction};
use token_trading::{
    BroadcastRailOrdering, BroadcastResult, BuyRequest, PreparedStmBuildCache, Pubkey,
    QuoteRequest, SellRequest, SendTokenRequest, TradeSide, TradingError, TradingService,
    ValidatedPoolSnapshot,
};
use trading_stream::{
    QueuedTradeOrderCreatePayload, RedpandaConfig, TradeFlowFamily, TradeSubmitRequestedEvent,
    TradeSubmitRequestedProducer,
};
use uuid::Uuid;

use crate::handlers::trading_protection::trading_user_inflight_ttl_secs;
use crate::middleware::TradingUser;
use crate::runtime_config::runtime_config;
use crate::services::asset_mints::{current_cluster_usdc_mint_str, is_current_cluster_usdc_mint};
use crate::services::hot_execution_gateway::HotExecutionGateway;
use crate::services::jupiter_swap_fee::{self, JupiterSwapFeePlan, JupiterSwapFeeTransferResult};
use crate::services::token_market::{
    build_market_profile, majors_allowlist_from_env, owned_read_majors_allowlist_from_env,
    profile_supported_on_current_cluster, TokenMarketProfile,
};
use crate::services::token_policy_bootstrap::{
    bootstrap_token_policy_once, TokenPolicyBootstrapContext,
};
use crate::services::trade_confirmation::TradeConfirmationSource;
use crate::services::trade_latency;
use crate::services::trade_lifecycle::{
    pending_payload_ttl_secs, pending_signature_retention_secs, queued_order_retention_secs,
    PendingTradePayload,
};
use crate::services::trading_hot_path::{
    PreparedExecutionCacheEnvelope, PreparedIntentFreshnessMarker, TradeSignerMode,
};
use crate::state::AppState;

const TRADE_SUBMIT_REQUESTED_TOPIC: &str = "trade.submit.requested";
const DEFAULT_SLIPPAGE_BPS: u32 = 100;
const DEFAULT_STM_PRIORITY_FEE: u64 = 50_000;
const DEFAULT_JUPITER_PRIORITY_FEE: u64 = 10_000;
const PRE_BROADCAST_BLOCKHASH_EXPIRY_BUFFER_BLOCKS: u64 = 8;
const DEFAULT_SYNC_TOKEN_POLICY_BOOTSTRAP_TIMEOUT_MS: u64 = 2_500;
pub const SOL_MINT_STR: &str = "So11111111111111111111111111111111111111112";
pub use crate::services::asset_mints::MAINNET_USDC_MINT_STR;

fn jupiter_swap_fee_applies_to_adapter(kind: TradeAdapterKind) -> bool {
    matches!(
        kind,
        TradeAdapterKind::Jupiter
            | TradeAdapterKind::JupiterUltra
            | TradeAdapterKind::CompositeSequential
            | TradeAdapterKind::CompositeAtomic
    )
}

fn jupiter_swap_fee_applies_to_asset_pair(kind: &AssetPairKind) -> bool {
    matches!(
        kind,
        AssetPairKind::UsdcToStm { .. } | AssetPairKind::StmToUsdc { .. }
    )
}

fn quote_input_mint_for_request(req: &CanonicalQuoteRequest) -> String {
    match req.side {
        CanonicalTradeSide::Buy => SOL_MINT_STR.to_string(),
        CanonicalTradeSide::Sell => req.token_mint.clone(),
    }
}

fn direct_input_output_mints(side: CanonicalTradeSide, token_mint: &str) -> (String, String) {
    match side {
        CanonicalTradeSide::Buy => (SOL_MINT_STR.to_string(), token_mint.to_string()),
        CanonicalTradeSide::Sell => (token_mint.to_string(), SOL_MINT_STR.to_string()),
    }
}

fn maybe_plan_jupiter_swap_fee(
    amount_in: &str,
    fee_mint: &str,
) -> Result<Option<JupiterSwapFeePlan>, AppError> {
    jupiter_swap_fee::plan_from_config(&runtime_config().jupiter_swap_fee, amount_in, fee_mint)
}

fn apply_jupiter_swap_fee_to_quote_response(
    quote: &mut CanonicalQuoteResponse,
    fee_plan: &JupiterSwapFeePlan,
) {
    quote.input_amount = fee_plan.gross_amount_in.clone();
    quote.input_amount_ui = format_amount_ui(&fee_plan.gross_amount_in, quote.input_decimals);
    quote.fee_breakdown = jupiter_swap_fee::merge_fee_breakdown(&quote.fee_breakdown, fee_plan);
    quote.execution_constraints =
        jupiter_swap_fee::persist_fee_plan(quote.execution_constraints.clone(), fee_plan);
}

fn apply_persisted_jupiter_swap_fee_to_request(req: &mut CanonicalSwapRequest) {
    if let Some(fee_plan) = jupiter_swap_fee::parse_fee_plan(req.execution_constraints.as_ref()) {
        req.amount_in = fee_plan.net_amount_in;
    }
}

fn merge_jupiter_swap_fee_into_execution_constraints(
    execution_constraints: Value,
    fee_plan: Option<&JupiterSwapFeePlan>,
) -> Value {
    if let Some(fee_plan) = fee_plan {
        jupiter_swap_fee::persist_fee_plan(execution_constraints, fee_plan)
    } else {
        execution_constraints
    }
}

fn merge_jupiter_swap_fee_into_fee_breakdown(
    fee_breakdown: Value,
    fee_plan: Option<&JupiterSwapFeePlan>,
) -> Value {
    if let Some(fee_plan) = fee_plan {
        jupiter_swap_fee::merge_fee_breakdown(&fee_breakdown, fee_plan)
    } else {
        fee_breakdown
    }
}

fn merge_composite_execution_constraints(
    execution_constraints: Value,
    plan: CompositeExecutionPlan,
    jupiter_manual_quote: Option<Value>,
) -> Value {
    let mut object = execution_constraints
        .as_object()
        .cloned()
        .unwrap_or_default();
    object.insert("composite_plan".to_string(), json!(plan));
    if let Some(jupiter_manual_quote) = jupiter_manual_quote {
        object.insert("jupiter_manual_quote".to_string(), jupiter_manual_quote);
    }
    Value::Object(object)
}

fn merge_jupiter_fee_transfer_result_into_execution_constraints(
    execution_constraints: Value,
    fee_transfer_result: Option<&JupiterSwapFeeTransferResult>,
) -> Value {
    if let Some(fee_transfer_result) = fee_transfer_result {
        jupiter_swap_fee::persist_fee_transfer_result(execution_constraints, fee_transfer_result)
    } else {
        execution_constraints
    }
}

fn flow_family_from_routing(adapter: &str, provider: &str, is_hot: bool) -> TradeFlowFamily {
    TradeFlowFamily::from_adapter(adapter, provider, is_hot)
}

fn flow_family_from_execution_constraints(execution_constraints: &Value) -> Option<String> {
    execution_constraints
        .get("flow_family")
        .and_then(Value::as_str)
        .map(ToString::to_string)
}

fn submit_shard_from_execution_constraints(execution_constraints: &Value) -> Option<u16> {
    execution_constraints
        .get("submit_shard")
        .and_then(Value::as_u64)
        .and_then(|value| u16::try_from(value).ok())
}

fn confirmation_shard_from_execution_constraints(execution_constraints: &Value) -> Option<u16> {
    execution_constraints
        .get("confirmation_shard")
        .and_then(Value::as_u64)
        .and_then(|value| u16::try_from(value).ok())
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TradeAdapterKind {
    PumpStm,
    Jupiter,
    JupiterUltra,
    CompositeSequential,
    CompositeAtomic,
}

impl TradeAdapterKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            TradeAdapterKind::PumpStm => "pump_stm",
            TradeAdapterKind::Jupiter => "jupiter",
            TradeAdapterKind::JupiterUltra => "jupiter_ultra",
            TradeAdapterKind::CompositeSequential => "composite_hybrid",
            TradeAdapterKind::CompositeAtomic => "composite_atomic",
        }
    }

    pub fn provider(&self) -> &'static str {
        match self {
            TradeAdapterKind::PumpStm => "streamfun",
            TradeAdapterKind::Jupiter => "jupiter",
            TradeAdapterKind::JupiterUltra => "jupiter",
            TradeAdapterKind::CompositeSequential => "streamfun+jupiter",
            TradeAdapterKind::CompositeAtomic => "streamfun+jupiter_manual",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum CanonicalTradeSide {
    Buy,
    Sell,
}

impl CanonicalTradeSide {
    pub fn as_str(&self) -> &'static str {
        match self {
            CanonicalTradeSide::Buy => "buy",
            CanonicalTradeSide::Sell => "sell",
        }
    }

    pub fn to_trade_side(&self) -> TradeSide {
        match self {
            CanonicalTradeSide::Buy => TradeSide::Buy,
            CanonicalTradeSide::Sell => TradeSide::Sell,
        }
    }
}

impl FromStr for CanonicalTradeSide {
    type Err = AppError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_lowercase().as_str() {
            "buy" => Ok(Self::Buy),
            "sell" => Ok(Self::Sell),
            _ => Err(AppError::BadRequest(format!(
                "Invalid side '{}'. Must be 'buy' or 'sell'",
                value
            ))),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CanonicalQuoteRequest {
    pub token_mint: String,
    pub side: CanonicalTradeSide,
    pub amount_in: String,
    pub slippage_bps: u32,
    #[serde(default)]
    pub slippage_explicit: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssetPairQuoteRequest {
    pub input_mint: String,
    pub output_mint: String,
    pub amount_in: String,
    pub slippage_bps: u32,
    #[serde(default)]
    pub slippage_explicit: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CanonicalQuoteResponse {
    pub quote_id: String,
    pub route_fingerprint: String,
    pub adapter: String,
    pub provider: String,
    pub token_mint: String,
    pub input_mint: String,
    pub output_mint: String,
    pub input_decimals: u8,
    pub output_decimals: u8,
    pub route_type: TradeRouteType,
    pub execution_strategy: TradeExecutionStrategy,
    pub legs: Vec<TradeRouteLegData>,
    pub input_amount: String,
    pub output_amount: String,
    pub minimum_out: String,
    pub input_amount_ui: String,
    pub expected_output_ui: String,
    pub minimum_output_ui: String,
    pub token_decimals: u8,
    pub quote_asset_decimals: u8,
    pub valid_until: i64,
    pub fee_breakdown: Value,
    pub execution_constraints: Value,
    pub warnings: Vec<String>,
    pub price: String,
    pub price_impact_bps: i32,
    #[serde(skip_serializing, skip_deserializing, default)]
    pub provider_quote: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CanonicalSwapRequest {
    pub token_mint: String,
    pub side: CanonicalTradeSide,
    pub input_mint: String,
    pub output_mint: String,
    pub amount_in: String,
    pub minimum_out: String,
    pub slippage_bps: Option<u32>,
    #[serde(default)]
    pub slippage_explicit: bool,
    pub priority_fee: Option<u64>,
    pub idempotency_key: Option<String>,
    pub quote_id: Option<String>,
    pub route_fingerprint: Option<String>,
    pub quote_valid_until: Option<i64>,
    pub allow_server_reroute: bool,
    pub prepared_intent_id: Option<String>,
    pub delegated_session_id: Option<String>,
    #[serde(skip_serializing, skip_deserializing, default)]
    pub signer_mode: Option<TradeSignerMode>,
    #[serde(skip_serializing, skip_deserializing, default)]
    pub execution_constraints: Option<Value>,
    #[serde(skip_serializing, skip_deserializing, default)]
    pub provider_quote: Option<Value>,
    #[serde(skip_serializing, skip_deserializing, default)]
    pub prepared_execution_cache: Option<Value>,
    #[serde(skip_serializing, skip_deserializing, default)]
    pub retry_attempt: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssetPairSwapRequest {
    pub input_mint: String,
    pub output_mint: String,
    pub amount_in: String,
    pub minimum_out: String,
    pub slippage_bps: Option<u32>,
    #[serde(default)]
    pub slippage_explicit: bool,
    pub priority_fee: Option<u64>,
    pub idempotency_key: Option<String>,
    pub quote_id: Option<String>,
    pub route_fingerprint: Option<String>,
    pub quote_valid_until: Option<i64>,
    pub allow_server_reroute: bool,
    pub prepared_intent_id: Option<String>,
    pub delegated_session_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CanonicalSwapSubmitResponse {
    pub order_id: String,
    pub status: String,
    pub signature: Option<String>,
    pub adapter: String,
    pub provider: String,
    pub quote_id: Option<String>,
    pub route_fingerprint: Option<String>,
    pub token_mint: String,
    pub side: String,
    pub input_mint: String,
    pub output_mint: String,
    pub input_decimals: u8,
    pub output_decimals: u8,
    pub route_type: TradeRouteType,
    pub execution_strategy: TradeExecutionStrategy,
    pub legs: Vec<TradeRouteLegData>,
    pub amount_in: String,
    pub amount_out: String,
    pub minimum_out: String,
    pub expected_out: String,
    pub actual_out: Option<String>,
    pub input_amount_ui: String,
    pub minimum_output_ui: String,
    pub expected_output_ui: String,
    pub actual_output_ui: Option<String>,
    pub token_decimals: u8,
    pub quote_asset_decimals: u8,
    pub price: String,
    pub price_impact_bps: i32,
    pub effective_signer_mode: Option<String>,
    pub fallback_to_privy: Option<bool>,
    pub fallback_reason: Option<String>,
    pub error_class: Option<String>,
    pub error_message: Option<String>,
    pub retryable: Option<bool>,
    pub unsupported_reason: Option<String>,
    pub requested_rail: Option<String>,
    pub accepted_rail: Option<String>,
    pub flow_family: Option<String>,
    pub submit_shard: Option<u16>,
    pub confirmation_shard: Option<u16>,
    pub fee_policy_label: Option<String>,
    pub compute_priority_fee_micro_lamports: Option<u64>,
    pub jito_tip_lamports: Option<u64>,
    pub optimistic_state: Option<String>,
    pub jito_bundle_id: Option<String>,
    pub jito_accepted_at_ms: Option<i64>,
    pub jito_retry_count: Option<u32>,
    pub jito_retry_reasons: Option<Vec<String>>,
    pub partial_status: Option<String>,
    pub intermediate_asset_mint: Option<String>,
    pub sponsored_gas_eligible: Option<bool>,
    pub sponsored_gas_used: Option<bool>,
    pub fee_payer_mode: Option<String>,
    pub inventory_requested: Option<bool>,
    pub inventory_eligible: Option<bool>,
    pub inventory_used: Option<bool>,
    pub inventory_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CanonicalStatusResponse {
    pub order_id: String,
    pub signature: Option<String>,
    pub status: String,
    pub token_mint: String,
    pub side: String,
    pub input_mint: String,
    pub output_mint: String,
    pub input_decimals: u8,
    pub output_decimals: u8,
    pub route_type: TradeRouteType,
    pub execution_strategy: TradeExecutionStrategy,
    pub legs: Vec<TradeRouteLegData>,
    pub amount_in: String,
    pub amount_out: String,
    pub minimum_out: String,
    pub expected_out: String,
    pub actual_out: Option<String>,
    pub input_amount_ui: String,
    pub minimum_output_ui: String,
    pub expected_output_ui: String,
    pub actual_output_ui: Option<String>,
    pub token_decimals: u8,
    pub quote_asset_decimals: u8,
    pub adapter: String,
    pub provider: String,
    pub quote_id: Option<String>,
    pub route_fingerprint: Option<String>,
    pub lifecycle_seq: u64,
    pub effective_signer_mode: Option<String>,
    pub fallback_to_privy: Option<bool>,
    pub fallback_reason: Option<String>,
    pub error_class: Option<String>,
    pub retryable: Option<bool>,
    pub unsupported_reason: Option<String>,
    pub error_message: Option<String>,
    pub created_at: i64,
    pub confirmed_at: Option<i64>,
    pub requested_rail: Option<String>,
    pub accepted_rail: Option<String>,
    pub flow_family: Option<String>,
    pub submit_shard: Option<u16>,
    pub confirmation_shard: Option<u16>,
    pub fee_policy_label: Option<String>,
    pub compute_priority_fee_micro_lamports: Option<u64>,
    pub jito_tip_lamports: Option<u64>,
    pub optimistic_state: Option<String>,
    pub jito_bundle_id: Option<String>,
    pub jito_accepted_at_ms: Option<i64>,
    pub jito_retry_count: Option<u32>,
    pub jito_retry_reasons: Option<Vec<String>>,
    pub final_truth_source: Option<String>,
    pub final_truth_at_ms: Option<i64>,
    pub partial_status: Option<String>,
    pub intermediate_asset_mint: Option<String>,
    pub sponsored_gas_eligible: Option<bool>,
    pub sponsored_gas_used: Option<bool>,
    pub fee_payer_mode: Option<String>,
    pub inventory_requested: Option<bool>,
    pub inventory_eligible: Option<bool>,
    pub inventory_used: Option<bool>,
    pub inventory_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CompositeExecutionPlan {
    input_mint: String,
    output_mint: String,
    route_type: TradeRouteType,
    execution_strategy: TradeExecutionStrategy,
    legs: Vec<TradeRouteLegData>,
    aggregate_quote_id: String,
    aggregate_route_fingerprint: String,
    inventory_requested: bool,
    inventory_eligible: bool,
    inventory_reason: Option<String>,
    sponsored_gas_eligible: bool,
    sponsored_gas_used: bool,
    fee_payer_mode: Option<String>,
    partial_status: Option<String>,
    intermediate_asset_mint: Option<String>,
}

#[derive(Debug, Clone)]
struct CompositeSponsorConfig {
    enabled: bool,
    sponsor_wallet_id: Option<String>,
    sponsor_wallet_address: Option<String>,
    min_user_sol_lamports: u64,
    max_sponsored_lamports: u64,
    user_token_account_size: usize,
    composite_compute_unit_limit: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct JupiterSwapInstructionAccount {
    pubkey: String,
    #[serde(rename = "isSigner")]
    is_signer: bool,
    #[serde(rename = "isWritable")]
    is_writable: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct JupiterSwapInstructionData {
    #[serde(rename = "programId")]
    program_id: String,
    accounts: Vec<JupiterSwapInstructionAccount>,
    data: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct JupiterSwapInstructionsResponse {
    #[serde(default, rename = "computeBudgetInstructions")]
    compute_budget_instructions: Vec<JupiterSwapInstructionData>,
    #[serde(default, rename = "setupInstructions")]
    setup_instructions: Vec<JupiterSwapInstructionData>,
    #[serde(default, rename = "otherInstructions")]
    other_instructions: Vec<JupiterSwapInstructionData>,
    #[serde(default, rename = "swapInstruction")]
    swap_instruction: Option<JupiterSwapInstructionData>,
    #[serde(default, rename = "cleanupInstruction")]
    cleanup_instruction: Option<JupiterSwapInstructionData>,
    #[serde(default, rename = "addressLookupTableAddresses")]
    address_lookup_table_addresses: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum AssetPairKind {
    SolToStm { token_mint: String },
    StmToSol { token_mint: String },
    UsdcToStm { token_mint: String },
    StmToUsdc { token_mint: String },
}

#[derive(Debug, Clone)]
struct ResponseRouteContext {
    adapter: String,
    provider: String,
    input_mint: String,
    output_mint: String,
    input_decimals: u8,
    output_decimals: u8,
    route_type: TradeRouteType,
    execution_strategy: TradeExecutionStrategy,
    legs: Vec<TradeRouteLegData>,
    partial_status: Option<String>,
    intermediate_asset_mint: Option<String>,
    sponsored_gas_eligible: Option<bool>,
    sponsored_gas_used: Option<bool>,
    fee_payer_mode: Option<String>,
    inventory_requested: Option<bool>,
    inventory_eligible: Option<bool>,
    inventory_used: Option<bool>,
    inventory_reason: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct AdapterSwapResult {
    signature: String,
    amount_out: String,
    price: String,
    price_impact_bps: i32,
    requested_rail: Option<String>,
    accepted_rail: Option<String>,
    fee_policy_label: Option<String>,
    compute_priority_fee_micro_lamports: Option<u64>,
    jito_tip_lamports: Option<u64>,
    optimistic_state: Option<String>,
    jito_bundle_id: Option<String>,
    jito_accepted_at_ms: Option<i64>,
    jito_retry_count: u32,
    jito_retry_reasons: Vec<String>,
    effective_signer_mode: Option<TradeSignerMode>,
    fallback_to_privy: Option<bool>,
    fallback_reason: Option<String>,
    jupiter_execute_attempt_count: Option<u32>,
    jupiter_execute_final_outcome: Option<String>,
    writable_account_set_hash: Option<String>,
    stage_latencies: SwapStageLatencies,
}

#[derive(Debug, Clone)]
pub(crate) struct PreparedAdapterSwap {
    signed_transaction_base64: String,
    expected_signature: Option<String>,
    amount_out: String,
    price: String,
    price_impact_bps: i32,
    requested_rail: Option<String>,
    rail_ordering: Option<BroadcastRailOrdering>,
    fee_policy_label: Option<String>,
    compute_priority_fee_micro_lamports: Option<u64>,
    jito_tip_lamports: Option<u64>,
    last_valid_block_height: Option<u64>,
    blockhash_fetched_at_ms: Option<i64>,
    effective_signer_mode: TradeSignerMode,
    fallback_to_privy: bool,
    fallback_reason: Option<String>,
    stage_latencies: SwapStageLatencies,
}

#[derive(Debug, Clone)]
pub(crate) struct PreBroadcastTradeObservation {
    signature: String,
    effective_signer_mode: TradeSignerMode,
    fallback_to_privy: bool,
    fallback_reason: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct SwapStageLatencies {
    pub build_latency_ms: Option<u64>,
    pub sign_latency_ms: Option<u64>,
    pub submit_latency_ms: Option<u64>,
}

fn merge_optional_latency(left: Option<u64>, right: Option<u64>) -> Option<u64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.saturating_add(right)),
        (Some(left), None) => Some(left),
        (None, Some(right)) => Some(right),
        (None, None) => None,
    }
}

fn merge_stage_latencies(
    first: &SwapStageLatencies,
    second: &SwapStageLatencies,
) -> SwapStageLatencies {
    SwapStageLatencies {
        build_latency_ms: merge_optional_latency(first.build_latency_ms, second.build_latency_ms),
        sign_latency_ms: merge_optional_latency(first.sign_latency_ms, second.sign_latency_ms),
        submit_latency_ms: merge_optional_latency(
            first.submit_latency_ms,
            second.submit_latency_ms,
        ),
    }
}

#[derive(Debug)]
pub(crate) struct AdapterExecutionError {
    pub error: AppError,
    pub stage_latencies: SwapStageLatencies,
}

#[derive(Debug, Clone)]
pub struct QueuedSwapExecutionOutcome {
    pub response: CanonicalSwapSubmitResponse,
    pub stage_latencies: SwapStageLatencies,
}

#[derive(Clone)]
pub enum QueuedSwapPreparationResult {
    Prepared(PreparedQueuedSwapExecution),
    Completed(QueuedSwapExecutionOutcome),
}

#[derive(Clone)]
pub struct PreparedQueuedSwapExecution {
    pub order_seed: QueuedTradeOrderCreatePayload,
    pub user: TradingUser,
    pub swap_request: CanonicalSwapRequest,
    pub priority_fee: Option<u64>,
    pub enqueued_at_ms: i64,
    pub queued_created_at_ms: i64,
    pub adapter: Arc<dyn TradeExecutionAdapter>,
    pub prepared_swap: PreparedAdapterSwap,
}

#[derive(Debug, Clone)]
pub struct TransactionSignOutcome {
    pub signed_transaction_base64: String,
    pub effective_signer_mode: TradeSignerMode,
    pub fallback_to_privy: bool,
    pub fallback_reason: Option<String>,
}

#[derive(Debug, Clone, Copy)]
pub struct TransactionSignRequest<'a> {
    pub wallet_id: &'a str,
    pub wallet_address: Option<&'a str>,
    pub transaction_base64: &'a str,
    pub use_mainnet: bool,
    pub signer_mode: Option<TradeSignerMode>,
    pub delegated_session_id: Option<&'a str>,
}

#[async_trait::async_trait]
pub trait ServerWalletSigner: Send + Sync {
    async fn sign_transaction(
        &self,
        request: TransactionSignRequest<'_>,
    ) -> Result<TransactionSignOutcome, AppError>;
}

#[async_trait::async_trait]
pub(crate) trait TradePreBroadcastObserver: Send + Sync {
    async fn observe_pre_broadcast(&self, observation: PreBroadcastTradeObservation);
}

pub struct PrivyServerWalletSigner {
    client: Arc<privy::PrivyClient>,
}

impl PrivyServerWalletSigner {
    pub fn new(client: Arc<privy::PrivyClient>) -> Self {
        Self { client }
    }
}

#[async_trait::async_trait]
impl ServerWalletSigner for PrivyServerWalletSigner {
    async fn sign_transaction(
        &self,
        request: TransactionSignRequest<'_>,
    ) -> Result<TransactionSignOutcome, AppError> {
        crate::metrics::trading_lifecycle_metrics().signer_inflight_add(1);
        let mut attempt = 0u8;
        let result = loop {
            attempt = attempt.saturating_add(1);
            match self
                .client
                .server_wallet_sign(
                    request.wallet_id,
                    request.transaction_base64,
                    request.use_mainnet,
                )
                .await
            {
                Ok(signed) => {
                    break Ok(TransactionSignOutcome {
                        signed_transaction_base64: signed,
                        effective_signer_mode: TradeSignerMode::PrivyServerWallet,
                        fallback_to_privy: false,
                        fallback_reason: None,
                    })
                }
                Err(error) if error.is_retryable() && attempt < 2 => {
                    tokio::time::sleep(std::time::Duration::from_millis(75)).await;
                }
                Err(error) => {
                    break Err(AppError::Internal(format!(
                        "Transaction signing failed: {error}"
                    )))
                }
            }
        };
        crate::metrics::trading_lifecycle_metrics().signer_inflight_sub(1);
        result
    }
}

#[derive(Clone)]
struct LocalDelegatedSignerRegistry {
    keys_by_handle: Arc<std::collections::HashMap<String, Arc<Keypair>>>,
}

#[derive(Clone)]
struct LocalDelegatedSignerAvailabilityRegistry {
    handles: Arc<std::collections::HashSet<String>>,
}

impl LocalDelegatedSignerRegistry {
    fn from_env() -> Option<Self> {
        let raw = std::env::var("TRADING_SESSION_SIGNER_KEYS_JSON").ok()?;
        if raw.trim().is_empty() || raw.trim() == "{}" {
            return None;
        }
        let parsed: std::collections::HashMap<String, String> = serde_json::from_str(&raw).ok()?;
        let mut keys_by_handle = std::collections::HashMap::new();
        for (handle, encoded_keypair) in parsed {
            if encoded_keypair.trim().is_empty() {
                continue;
            }
            let keypair = Keypair::from_base58_string(&encoded_keypair);
            keys_by_handle.insert(handle, Arc::new(keypair));
        }
        if keys_by_handle.is_empty() {
            None
        } else {
            Some(Self {
                keys_by_handle: Arc::new(keys_by_handle),
            })
        }
    }

    fn find_keypair(
        &self,
        wallet_id: Option<&str>,
        wallet_address: Option<&str>,
    ) -> Option<Arc<Keypair>> {
        wallet_id
            .and_then(|wallet_id| self.keys_by_handle.get(wallet_id).cloned())
            .or_else(|| {
                wallet_address.and_then(|address| self.keys_by_handle.get(address).cloned())
            })
    }

    fn sign_transaction_base64(
        &self,
        keypair: &Keypair,
        transaction_base64: &str,
    ) -> Result<String, AppError> {
        let tx_bytes = BASE64
            .decode(transaction_base64)
            .map_err(|e| AppError::Internal(format!("Failed to decode transaction: {e}")))?;

        if let Ok(mut versioned) = bincode::deserialize::<VersionedTransaction>(&tx_bytes) {
            let signer_keys = versioned.message.static_account_keys();
            let signer_count = versioned.message.header().num_required_signatures as usize;
            let signer_pubkey = keypair.pubkey();
            let signer_index = signer_keys
                .iter()
                .take(signer_count)
                .position(|pubkey| pubkey == &signer_pubkey)
                .ok_or_else(|| {
                    AppError::Forbidden(
                        "Delegated local signer does not match any required signer".into(),
                    )
                })?;
            let message_data = versioned.message.serialize();
            if versioned.signatures.len() < signer_count {
                versioned
                    .signatures
                    .resize(signer_count, Signature::default());
            }
            versioned.signatures[signer_index] = keypair.sign_message(&message_data);
            let signed_bytes = bincode::serialize(&versioned).map_err(|e| {
                AppError::Internal(format!("Failed to serialize versioned transaction: {e}"))
            })?;
            let _: VersionedTransaction = bincode::deserialize(&signed_bytes).map_err(|e| {
                AppError::Internal(format!(
                    "Failed to validate locally signed versioned transaction: {e}"
                ))
            })?;
            return Ok(BASE64.encode(signed_bytes));
        }

        let mut transaction: Transaction = bincode::deserialize(&tx_bytes).map_err(|e| {
            AppError::Internal(format!("Failed to deserialize legacy transaction: {e}"))
        })?;
        let recent_blockhash = transaction.message.recent_blockhash;
        transaction
            .try_sign(&[keypair], recent_blockhash)
            .map_err(|e| AppError::Internal(format!("Failed to sign transaction locally: {e}")))?;
        let signed_bytes = bincode::serialize(&transaction)
            .map_err(|e| AppError::Internal(format!("Failed to serialize transaction: {e}")))?;
        let _: Transaction = bincode::deserialize(&signed_bytes).map_err(|e| {
            AppError::Internal(format!(
                "Failed to validate locally signed legacy transaction: {e}"
            ))
        })?;
        Ok(BASE64.encode(signed_bytes))
    }
}

impl LocalDelegatedSignerAvailabilityRegistry {
    fn from_env() -> Option<Self> {
        let raw = std::env::var("TRADING_SESSION_SIGNER_AVAILABILITY_JSON").ok()?;
        if raw.trim().is_empty() || raw.trim() == "{}" {
            return None;
        }
        let parsed = serde_json::from_str::<serde_json::Value>(&raw).ok()?;
        let object = parsed.as_object()?;
        let handles = object
            .iter()
            .filter_map(|(handle, value)| {
                let enabled = match value {
                    serde_json::Value::Bool(enabled) => *enabled,
                    serde_json::Value::String(raw) => {
                        let normalized = raw.trim().to_ascii_lowercase();
                        !normalized.is_empty()
                            && normalized != "false"
                            && normalized != "0"
                            && normalized != "disabled"
                    }
                    serde_json::Value::Null => false,
                    _ => true,
                };
                enabled.then_some(handle.clone())
            })
            .collect::<std::collections::HashSet<_>>();
        if handles.is_empty() {
            None
        } else {
            Some(Self {
                handles: Arc::new(handles),
            })
        }
    }

    fn is_available(&self, wallet_id: Option<&str>, wallet_address: Option<&str>) -> bool {
        wallet_id
            .map(|wallet_id| self.handles.contains(wallet_id))
            .unwrap_or(false)
            || wallet_address
                .map(|wallet_address| self.handles.contains(wallet_address))
                .unwrap_or(false)
    }
}

pub(crate) fn local_signer_available_for_wallet(
    wallet_id: Option<&str>,
    wallet_address: Option<&str>,
) -> bool {
    if LocalDelegatedSignerAvailabilityRegistry::from_env()
        .map(|registry| registry.is_available(wallet_id, wallet_address))
        .unwrap_or(false)
    {
        return true;
    }

    LocalDelegatedSignerRegistry::from_env()
        .and_then(|registry| registry.find_keypair(wallet_id, wallet_address))
        .is_some()
}

fn extract_signature_from_signed_transaction_base64(
    signed_transaction_base64: &str,
) -> Result<String, AppError> {
    let tx_bytes = BASE64
        .decode(signed_transaction_base64)
        .map_err(|e| AppError::Internal(format!("Failed to decode signed transaction: {e}")))?;

    if let Ok(versioned) = bincode::deserialize::<VersionedTransaction>(&tx_bytes) {
        return versioned
            .signatures
            .first()
            .map(ToString::to_string)
            .ok_or_else(|| {
                AppError::Internal("Signed versioned transaction missing signature".into())
            });
    }

    let transaction: Transaction = bincode::deserialize(&tx_bytes).map_err(|e| {
        AppError::Internal(format!("Failed to deserialize signed transaction: {e}"))
    })?;
    transaction
        .signatures
        .first()
        .map(ToString::to_string)
        .ok_or_else(|| AppError::Internal("Signed legacy transaction missing signature".into()))
}

pub struct FallbackServerWalletSigner {
    privy: Option<Arc<PrivyServerWalletSigner>>,
    local_registry: Option<LocalDelegatedSignerRegistry>,
}

impl FallbackServerWalletSigner {
    pub fn new(privy_client: Option<Arc<privy::PrivyClient>>) -> Self {
        Self {
            privy: privy_client.map(|client| Arc::new(PrivyServerWalletSigner::new(client))),
            local_registry: LocalDelegatedSignerRegistry::from_env(),
        }
    }
}

#[async_trait::async_trait]
impl ServerWalletSigner for FallbackServerWalletSigner {
    async fn sign_transaction(
        &self,
        request: TransactionSignRequest<'_>,
    ) -> Result<TransactionSignOutcome, AppError> {
        let prefer_local = matches!(
            request.signer_mode,
            Some(TradeSignerMode::DelegatedSession | TradeSignerMode::LocalDelegatedKey)
        );

        if prefer_local {
            if let Some(registry) = self.local_registry.as_ref() {
                if let Some(keypair) =
                    registry.find_keypair(Some(request.wallet_id), request.wallet_address)
                {
                    crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
                        "v2",
                        "signer_mode_local_delegated_key",
                        1,
                    );
                    crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
                        "v2",
                        "delegated_sign_started",
                        0,
                    );
                    let started_at = std::time::Instant::now();
                    let signed =
                        registry.sign_transaction_base64(&keypair, request.transaction_base64)?;
                    crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
                        "v2",
                        "delegated_sign_completed",
                        started_at.elapsed().as_millis() as u64,
                    );
                    return Ok(TransactionSignOutcome {
                        signed_transaction_base64: signed,
                        effective_signer_mode: TradeSignerMode::LocalDelegatedKey,
                        fallback_to_privy: false,
                        fallback_reason: None,
                    });
                }
            }

            let fallback_reason = if self.local_registry.is_none() {
                Some("local_signer_registry_unavailable".to_string())
            } else {
                Some("local_signer_key_not_found".to_string())
            };
            crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
                "v2",
                "delegated_sign_fallback_privy",
                1,
            );
            let privy = self
                .privy
                .as_ref()
                .ok_or_else(|| AppError::ServiceUnavailable("Signer unavailable".into()))?;
            let mut outcome = privy.sign_transaction(request).await?;
            outcome.fallback_to_privy = true;
            outcome.fallback_reason = fallback_reason;
            return Ok(outcome);
        }

        crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
            "v2",
            "signer_mode_privy_server_wallet",
            1,
        );
        self.privy
            .as_ref()
            .ok_or_else(|| AppError::ServiceUnavailable("Signer unavailable".into()))?
            .sign_transaction(request)
            .await
    }
}

#[async_trait::async_trait]
pub trait TradeExecutionAdapter: Send + Sync {
    fn kind(&self) -> TradeAdapterKind;

    async fn quote(
        &self,
        user: Option<&TradingUser>,
        req: &CanonicalQuoteRequest,
    ) -> Result<CanonicalQuoteResponse, AppError>;

    async fn execute_swap(
        &self,
        user: &TradingUser,
        req: &CanonicalSwapRequest,
        pre_broadcast_observer: Option<&dyn TradePreBroadcastObserver>,
    ) -> Result<AdapterSwapResult, AdapterExecutionError>;

    async fn prepare_swap(
        &self,
        _user: &TradingUser,
        _req: &CanonicalSwapRequest,
        _pre_broadcast_observer: Option<&dyn TradePreBroadcastObserver>,
    ) -> Result<PreparedAdapterSwap, AdapterExecutionError> {
        Err(AdapterExecutionError {
            error: AppError::ServiceUnavailable(format!(
                "staged hot execution unsupported for {}",
                self.kind().as_str()
            )),
            stage_latencies: SwapStageLatencies::default(),
        })
    }

    async fn submit_prepared_swap(
        &self,
        _prepared: PreparedAdapterSwap,
    ) -> Result<AdapterSwapResult, AdapterExecutionError> {
        Err(AdapterExecutionError {
            error: AppError::ServiceUnavailable(format!(
                "staged broadcast unsupported for {}",
                self.kind().as_str()
            )),
            stage_latencies: SwapStageLatencies::default(),
        })
    }
}

pub struct PumpStmAdapter {
    trading_service: Arc<TradingService>,
    signer: Option<Arc<dyn ServerWalletSigner>>,
}

impl PumpStmAdapter {
    pub fn new(
        trading_service: Arc<TradingService>,
        signer: Option<Arc<dyn ServerWalletSigner>>,
    ) -> Self {
        Self {
            trading_service,
            signer,
        }
    }
}

#[async_trait::async_trait]
impl TradeExecutionAdapter for PumpStmAdapter {
    fn kind(&self) -> TradeAdapterKind {
        TradeAdapterKind::PumpStm
    }

    async fn quote(
        &self,
        _user: Option<&TradingUser>,
        req: &CanonicalQuoteRequest,
    ) -> Result<CanonicalQuoteResponse, AppError> {
        let applied_slippage_bps = req.slippage_bps;
        let (quote, pool_snapshot) = self
            .trading_service
            .get_quote_with_snapshot(&QuoteRequest {
                token_mint: req.token_mint.clone(),
                side: req.side.to_trade_side(),
                amount: req.amount_in.clone(),
            })
            .await
            .map_err(map_trading_error)?;

        let fingerprint = compute_route_fingerprint(
            TradeAdapterKind::PumpStm,
            &req.token_mint,
            req.side.as_str(),
            &quote.input_amount,
            &quote.output_amount,
        );

        let input_amount = quote.input_amount.clone();
        let output_amount = quote.output_amount.clone();
        let minimum_out = calculate_minimum_out(&output_amount, applied_slippage_bps)?;
        let execution_constraints = enrich_execution_constraints(
            self.kind(),
            json!({
                "slippage_bps": applied_slippage_bps,
                "deadline_ms": quote.valid_until,
                "expected_out": output_amount,
            }),
            applied_slippage_bps,
            None,
        );

        Ok(CanonicalQuoteResponse {
            quote_id: Uuid::new_v4().to_string(),
            route_fingerprint: fingerprint,
            adapter: self.kind().as_str().to_string(),
            provider: self.kind().provider().to_string(),
            token_mint: req.token_mint.clone(),
            input_mint: if matches!(req.side, CanonicalTradeSide::Buy) {
                SOL_MINT_STR.to_string()
            } else {
                req.token_mint.clone()
            },
            output_mint: if matches!(req.side, CanonicalTradeSide::Buy) {
                req.token_mint.clone()
            } else {
                SOL_MINT_STR.to_string()
            },
            input_decimals: input_decimals_for_side(req.side, 6),
            output_decimals: output_decimals_for_side(req.side, 6),
            route_type: TradeRouteType::Direct,
            execution_strategy: TradeExecutionStrategy::Direct,
            legs: vec![TradeRouteLegData {
                leg_index: 0,
                adapter: self.kind().as_str().to_string(),
                provider: self.kind().provider().to_string(),
                input_mint: if matches!(req.side, CanonicalTradeSide::Buy) {
                    SOL_MINT_STR.to_string()
                } else {
                    req.token_mint.clone()
                },
                output_mint: if matches!(req.side, CanonicalTradeSide::Buy) {
                    req.token_mint.clone()
                } else {
                    SOL_MINT_STR.to_string()
                },
                input_amount: input_amount.clone(),
                output_amount: output_amount.clone(),
                minimum_out: minimum_out.clone(),
                input_amount_ui: format_amount_ui(
                    &input_amount,
                    input_decimals_for_side(req.side, 6),
                ),
                expected_output_ui: format_amount_ui(
                    &output_amount,
                    output_decimals_for_side(req.side, 6),
                ),
                minimum_output_ui: format_amount_ui(
                    &minimum_out,
                    output_decimals_for_side(req.side, 6),
                ),
                input_decimals: input_decimals_for_side(req.side, 6),
                output_decimals: output_decimals_for_side(req.side, 6),
                quote_id: None,
                route_fingerprint: None,
                price: Some(quote.price.clone()),
                price_impact_bps: Some(quote.price_impact_bps as i32),
                status: None,
                signature: None,
            }],
            input_amount_ui: format_amount_ui(&input_amount, input_decimals_for_side(req.side, 6)),
            expected_output_ui: format_amount_ui(
                &output_amount,
                output_decimals_for_side(req.side, 6),
            ),
            minimum_output_ui: format_amount_ui(
                &minimum_out,
                output_decimals_for_side(req.side, 6),
            ),
            token_decimals: 6,
            quote_asset_decimals: 9,
            input_amount,
            output_amount: output_amount.clone(),
            minimum_out: minimum_out,
            valid_until: quote.valid_until,
            fee_breakdown: json!({"network": "0", "provider": "0", "platform": "0"}),
            execution_constraints,
            warnings: priority_fee_warnings_for_adapter(self.kind()),
            price: quote.price,
            price_impact_bps: quote.price_impact_bps as i32,
            provider_quote: Some(
                serde_json::to_value(pool_snapshot)
                    .map_err(|e| AppError::Internal(format!("Invalid pool snapshot: {e}")))?,
            ),
        })
    }

    async fn execute_swap(
        &self,
        user: &TradingUser,
        req: &CanonicalSwapRequest,
        pre_broadcast_observer: Option<&dyn TradePreBroadcastObserver>,
    ) -> Result<AdapterSwapResult, AdapterExecutionError> {
        let prepared = self.prepare_swap(user, req, pre_broadcast_observer).await?;
        self.submit_prepared_swap(prepared).await
    }

    async fn prepare_swap(
        &self,
        user: &TradingUser,
        req: &CanonicalSwapRequest,
        pre_broadcast_observer: Option<&dyn TradePreBroadcastObserver>,
    ) -> Result<PreparedAdapterSwap, AdapterExecutionError> {
        let server_wallet_id =
            user.server_wallet_id
                .as_ref()
                .ok_or_else(|| AdapterExecutionError {
                    error: AppError::Forbidden("Server wallet not configured".into()),
                    stage_latencies: SwapStageLatencies::default(),
                })?;
        let server_wallet_address =
            user.server_wallet_address
                .as_ref()
                .ok_or_else(|| AdapterExecutionError {
                    error: AppError::Forbidden("Server wallet address not configured".into()),
                    stage_latencies: SwapStageLatencies::default(),
                })?;

        let wallet_pubkey =
            Pubkey::from_str(server_wallet_address).map_err(|_| AdapterExecutionError {
                error: AppError::Internal("Invalid server wallet address".to_string()),
                stage_latencies: SwapStageLatencies::default(),
            })?;

        let amount_in: u64 = req.amount_in.parse().map_err(|_| AdapterExecutionError {
            error: AppError::BadRequest("Invalid amount_in format".into()),
            stage_latencies: SwapStageLatencies::default(),
        })?;
        let minimum_out: u64 = req.minimum_out.parse().map_err(|_| AdapterExecutionError {
            error: AppError::BadRequest("Invalid minimum_out format".into()),
            stage_latencies: SwapStageLatencies::default(),
        })?;
        let pool_snapshot = req
            .provider_quote
            .clone()
            .and_then(|value| serde_json::from_value::<ValidatedPoolSnapshot>(value).ok());
        let prepared_stm_cache = req
            .prepared_execution_cache
            .as_ref()
            .and_then(parse_prepared_stm_build_cache);
        let rail_selection = self.trading_service.stream_fun_submit_strategy().await;
        let prepared_blockhash_context = if let Some(cache) = prepared_stm_cache.as_ref() {
            TradingService::prepared_stm_blockhash_context(cache)
        } else {
            self.trading_service
                .stream_fun_latest_blockhash_context()
                .await
                .ok()
        };
        let fee_plan = self
            .trading_service
            .stream_fun_execution_fee_plan(req.priority_fee);

        let build_started_at = std::time::Instant::now();
        let (tx_base64, expected_output, price_impact_bps, price) = match req.side {
            CanonicalTradeSide::Buy => self
                .trading_service
                .build_buy_transaction_with_snapshot_and_cache(
                    &wallet_pubkey,
                    &BuyRequest {
                        token_mint: req.token_mint.clone(),
                        amount_sol: amount_in,
                        minimum_tokens_out: minimum_out,
                        priority_fee: Some(fee_plan.user_priority_fee_budget_micro_lamports),
                    },
                    pool_snapshot.as_ref(),
                    prepared_stm_cache.as_ref(),
                )
                .await
                .map_err(|error| AdapterExecutionError {
                    error: map_trading_error(error),
                    stage_latencies: SwapStageLatencies {
                        build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                        ..SwapStageLatencies::default()
                    },
                })?,
            CanonicalTradeSide::Sell => self
                .trading_service
                .build_sell_transaction_with_snapshot_and_cache(
                    &wallet_pubkey,
                    &SellRequest {
                        token_mint: req.token_mint.clone(),
                        amount_tokens: amount_in,
                        minimum_sol_out: minimum_out,
                        priority_fee: Some(fee_plan.user_priority_fee_budget_micro_lamports),
                    },
                    pool_snapshot.as_ref(),
                    prepared_stm_cache.as_ref(),
                )
                .await
                .map_err(|error| AdapterExecutionError {
                    error: map_trading_error(error),
                    stage_latencies: SwapStageLatencies {
                        build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                        ..SwapStageLatencies::default()
                    },
                })?,
        };
        let build_latency_ms = build_started_at.elapsed().as_millis() as u64;
        crate::metrics::trading_lifecycle_metrics()
            .record_submit_build_latency_ms(build_latency_ms);

        let use_mainnet = self.trading_service.stream_fun_use_mainnet();
        let sign_started_at = std::time::Instant::now();
        let sign_outcome = self
            .signer
            .as_ref()
            .ok_or_else(|| AdapterExecutionError {
                error: AppError::ServiceUnavailable("Signer unavailable".into()),
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_latency_ms),
                    ..SwapStageLatencies::default()
                },
            })?
            .sign_transaction(TransactionSignRequest {
                wallet_id: server_wallet_id,
                wallet_address: Some(server_wallet_address),
                transaction_base64: &tx_base64,
                use_mainnet,
                signer_mode: req.signer_mode,
                delegated_session_id: req.delegated_session_id.as_deref(),
            })
            .await
            .map_err(|error| AdapterExecutionError {
                error,
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_latency_ms),
                    sign_latency_ms: Some(sign_started_at.elapsed().as_millis() as u64),
                    ..SwapStageLatencies::default()
                },
            })?;
        let sign_latency_ms = sign_started_at.elapsed().as_millis() as u64;
        crate::metrics::trading_lifecycle_metrics().record_submit_sign_latency_ms(sign_latency_ms);

        let pre_broadcast_signature = match extract_signature_from_signed_transaction_base64(
            &sign_outcome.signed_transaction_base64,
        ) {
            Ok(signature) => {
                if let Some(observer) = pre_broadcast_observer {
                    observer
                        .observe_pre_broadcast(PreBroadcastTradeObservation {
                            signature: signature.clone(),
                            effective_signer_mode: sign_outcome.effective_signer_mode,
                            fallback_to_privy: sign_outcome.fallback_to_privy,
                            fallback_reason: sign_outcome.fallback_reason.clone(),
                        })
                        .await;
                }
                Some(signature)
            }
            Err(error) => {
                tracing::warn!(error = %error, adapter = %self.kind().as_str(), "Failed to extract signed transaction signature before broadcast");
                None
            }
        };

        Ok(PreparedAdapterSwap {
            signed_transaction_base64: sign_outcome.signed_transaction_base64,
            expected_signature: pre_broadcast_signature,
            amount_out: expected_output.to_string(),
            price: format!("{price:.10}"),
            price_impact_bps: price_impact_bps as i32,
            requested_rail: Some(rail_selection.requested_rail.clone()),
            rail_ordering: Some(BroadcastRailOrdering {
                requested_rail: Some(rail_selection.requested_rail.clone()),
                ordered_rails: rail_selection.rail_order.clone(),
                include_jito: rail_selection.include_jito,
            }),
            fee_policy_label: Some(fee_plan.policy_label),
            compute_priority_fee_micro_lamports: Some(fee_plan.compute_unit_price_micro_lamports),
            jito_tip_lamports: Some(fee_plan.jito_tip_lamports),
            last_valid_block_height: prepared_blockhash_context
                .map(|context| context.last_valid_block_height),
            blockhash_fetched_at_ms: prepared_blockhash_context
                .map(|context| context.fetched_at_ms),
            effective_signer_mode: sign_outcome.effective_signer_mode,
            fallback_to_privy: sign_outcome.fallback_to_privy,
            fallback_reason: sign_outcome.fallback_reason,
            stage_latencies: SwapStageLatencies {
                build_latency_ms: Some(build_latency_ms),
                sign_latency_ms: Some(sign_latency_ms),
                submit_latency_ms: None,
            },
        })
    }

    async fn submit_prepared_swap(
        &self,
        prepared: PreparedAdapterSwap,
    ) -> Result<AdapterSwapResult, AdapterExecutionError> {
        let submit_started_at = std::time::Instant::now();
        let broadcast = self
            .trading_service
            .broadcast_signed_transaction_for_cluster_with_rail_ordering(
                &prepared.signed_transaction_base64,
                self.trading_service.stream_fun_use_mainnet(),
                prepared.rail_ordering.clone(),
            )
            .await
            .map_err(|error| AdapterExecutionError {
                error: AppError::Internal(format!("Transaction send failed: {error}")),
                stage_latencies: SwapStageLatencies {
                    submit_latency_ms: Some(submit_started_at.elapsed().as_millis() as u64),
                    ..prepared.stage_latencies.clone()
                },
            })?;
        let submit_latency_ms = submit_started_at.elapsed().as_millis() as u64;
        crate::metrics::trading_lifecycle_metrics().record_submit_rpc_latency_ms(submit_latency_ms);
        if let Some(expected_signature) = prepared.expected_signature.as_deref() {
            if expected_signature != broadcast.signature {
                tracing::warn!(
                    adapter = %self.kind().as_str(),
                    expected_signature = %expected_signature,
                    returned_signature = %broadcast.signature,
                    accepted_rail = %broadcast.accepted_rail,
                    "Signed transaction signature differed from broadcast response"
                );
            }
        }

        Ok(adapter_swap_result_from_broadcast(
            prepared,
            broadcast,
            submit_latency_ms,
        ))
    }
}

pub struct JupiterAdapter {
    client: Client,
    trading_service: Arc<TradingService>,
    signer: Option<Arc<dyn ServerWalletSigner>>,
    base_url: String,
    api_key: Option<String>,
}

impl JupiterAdapter {
    pub fn new(
        trading_service: Arc<TradingService>,
        signer: Option<Arc<dyn ServerWalletSigner>>,
    ) -> Self {
        let api_key = std::env::var("JUPITER_API_KEY")
            .ok()
            .filter(|value| !value.is_empty());
        let default_base_url = if api_key.is_some() {
            "https://api.jup.ag/swap/v1"
        } else {
            "https://lite-api.jup.ag/swap/v1"
        };
        let base_url =
            std::env::var("JUPITER_API_BASE_URL").unwrap_or_else(|_| default_base_url.to_string());

        Self {
            client: Client::builder()
                .timeout(std::time::Duration::from_secs(8))
                .build()
                .unwrap_or_else(|_| Client::new()),
            trading_service,
            signer,
            base_url,
            api_key,
        }
    }

    fn endpoint(&self, suffix: &str) -> String {
        format!("{}/{}", self.base_url.trim_end_matches('/'), suffix)
    }

    fn ensure_supported_cluster(&self) -> Result<(), AppError> {
        Ok(())
    }

    fn input_output_mints(side: CanonicalTradeSide, token_mint: &str) -> (String, String) {
        let sol_mint = token_trading::QUOTE_MINT.to_string();
        match side {
            CanonicalTradeSide::Buy => (sol_mint, token_mint.to_string()),
            CanonicalTradeSide::Sell => (token_mint.to_string(), sol_mint),
        }
    }

    async fn fetch_quote_json(
        &self,
        token_mint: &str,
        side: CanonicalTradeSide,
        amount_in: &str,
        slippage_bps: u32,
    ) -> Result<Value, AppError> {
        let (input_mint, output_mint) = Self::input_output_mints(side, token_mint);

        let quote_url = self.endpoint("quote");
        let mut request = self.client.get(quote_url).query(&[
            ("inputMint", input_mint.to_string()),
            ("outputMint", output_mint),
            ("amount", amount_in.to_string()),
            ("slippageBps", slippage_bps.to_string()),
            ("swapMode", "ExactIn".to_string()),
        ]);
        if let Some(api_key) = self.api_key.as_ref() {
            request = request.header("x-api-key", api_key);
        }
        let response = request
            .send()
            .await
            .map_err(|e| AppError::ServiceUnavailable(format!("Jupiter quote unavailable: {e}")))?;

        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            return Err(map_upstream_http_error(status, &body, "Jupiter", "quote"));
        }

        response
            .json::<Value>()
            .await
            .map_err(|e| AppError::Internal(format!("Failed to parse Jupiter quote: {e}")))
    }

    fn parse_quote(
        &self,
        req: &CanonicalQuoteRequest,
        token_decimals: u8,
        quote_json: &Value,
    ) -> Result<CanonicalQuoteResponse, AppError> {
        let output_amount = quote_json
            .get("outAmount")
            .and_then(Value::as_str)
            .ok_or_else(|| AppError::Internal("Jupiter quote missing outAmount".into()))?
            .to_string();

        let minimum_out = quote_json
            .get("otherAmountThreshold")
            .and_then(Value::as_str)
            .unwrap_or(&output_amount)
            .to_string();

        let price_impact_pct = quote_json
            .get("priceImpactPct")
            .and_then(Value::as_str)
            .unwrap_or("0");
        let price_impact_bps = (price_impact_pct.parse::<f64>().unwrap_or(0.0) * 10000.0) as i32;

        let input = req.amount_in.parse::<f64>().unwrap_or(0.0);
        let output = output_amount.parse::<f64>().unwrap_or(0.0);
        let derived_price = if output > 0.0 {
            format!("{:.12}", input / output)
        } else {
            "0".to_string()
        };

        let valid_until = Utc::now().timestamp_millis() + 20_000;
        let fingerprint = compute_jupiter_route_fingerprint(req, quote_json);
        let (input_mint, output_mint) = Self::input_output_mints(req.side, &req.token_mint);
        let execution_constraints = enrich_execution_constraints(
            TradeAdapterKind::Jupiter,
            json!({
                "slippage_bps": req.slippage_bps,
                "deadline_ms": valid_until,
                "expected_out": output_amount,
            }),
            req.slippage_bps,
            None,
        );

        Ok(CanonicalQuoteResponse {
            quote_id: Uuid::new_v4().to_string(),
            route_fingerprint: fingerprint,
            adapter: TradeAdapterKind::Jupiter.as_str().to_string(),
            provider: TradeAdapterKind::Jupiter.provider().to_string(),
            token_mint: req.token_mint.clone(),
            input_mint: input_mint.clone(),
            output_mint: output_mint.clone(),
            input_decimals: input_decimals_for_side(req.side, token_decimals),
            output_decimals: output_decimals_for_side(req.side, token_decimals),
            route_type: TradeRouteType::Direct,
            execution_strategy: TradeExecutionStrategy::Direct,
            legs: vec![TradeRouteLegData {
                leg_index: 0,
                adapter: TradeAdapterKind::Jupiter.as_str().to_string(),
                provider: TradeAdapterKind::Jupiter.provider().to_string(),
                input_mint,
                output_mint,
                input_amount: req.amount_in.clone(),
                output_amount: output_amount.clone(),
                minimum_out: minimum_out.clone(),
                input_amount_ui: format_amount_ui(
                    &req.amount_in,
                    input_decimals_for_side(req.side, token_decimals),
                ),
                expected_output_ui: format_amount_ui(
                    &output_amount,
                    output_decimals_for_side(req.side, token_decimals),
                ),
                minimum_output_ui: format_amount_ui(
                    &minimum_out,
                    output_decimals_for_side(req.side, token_decimals),
                ),
                input_decimals: input_decimals_for_side(req.side, token_decimals),
                output_decimals: output_decimals_for_side(req.side, token_decimals),
                quote_id: None,
                route_fingerprint: None,
                price: Some(derived_price.clone()),
                price_impact_bps: Some(price_impact_bps),
                status: None,
                signature: None,
            }],
            input_amount: req.amount_in.clone(),
            output_amount: output_amount.clone(),
            minimum_out: minimum_out.clone(),
            input_amount_ui: format_amount_ui(
                &req.amount_in,
                input_decimals_for_side(req.side, token_decimals),
            ),
            expected_output_ui: format_amount_ui(
                &output_amount,
                output_decimals_for_side(req.side, token_decimals),
            ),
            minimum_output_ui: format_amount_ui(
                &minimum_out,
                output_decimals_for_side(req.side, token_decimals),
            ),
            token_decimals,
            quote_asset_decimals: 9,
            valid_until,
            fee_breakdown: json!({"network": "0", "provider": "0", "platform": "0"}),
            execution_constraints,
            warnings: priority_fee_warnings_for_adapter(TradeAdapterKind::Jupiter),
            price: derived_price,
            price_impact_bps,
            provider_quote: Some(quote_json.clone()),
        })
    }

    async fn build_swap_transaction(
        &self,
        quote_json: &Value,
        server_wallet_address: &str,
        as_legacy_transaction: bool,
    ) -> Result<String, AppError> {
        let swap_url = self.endpoint("swap");
        let mut request = self.client.post(swap_url).json(&json!({
            "quoteResponse": quote_json,
            "userPublicKey": server_wallet_address,
            "wrapAndUnwrapSol": true,
            "dynamicComputeUnitLimit": true,
            "asLegacyTransaction": as_legacy_transaction,
        }));
        if let Some(api_key) = self.api_key.as_ref() {
            request = request.header("x-api-key", api_key);
        }
        let swap_response = request
            .send()
            .await
            .map_err(|e| AppError::ServiceUnavailable(format!("Jupiter swap unavailable: {e}")))?;

        if !swap_response.status().is_success() {
            let status = swap_response.status();
            let body = swap_response.text().await.unwrap_or_default();
            return Err(map_upstream_http_error(status, &body, "Jupiter", "swap"));
        }

        let swap_json = swap_response.json::<Value>().await.map_err(|e| {
            AppError::Internal(format!("Failed to parse Jupiter swap response: {e}"))
        })?;

        swap_json
            .get("swapTransaction")
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .ok_or_else(|| {
                AppError::Internal("Jupiter swap response missing swapTransaction".into())
            })
    }

    fn is_missing_lookup_table_error(message: &str) -> bool {
        let message = message.to_ascii_lowercase();
        message.contains("address table account that doesn't exist")
            || message.contains("address lookup table account")
    }
}

fn map_upstream_http_error(
    status: StatusCode,
    body: &str,
    service: &str,
    operation: &str,
) -> AppError {
    let detail = upstream_error_detail(body).unwrap_or_else(|| format!("HTTP {}", status.as_u16()));

    match status {
        StatusCode::TOO_MANY_REQUESTS => {
            AppError::TooManyRequests(format!("{service} {operation} rate limited: {detail}"))
        }
        StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY => {
            AppError::BadRequest(format!("{service} {operation} rejected request: {detail}"))
        }
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
            AppError::ServiceUnavailable(format!("{service} {operation} unavailable: {detail}"))
        }
        _ if status.is_client_error() => {
            AppError::BadRequest(format!("{service} {operation} rejected request: {detail}"))
        }
        _ => AppError::ServiceUnavailable(format!(
            "{service} {operation} failed with status {}: {detail}",
            status
        )),
    }
}

fn upstream_error_detail(body: &str) -> Option<String> {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return None;
    }

    let parsed = serde_json::from_str::<Value>(trimmed).ok();
    let message = parsed
        .as_ref()
        .and_then(|value| {
            value
                .get("error")
                .or_else(|| value.get("message"))
                .or_else(|| value.get("detail"))
        })
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned);
    let code = parsed
        .as_ref()
        .and_then(|value| value.get("errorCode").or_else(|| value.get("code")))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned);

    let detail = match (message, code) {
        (Some(message), Some(code)) if !message.contains(&code) => {
            format!("{message} ({code})")
        }
        (Some(message), _) => message,
        (None, Some(code)) => code,
        (None, None) => trimmed.to_string(),
    };

    Some(if detail.len() > 240 {
        format!("{}...", &detail[..240])
    } else {
        detail
    })
}

fn compute_jupiter_route_fingerprint(req: &CanonicalQuoteRequest, quote_json: &Value) -> String {
    let mut hasher = Sha256::new();
    hasher.update("jupiter");
    hasher.update(":");
    hasher.update(&req.token_mint);
    hasher.update(":");
    hasher.update(req.side.as_str());
    hasher.update(":");
    hasher.update(&req.amount_in);
    hasher.update(":");

    if let Some(input_mint) = quote_json.get("inputMint").and_then(Value::as_str) {
        hasher.update(input_mint);
    }
    hasher.update(":");
    if let Some(output_mint) = quote_json.get("outputMint").and_then(Value::as_str) {
        hasher.update(output_mint);
    }
    hasher.update(":");
    if let Some(swap_mode) = quote_json.get("swapMode").and_then(Value::as_str) {
        hasher.update(swap_mode);
    }
    hasher.update(":");
    if let Some(router) = quote_json.get("router").and_then(Value::as_str) {
        hasher.update(router);
    }
    hasher.update(":");
    if let Some(mode) = quote_json.get("mode").and_then(Value::as_str) {
        hasher.update(mode);
    }
    hasher.update(":");
    if let Some(route_plan) = quote_json.get("routePlan") {
        hash_stable_jupiter_route_plan(&mut hasher, route_plan);
    }

    format!("{:x}", hasher.finalize())
}

fn hash_stable_jupiter_route_plan(hasher: &mut Sha256, route_plan: &Value) {
    let Some(legs) = route_plan.as_array() else {
        hasher.update(route_plan.to_string());
        return;
    };

    for leg in legs {
        let swap_info = leg.get("swapInfo").unwrap_or(leg);
        for key in ["ammKey", "label", "inputMint", "outputMint", "feeMint"] {
            if let Some(value) = swap_info.get(key).and_then(Value::as_str) {
                hasher.update(key);
                hasher.update(":");
                hasher.update(value);
                hasher.update(":");
            }
        }
        for key in ["percent", "bps"] {
            if let Some(value) = leg.get(key) {
                hasher.update(key);
                hasher.update(":");
                hasher.update(value.to_string());
                hasher.update(":");
            }
        }
        hasher.update("|");
    }
}

fn strict_provider_quote_validation_supported(adapter_kind: TradeAdapterKind) -> bool {
    matches!(
        adapter_kind,
        TradeAdapterKind::Jupiter | TradeAdapterKind::JupiterUltra | TradeAdapterKind::PumpStm
    )
}

fn classify_jupiter_execute_failure(message: &str) -> AppError {
    let normalized = message.trim().to_ascii_lowercase();

    if normalized.contains("slippage tolerance exceeded")
        || normalized.contains("slippage exceeded")
    {
        return AppError::BadRequest(message.to_string());
    }

    if normalized.contains("quote expired")
        || normalized.contains("order expired")
        || normalized.contains("request expired")
    {
        return AppError::QuoteExpired;
    }

    AppError::ServiceUnavailable(message.to_string())
}

#[async_trait::async_trait]
impl TradeExecutionAdapter for JupiterAdapter {
    fn kind(&self) -> TradeAdapterKind {
        TradeAdapterKind::Jupiter
    }

    async fn quote(
        &self,
        _user: Option<&TradingUser>,
        req: &CanonicalQuoteRequest,
    ) -> Result<CanonicalQuoteResponse, AppError> {
        self.ensure_supported_cluster()?;
        let token_decimals = token_decimals_from_policy(None);
        let quote_json = self
            .fetch_quote_json(&req.token_mint, req.side, &req.amount_in, req.slippage_bps)
            .await?;
        self.parse_quote(req, token_decimals, &quote_json)
    }

    async fn execute_swap(
        &self,
        user: &TradingUser,
        req: &CanonicalSwapRequest,
        pre_broadcast_observer: Option<&dyn TradePreBroadcastObserver>,
    ) -> Result<AdapterSwapResult, AdapterExecutionError> {
        self.ensure_supported_cluster()
            .map_err(|error| AdapterExecutionError {
                error,
                stage_latencies: SwapStageLatencies::default(),
            })?;
        let server_wallet_id =
            user.server_wallet_id
                .as_ref()
                .ok_or_else(|| AdapterExecutionError {
                    error: AppError::Forbidden("Server wallet not configured".into()),
                    stage_latencies: SwapStageLatencies::default(),
                })?;
        let server_wallet_address =
            user.server_wallet_address
                .as_ref()
                .ok_or_else(|| AdapterExecutionError {
                    error: AppError::Forbidden("Server wallet address not configured".into()),
                    stage_latencies: SwapStageLatencies::default(),
                })?;

        let build_started_at = std::time::Instant::now();
        let quote_json = if !req.allow_server_reroute {
            req.provider_quote
                .clone()
                .ok_or_else(|| AdapterExecutionError {
                    error: AppError::BadRequest(
                        "strict Jupiter swap requires a stored provider quote".into(),
                    ),
                    stage_latencies: SwapStageLatencies::default(),
                })?
        } else {
            self.fetch_quote_json(
                &req.token_mint,
                req.side,
                &req.amount_in,
                effective_slippage_bps(req.slippage_bps),
            )
            .await
            .map_err(|error| AdapterExecutionError {
                error,
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                    ..SwapStageLatencies::default()
                },
            })?
        };

        let out_amount = quote_json
            .get("outAmount")
            .and_then(Value::as_str)
            .ok_or_else(|| AdapterExecutionError {
                error: AppError::Internal("Jupiter quote missing outAmount".into()),
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                    ..SwapStageLatencies::default()
                },
            })?
            .to_string();

        let min_out_requested = req.minimum_out.parse::<u64>().unwrap_or_default();
        let out_amount_num = out_amount.parse::<u64>().unwrap_or_default();
        if out_amount_num < min_out_requested {
            return Err(AdapterExecutionError {
                error: AppError::BadRequest(format!(
                    "Slippage exceeded: expected >= {}, got {}",
                    min_out_requested, out_amount_num
                )),
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                    ..SwapStageLatencies::default()
                },
            });
        }

        let unsigned_tx = self
            .build_swap_transaction(&quote_json, server_wallet_address, false)
            .await
            .map_err(|error| AdapterExecutionError {
                error,
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                    ..SwapStageLatencies::default()
                },
            })?;
        let mut build_latency_ms = build_started_at.elapsed().as_millis() as u64;
        crate::metrics::trading_lifecycle_metrics()
            .record_submit_build_latency_ms(build_latency_ms);

        let use_mainnet = true;
        let sign_started_at = std::time::Instant::now();
        let sign_outcome = self
            .signer
            .as_ref()
            .ok_or_else(|| AdapterExecutionError {
                error: AppError::ServiceUnavailable("Signer unavailable".into()),
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_latency_ms),
                    ..SwapStageLatencies::default()
                },
            })?
            .sign_transaction(TransactionSignRequest {
                wallet_id: server_wallet_id,
                wallet_address: Some(server_wallet_address),
                transaction_base64: &unsigned_tx,
                use_mainnet,
                signer_mode: req.signer_mode,
                delegated_session_id: req.delegated_session_id.as_deref(),
            })
            .await
            .map_err(|error| AdapterExecutionError {
                error,
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_latency_ms),
                    sign_latency_ms: Some(sign_started_at.elapsed().as_millis() as u64),
                    ..SwapStageLatencies::default()
                },
            })?;
        let mut sign_latency_ms = sign_started_at.elapsed().as_millis() as u64;
        crate::metrics::trading_lifecycle_metrics().record_submit_sign_latency_ms(sign_latency_ms);

        if req.retry_attempt > 0 {
            let simulation_started_at = std::time::Instant::now();
            self.trading_service
                .simulate_signed_transaction_for_cluster(
                    &sign_outcome.signed_transaction_base64,
                    true,
                )
                .await
                .map_err(|error| AdapterExecutionError {
                    error: map_trading_error(error),
                    stage_latencies: SwapStageLatencies {
                        build_latency_ms: Some(build_latency_ms),
                        sign_latency_ms: Some(sign_latency_ms),
                        submit_latency_ms: Some(simulation_started_at.elapsed().as_millis() as u64),
                    },
                })?;
            crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
                "v2",
                "retry_simulation_completed",
                simulation_started_at.elapsed().as_millis() as u64,
            );
        }

        let pre_broadcast_signature = match extract_signature_from_signed_transaction_base64(
            &sign_outcome.signed_transaction_base64,
        ) {
            Ok(signature) => {
                if let Some(observer) = pre_broadcast_observer {
                    observer
                        .observe_pre_broadcast(PreBroadcastTradeObservation {
                            signature: signature.clone(),
                            effective_signer_mode: sign_outcome.effective_signer_mode,
                            fallback_to_privy: sign_outcome.fallback_to_privy,
                            fallback_reason: sign_outcome.fallback_reason.clone(),
                        })
                        .await;
                }
                Some(signature)
            }
            Err(error) => {
                tracing::warn!(error = %error, adapter = %self.kind().as_str(), "Failed to extract signed transaction signature before broadcast");
                None
            }
        };

        let submit_started_at = std::time::Instant::now();
        let primary_submit = self
            .trading_service
            .send_signed_transaction_for_cluster(&sign_outcome.signed_transaction_base64, true)
            .await;
        let mut submit_latency_ms = submit_started_at.elapsed().as_millis() as u64;
        let signature = match primary_submit {
            Ok(signature) => signature,
            Err(error) if Self::is_missing_lookup_table_error(&error.to_string()) => {
                tracing::warn!(
                    token_mint = %req.token_mint,
                    error = %error,
                    "Jupiter versioned swap hit missing lookup table account; retrying with legacy transaction"
                );
                let legacy_build_started_at = std::time::Instant::now();
                let legacy_unsigned_tx = self
                    .build_swap_transaction(&quote_json, server_wallet_address, true)
                    .await
                    .map_err(|legacy_error| AdapterExecutionError {
                        error: legacy_error,
                        stage_latencies: SwapStageLatencies {
                            build_latency_ms: Some(build_latency_ms.saturating_add(
                                legacy_build_started_at.elapsed().as_millis() as u64,
                            )),
                            sign_latency_ms: Some(sign_latency_ms),
                            submit_latency_ms: Some(submit_latency_ms),
                        },
                    })?;
                build_latency_ms = build_latency_ms
                    .saturating_add(legacy_build_started_at.elapsed().as_millis() as u64);

                let legacy_sign_started_at = std::time::Instant::now();
                let legacy_sign_outcome = self
                    .signer
                    .as_ref()
                    .ok_or_else(|| AdapterExecutionError {
                        error: AppError::ServiceUnavailable("Signer unavailable".into()),
                        stage_latencies: SwapStageLatencies {
                            build_latency_ms: Some(build_latency_ms),
                            sign_latency_ms: Some(sign_latency_ms),
                            submit_latency_ms: Some(submit_latency_ms),
                        },
                    })?
                    .sign_transaction(TransactionSignRequest {
                        wallet_id: server_wallet_id,
                        wallet_address: Some(server_wallet_address),
                        transaction_base64: &legacy_unsigned_tx,
                        use_mainnet,
                        signer_mode: req.signer_mode,
                        delegated_session_id: req.delegated_session_id.as_deref(),
                    })
                    .await
                    .map_err(|legacy_error| AdapterExecutionError {
                        error: legacy_error,
                        stage_latencies: SwapStageLatencies {
                            build_latency_ms: Some(build_latency_ms),
                            sign_latency_ms: Some(sign_latency_ms.saturating_add(
                                legacy_sign_started_at.elapsed().as_millis() as u64,
                            )),
                            submit_latency_ms: Some(submit_latency_ms),
                        },
                    })?;
                sign_latency_ms = sign_latency_ms
                    .saturating_add(legacy_sign_started_at.elapsed().as_millis() as u64);

                let legacy_pre_broadcast_signature =
                    match extract_signature_from_signed_transaction_base64(
                        &legacy_sign_outcome.signed_transaction_base64,
                    ) {
                        Ok(signature) => {
                            if let Some(observer) = pre_broadcast_observer {
                                observer
                                    .observe_pre_broadcast(PreBroadcastTradeObservation {
                                        signature: signature.clone(),
                                        effective_signer_mode: legacy_sign_outcome
                                            .effective_signer_mode,
                                        fallback_to_privy: legacy_sign_outcome.fallback_to_privy,
                                        fallback_reason: legacy_sign_outcome
                                            .fallback_reason
                                            .clone(),
                                    })
                                    .await;
                            }
                            Some(signature)
                        }
                        Err(error) => {
                            tracing::warn!(error = %error, adapter = %self.kind().as_str(), "Failed to extract legacy signed transaction signature before broadcast");
                            None
                        }
                    };

                let legacy_submit_started_at = std::time::Instant::now();
                let legacy_signature = self
                    .trading_service
                    .send_signed_transaction_for_cluster(
                        &legacy_sign_outcome.signed_transaction_base64,
                        true,
                    )
                    .await
                    .map_err(|legacy_error| AdapterExecutionError {
                        error: AppError::Internal(format!(
                            "Transaction send failed after legacy Jupiter fallback: {legacy_error}"
                        )),
                        stage_latencies: SwapStageLatencies {
                            build_latency_ms: Some(build_latency_ms),
                            sign_latency_ms: Some(sign_latency_ms),
                            submit_latency_ms: Some(submit_latency_ms.saturating_add(
                                legacy_submit_started_at.elapsed().as_millis() as u64,
                            )),
                        },
                    })?;
                if let Some(expected_signature) = legacy_pre_broadcast_signature.as_deref() {
                    if expected_signature != legacy_signature {
                        tracing::warn!(
                            adapter = %self.kind().as_str(),
                            expected_signature = %expected_signature,
                            returned_signature = %legacy_signature,
                            "Signed legacy transaction signature differed from broadcast response"
                        );
                    }
                }
                submit_latency_ms = submit_latency_ms
                    .saturating_add(legacy_submit_started_at.elapsed().as_millis() as u64);
                legacy_signature
            }
            Err(error) => {
                return Err(AdapterExecutionError {
                    error: AppError::Internal(format!("Transaction send failed: {error}")),
                    stage_latencies: SwapStageLatencies {
                        build_latency_ms: Some(build_latency_ms),
                        sign_latency_ms: Some(sign_latency_ms),
                        submit_latency_ms: Some(submit_latency_ms),
                    },
                });
            }
        };
        crate::metrics::trading_lifecycle_metrics().record_submit_rpc_latency_ms(submit_latency_ms);
        if let Some(expected_signature) = pre_broadcast_signature.as_deref() {
            if expected_signature != signature {
                tracing::warn!(
                    adapter = %self.kind().as_str(),
                    expected_signature = %expected_signature,
                    returned_signature = %signature,
                    "Signed transaction signature differed from broadcast response"
                );
            }
        }

        let price_impact_pct = quote_json
            .get("priceImpactPct")
            .and_then(Value::as_str)
            .unwrap_or("0");
        let price_impact_bps = (price_impact_pct.parse::<f64>().unwrap_or(0.0) * 10000.0) as i32;

        let in_num = req.amount_in.parse::<f64>().unwrap_or(0.0);
        let out_num = out_amount.parse::<f64>().unwrap_or(0.0);
        let price = if out_num > 0.0 {
            format!("{:.12}", in_num / out_num)
        } else {
            "0".to_string()
        };

        Ok(AdapterSwapResult {
            signature,
            amount_out: out_amount,
            price,
            price_impact_bps,
            requested_rail: None,
            accepted_rail: None,
            fee_policy_label: None,
            compute_priority_fee_micro_lamports: None,
            jito_tip_lamports: None,
            optimistic_state: None,
            jito_bundle_id: None,
            jito_accepted_at_ms: None,
            jito_retry_count: 0,
            jito_retry_reasons: Vec::new(),
            effective_signer_mode: Some(sign_outcome.effective_signer_mode),
            fallback_to_privy: Some(sign_outcome.fallback_to_privy),
            fallback_reason: sign_outcome.fallback_reason,
            jupiter_execute_attempt_count: None,
            jupiter_execute_final_outcome: None,
            writable_account_set_hash: None,
            stage_latencies: SwapStageLatencies {
                build_latency_ms: Some(build_latency_ms),
                sign_latency_ms: Some(sign_latency_ms),
                submit_latency_ms: Some(submit_latency_ms),
            },
        })
    }
}

pub struct JupiterUltraAdapter {
    client: Client,
    signer: Option<Arc<dyn ServerWalletSigner>>,
    base_url: String,
    api_key: Option<String>,
}

impl JupiterUltraAdapter {
    pub fn new(signer: Option<Arc<dyn ServerWalletSigner>>) -> Self {
        let api_key = std::env::var("JUPITER_API_KEY")
            .ok()
            .filter(|value| !value.is_empty());
        Self {
            client: Client::builder()
                .timeout(std::time::Duration::from_secs(8))
                .build()
                .unwrap_or_else(|_| Client::new()),
            signer,
            base_url: std::env::var("JUPITER_ULTRA_API_BASE_URL")
                .unwrap_or_else(|_| "https://api.jup.ag/swap/v2".to_string()),
            api_key,
        }
    }

    fn endpoint(&self, suffix: &str) -> String {
        format!("{}/{}", self.base_url.trim_end_matches('/'), suffix)
    }

    fn ensure_supported_cluster(&self) -> Result<(), AppError> {
        Ok(())
    }

    async fn fetch_order_json(
        &self,
        token_mint: &str,
        side: CanonicalTradeSide,
        amount_in: &str,
        taker: Option<&str>,
        slippage_bps: Option<u32>,
    ) -> Result<Value, AppError> {
        let (input_mint, output_mint) = JupiterAdapter::input_output_mints(side, token_mint);
        let mut params = vec![
            ("inputMint".to_string(), input_mint),
            ("outputMint".to_string(), output_mint),
            ("amount".to_string(), amount_in.to_string()),
        ];
        if let Some(taker) = taker {
            params.push(("taker".to_string(), taker.to_string()));
        }
        if let Some(slippage_bps) = slippage_bps.filter(|value| *value > 0) {
            params.push(("slippageBps".to_string(), slippage_bps.to_string()));
        }
        let mut request = self.client.get(self.endpoint("order")).query(&params);
        if let Some(api_key) = self.api_key.as_ref() {
            request = request.header("x-api-key", api_key);
        }
        let response = request.send().await.map_err(|e| {
            AppError::ServiceUnavailable(format!("Jupiter Ultra order unavailable: {e}"))
        })?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            return Err(map_upstream_http_error(
                status,
                &body,
                "Jupiter Ultra",
                "order",
            ));
        }
        response
            .json::<Value>()
            .await
            .map_err(|e| AppError::Internal(format!("Failed to parse Jupiter Ultra order: {e}")))
    }

    async fn execute_order_once(
        &self,
        signed_transaction: &str,
        request_id: &str,
    ) -> Result<Value, AppError> {
        let mut request = self.client.post(self.endpoint("execute")).json(&json!({
            "signedTransaction": signed_transaction,
            "requestId": request_id,
        }));
        if let Some(api_key) = self.api_key.as_ref() {
            request = request.header("x-api-key", api_key);
        }
        let response = request.send().await.map_err(|e| {
            AppError::ServiceUnavailable(format!("Jupiter Ultra execute unavailable: {e}"))
        })?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            return Err(map_upstream_http_error(
                status,
                &body,
                "Jupiter Ultra",
                "execute",
            ));
        }
        response
            .json::<Value>()
            .await
            .map_err(|e| AppError::Internal(format!("Failed to parse Jupiter Ultra execute: {e}")))
    }

    async fn execute_order_with_retry(
        &self,
        signed_transaction: &str,
        request_id: &str,
    ) -> Result<(Value, u32, String), AppError> {
        let max_attempts = jupiter_execute_max_attempts();
        let ambiguous_timeout = Duration::from_millis(jupiter_execute_ambiguous_timeout_ms());
        let started_at = Instant::now();
        let mut attempt = 0_u32;

        loop {
            attempt = attempt.saturating_add(1);
            match self
                .execute_order_once(signed_transaction, request_id)
                .await
            {
                Ok(execute_json) => {
                    let status = execute_json
                        .get("status")
                        .and_then(Value::as_str)
                        .unwrap_or("failed")
                        .to_string();
                    if status.eq_ignore_ascii_case("success") {
                        return Ok((execute_json, attempt, "success".to_string()));
                    }

                    let error_message = execute_json
                        .get("error")
                        .and_then(Value::as_str)
                        .unwrap_or("Jupiter Ultra execution failed");
                    let classified_error = classify_jupiter_execute_failure(error_message);
                    let should_retry = attempt < max_attempts
                        && started_at.elapsed() < ambiguous_timeout
                        && (is_jupiter_execute_ambiguous_status(&status)
                            || is_jupiter_execute_retryable_error(&classified_error));
                    if should_retry {
                        tokio::time::sleep(Duration::from_millis(
                            jupiter_execute_retry_backoff_ms(attempt),
                        ))
                        .await;
                        continue;
                    }

                    return Ok((execute_json, attempt, status.to_ascii_lowercase()));
                }
                Err(error) => {
                    let should_retry = attempt < max_attempts
                        && started_at.elapsed() < ambiguous_timeout
                        && is_jupiter_execute_retryable_error(&error);
                    if should_retry {
                        tokio::time::sleep(Duration::from_millis(
                            jupiter_execute_retry_backoff_ms(attempt),
                        ))
                        .await;
                        continue;
                    }
                    return Err(error);
                }
            }
        }
    }

    fn parse_out_amount(order_json: &Value) -> Result<String, AppError> {
        order_json
            .get("outAmount")
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .ok_or_else(|| AppError::Internal("Jupiter Ultra order missing outAmount".into()))
    }

    fn parse_minimum_out(order_json: &Value, slippage_bps: u32) -> Result<String, AppError> {
        if let Some(value) = order_json
            .get("otherAmountThreshold")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
        {
            return Ok(value.to_string());
        }

        let output_amount = Self::parse_out_amount(order_json)?;
        calculate_minimum_out(&output_amount, slippage_bps)
    }

    #[cfg(test)]
    fn build_order_params_for_test(
        token_mint: &str,
        side: CanonicalTradeSide,
        amount_in: &str,
        taker: Option<&str>,
        slippage_bps: Option<u32>,
        slippage_explicit: bool,
    ) -> Vec<(String, String)> {
        let (input_mint, output_mint) = JupiterAdapter::input_output_mints(side, token_mint);
        let mut params = vec![
            ("inputMint".to_string(), input_mint),
            ("outputMint".to_string(), output_mint),
            ("amount".to_string(), amount_in.to_string()),
        ];
        if let Some(taker) = taker {
            params.push(("taker".to_string(), taker.to_string()));
        }
        if let Some(slippage_bps) = slippage_bps
            .filter(|value| *value > 0)
            .filter(|_| slippage_explicit || jupiter_managed_manual_mode_forced())
        {
            params.push(("slippageBps".to_string(), slippage_bps.to_string()));
        }
        params
    }
}

fn jupiter_managed_manual_mode_forced() -> bool {
    std::env::var("TRADING_JUPITER_MANAGED_FORCE_MANUAL_MODE")
        .ok()
        .map(|value| value.eq_ignore_ascii_case("true") || value == "1")
        .unwrap_or(false)
}

fn jupiter_managed_order_slippage_bps(slippage_bps: u32, slippage_explicit: bool) -> Option<u32> {
    if jupiter_managed_manual_mode_forced() || slippage_explicit {
        Some(slippage_bps)
    } else {
        None
    }
}

fn jupiter_execute_max_attempts() -> u32 {
    std::env::var("TRADING_JUPITER_EXECUTE_MAX_ATTEMPTS")
        .ok()
        .and_then(|raw| raw.parse::<u32>().ok())
        .unwrap_or(3)
        .max(1)
}

fn jupiter_execute_retry_backoff_ms(attempt: u32) -> u64 {
    match attempt {
        1 => std::env::var("TRADING_JUPITER_EXECUTE_RETRY_DELAY_MS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(100),
        _ => std::env::var("TRADING_JUPITER_EXECUTE_RETRY_DELAY_MS_2")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(250),
    }
    .max(25)
}

fn jupiter_execute_ambiguous_timeout_ms() -> u64 {
    std::env::var("TRADING_JUPITER_EXECUTE_AMBIGUOUS_TIMEOUT_MS")
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .unwrap_or(2_000)
        .max(100)
}

fn is_jupiter_execute_retryable_error(error: &AppError) -> bool {
    matches!(
        error,
        AppError::ServiceUnavailable(_) | AppError::TooManyRequests(_)
    )
}

fn is_jupiter_execute_ambiguous_status(status: &str) -> bool {
    matches!(
        status.trim().to_ascii_lowercase().as_str(),
        "submitted" | "pending" | "processing" | "queued" | "received"
    )
}

fn writable_account_set_hash_from_signed_transaction_base64(
    signed_transaction_base64: &str,
) -> Option<String> {
    fn hash_writable_accounts(
        hasher: &mut Sha256,
        accounts: &[Pubkey],
        required_signers: usize,
        readonly_signed: usize,
        readonly_unsigned: usize,
    ) {
        let writable_signed_end = required_signers.saturating_sub(readonly_signed);
        let writable_unsigned_end = accounts.len().saturating_sub(readonly_unsigned);

        for pubkey in accounts.iter().take(writable_signed_end) {
            hasher.update(pubkey.as_ref());
        }
        for pubkey in accounts
            .iter()
            .skip(required_signers)
            .take(writable_unsigned_end.saturating_sub(required_signers))
        {
            hasher.update(pubkey.as_ref());
        }
    }

    let tx_bytes = BASE64.decode(signed_transaction_base64).ok()?;
    let mut hasher = Sha256::new();

    if let Ok(versioned) = bincode::deserialize::<VersionedTransaction>(&tx_bytes) {
        let header = versioned.message.header();
        hash_writable_accounts(
            &mut hasher,
            versioned.message.static_account_keys(),
            header.num_required_signatures as usize,
            header.num_readonly_signed_accounts as usize,
            header.num_readonly_unsigned_accounts as usize,
        );
        return Some(format!("{:x}", hasher.finalize()));
    }

    let transaction: Transaction = bincode::deserialize(&tx_bytes).ok()?;
    let header = &transaction.message.header;
    hash_writable_accounts(
        &mut hasher,
        &transaction.message.account_keys,
        header.num_required_signatures as usize,
        header.num_readonly_signed_accounts as usize,
        header.num_readonly_unsigned_accounts as usize,
    );
    Some(format!("{:x}", hasher.finalize()))
}

#[async_trait::async_trait]
impl TradeExecutionAdapter for JupiterUltraAdapter {
    fn kind(&self) -> TradeAdapterKind {
        TradeAdapterKind::JupiterUltra
    }

    async fn quote(
        &self,
        user: Option<&TradingUser>,
        req: &CanonicalQuoteRequest,
    ) -> Result<CanonicalQuoteResponse, AppError> {
        self.ensure_supported_cluster()?;
        let order_json = self
            .fetch_order_json(
                &req.token_mint,
                req.side,
                &req.amount_in,
                user.and_then(|user| user.server_wallet_address.as_deref()),
                jupiter_managed_order_slippage_bps(req.slippage_bps, req.slippage_explicit),
            )
            .await
            .map_err(|e| AppError::Internal(format!("Failed to mark order pending: {e}")))?;
        let output_amount = Self::parse_out_amount(&order_json)?;
        let fingerprint = compute_jupiter_route_fingerprint(req, &order_json);
        let valid_until = Utc::now().timestamp_millis() + 20_000;
        let minimum_out = Self::parse_minimum_out(&order_json, req.slippage_bps)?;
        let (input_mint, output_mint) =
            JupiterAdapter::input_output_mints(req.side, &req.token_mint);
        let price_impact_bps = order_json
            .get("priceImpactPct")
            .and_then(Value::as_str)
            .and_then(|value| value.parse::<f64>().ok())
            .map(|value| (value * 10000.0) as i32)
            .unwrap_or_default();
        let input = req.amount_in.parse::<f64>().unwrap_or_default();
        let output = output_amount.parse::<f64>().unwrap_or_default();
        let price = if output > 0.0 {
            format!("{:.12}", input / output)
        } else {
            "0".to_string()
        };
        let execution_constraints = enrich_execution_constraints(
            self.kind(),
            json!({
                "slippage_bps": req.slippage_bps,
                "slippage_explicit": req.slippage_explicit,
                "deadline_ms": valid_until,
                "expected_out": output_amount,
                "request_id": order_json.get("requestId").cloned(),
                "router": order_json.get("router").cloned(),
                "mode": order_json.get("mode").cloned(),
                "provider_slippage_bps": order_json.get("slippageBps").cloned(),
                "gasless": order_json.get("gasless").cloned(),
            }),
            req.slippage_bps,
            None,
        );
        if !req.slippage_explicit
            && !jupiter_managed_manual_mode_forced()
            && order_json
                .get("mode")
                .and_then(Value::as_str)
                .map(|mode| mode.eq_ignore_ascii_case("manual"))
                .unwrap_or(false)
        {
            crate::metrics::trading_lifecycle_metrics()
                .increment_jupiter_mode_manual_unexpected_total();
            tracing::warn!(
                token_mint = %req.token_mint,
                side = req.side.as_str(),
                router = ?order_json.get("router"),
                "Jupiter managed quote unexpectedly returned manual mode"
            );
        }

        Ok(CanonicalQuoteResponse {
            quote_id: Uuid::new_v4().to_string(),
            route_fingerprint: fingerprint,
            adapter: self.kind().as_str().to_string(),
            provider: self.kind().provider().to_string(),
            token_mint: req.token_mint.clone(),
            input_mint: input_mint.clone(),
            output_mint: output_mint.clone(),
            input_decimals: input_decimals_for_side(req.side, 6),
            output_decimals: output_decimals_for_side(req.side, 6),
            route_type: TradeRouteType::Direct,
            execution_strategy: TradeExecutionStrategy::Direct,
            legs: vec![TradeRouteLegData {
                leg_index: 0,
                adapter: self.kind().as_str().to_string(),
                provider: self.kind().provider().to_string(),
                input_mint,
                output_mint,
                input_amount: req.amount_in.clone(),
                output_amount: output_amount.clone(),
                minimum_out: minimum_out.clone(),
                input_amount_ui: format_amount_ui(
                    &req.amount_in,
                    input_decimals_for_side(req.side, 6),
                ),
                expected_output_ui: format_amount_ui(
                    &output_amount,
                    output_decimals_for_side(req.side, 6),
                ),
                minimum_output_ui: format_amount_ui(
                    &minimum_out,
                    output_decimals_for_side(req.side, 6),
                ),
                input_decimals: input_decimals_for_side(req.side, 6),
                output_decimals: output_decimals_for_side(req.side, 6),
                quote_id: None,
                route_fingerprint: None,
                price: Some(price.clone()),
                price_impact_bps: Some(price_impact_bps),
                status: None,
                signature: None,
            }],
            input_amount: req.amount_in.clone(),
            output_amount: output_amount.clone(),
            minimum_out: minimum_out.clone(),
            input_amount_ui: format_amount_ui(&req.amount_in, input_decimals_for_side(req.side, 6)),
            expected_output_ui: format_amount_ui(
                &output_amount,
                output_decimals_for_side(req.side, 6),
            ),
            minimum_output_ui: format_amount_ui(
                &minimum_out,
                output_decimals_for_side(req.side, 6),
            ),
            token_decimals: 6,
            quote_asset_decimals: 9,
            valid_until,
            fee_breakdown: json!({"network": "managed", "provider": "jupiter_ultra", "platform": "0"}),
            execution_constraints,
            warnings: priority_fee_warnings_for_adapter(self.kind()),
            price,
            price_impact_bps,
            provider_quote: Some(order_json),
        })
    }

    async fn execute_swap(
        &self,
        user: &TradingUser,
        req: &CanonicalSwapRequest,
        pre_broadcast_observer: Option<&dyn TradePreBroadcastObserver>,
    ) -> Result<AdapterSwapResult, AdapterExecutionError> {
        self.ensure_supported_cluster()
            .map_err(|error| AdapterExecutionError {
                error,
                stage_latencies: SwapStageLatencies::default(),
            })?;
        let server_wallet_id =
            user.server_wallet_id
                .as_ref()
                .ok_or_else(|| AdapterExecutionError {
                    error: AppError::Forbidden("Server wallet not configured".into()),
                    stage_latencies: SwapStageLatencies::default(),
                })?;
        let server_wallet_address =
            user.server_wallet_address
                .as_ref()
                .ok_or_else(|| AdapterExecutionError {
                    error: AppError::Forbidden("Server wallet address not configured".into()),
                    stage_latencies: SwapStageLatencies::default(),
                })?;

        let build_started_at = std::time::Instant::now();
        let order_json = if !req.allow_server_reroute {
            req.provider_quote
                .clone()
                .ok_or_else(|| AdapterExecutionError {
                    error: AppError::BadRequest(
                        "strict Jupiter Ultra swap requires a stored provider quote".into(),
                    ),
                    stage_latencies: SwapStageLatencies::default(),
                })?
        } else {
            self.fetch_order_json(
                &req.token_mint,
                req.side,
                &req.amount_in,
                Some(server_wallet_address),
                jupiter_managed_order_slippage_bps(
                    effective_slippage_bps(req.slippage_bps),
                    req.slippage_explicit,
                ),
            )
            .await
            .map_err(|error| AdapterExecutionError {
                error,
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                    ..SwapStageLatencies::default()
                },
            })?
        };

        let out_amount =
            Self::parse_out_amount(&order_json).map_err(|error| AdapterExecutionError {
                error,
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                    ..SwapStageLatencies::default()
                },
            })?;
        let out_amount_num = out_amount.parse::<u64>().unwrap_or_default();
        let min_out_requested = req.minimum_out.parse::<u64>().unwrap_or_default();
        if out_amount_num < min_out_requested {
            return Err(AdapterExecutionError {
                error: AppError::BadRequest(format!(
                    "Slippage exceeded: expected >= {}, got {}",
                    min_out_requested, out_amount_num
                )),
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                    ..SwapStageLatencies::default()
                },
            });
        }

        let unsigned_tx = order_json
            .get("transaction")
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .ok_or_else(|| AdapterExecutionError {
                error: AppError::Internal("Jupiter Ultra order missing transaction".into()),
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                    ..SwapStageLatencies::default()
                },
            })?;
        let request_id = order_json
            .get("requestId")
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .ok_or_else(|| AdapterExecutionError {
                error: AppError::Internal("Jupiter Ultra order missing requestId".into()),
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                    ..SwapStageLatencies::default()
                },
            })?;
        let build_latency_ms = build_started_at.elapsed().as_millis() as u64;
        crate::metrics::trading_lifecycle_metrics()
            .record_submit_build_latency_ms(build_latency_ms);

        let use_mainnet = true;
        let sign_started_at = std::time::Instant::now();
        let sign_outcome = self
            .signer
            .as_ref()
            .ok_or_else(|| AdapterExecutionError {
                error: AppError::ServiceUnavailable("Signer unavailable".into()),
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_latency_ms),
                    ..SwapStageLatencies::default()
                },
            })?
            .sign_transaction(TransactionSignRequest {
                wallet_id: server_wallet_id,
                wallet_address: Some(server_wallet_address),
                transaction_base64: &unsigned_tx,
                use_mainnet,
                signer_mode: req.signer_mode,
                delegated_session_id: req.delegated_session_id.as_deref(),
            })
            .await
            .map_err(|error| AdapterExecutionError {
                error,
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_latency_ms),
                    sign_latency_ms: Some(sign_started_at.elapsed().as_millis() as u64),
                    ..SwapStageLatencies::default()
                },
            })?;
        let sign_latency_ms = sign_started_at.elapsed().as_millis() as u64;
        crate::metrics::trading_lifecycle_metrics().record_submit_sign_latency_ms(sign_latency_ms);

        let pre_broadcast_signature = match extract_signature_from_signed_transaction_base64(
            &sign_outcome.signed_transaction_base64,
        ) {
            Ok(signature) => {
                if let Some(observer) = pre_broadcast_observer {
                    observer
                        .observe_pre_broadcast(PreBroadcastTradeObservation {
                            signature: signature.clone(),
                            effective_signer_mode: sign_outcome.effective_signer_mode,
                            fallback_to_privy: sign_outcome.fallback_to_privy,
                            fallback_reason: sign_outcome.fallback_reason.clone(),
                        })
                        .await;
                }
                Some(signature)
            }
            Err(error) => {
                tracing::warn!(error = %error, adapter = %self.kind().as_str(), "Failed to extract signed transaction signature before broadcast");
                None
            }
        };

        let submit_started_at = std::time::Instant::now();
        let writable_account_set_hash = writable_account_set_hash_from_signed_transaction_base64(
            &sign_outcome.signed_transaction_base64,
        );
        let (execute_json, execute_attempt_count, execute_final_outcome) = self
            .execute_order_with_retry(&sign_outcome.signed_transaction_base64, &request_id)
            .await
            .map_err(|error| AdapterExecutionError {
                error,
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_latency_ms),
                    sign_latency_ms: Some(sign_latency_ms),
                    submit_latency_ms: Some(submit_started_at.elapsed().as_millis() as u64),
                },
            })?;
        let submit_latency_ms = submit_started_at.elapsed().as_millis() as u64;
        crate::metrics::trading_lifecycle_metrics().record_submit_rpc_latency_ms(submit_latency_ms);

        let signature = execute_json
            .get("signature")
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .ok_or_else(|| AdapterExecutionError {
                error: AppError::Internal("Jupiter Ultra execute missing signature".into()),
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_latency_ms),
                    sign_latency_ms: Some(sign_latency_ms),
                    submit_latency_ms: Some(submit_latency_ms),
                },
            })?;
        if let Some(expected_signature) = pre_broadcast_signature.as_deref() {
            if expected_signature != signature {
                tracing::warn!(
                    adapter = %self.kind().as_str(),
                    expected_signature = %expected_signature,
                    returned_signature = %signature,
                    "Signed transaction signature differed from execute response"
                );
            }
        }
        let status = execute_json
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("Failed");
        if status != "Success" {
            let error_message = execute_json
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("Jupiter Ultra execution failed");
            return Err(AdapterExecutionError {
                error: classify_jupiter_execute_failure(error_message),
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_latency_ms),
                    sign_latency_ms: Some(sign_latency_ms),
                    submit_latency_ms: Some(submit_latency_ms),
                },
            });
        }

        let output_result = execute_json
            .get("outputAmountResult")
            .and_then(Value::as_str)
            .unwrap_or(&out_amount)
            .to_string();
        let in_num = req.amount_in.parse::<f64>().unwrap_or_default();
        let out_num = output_result.parse::<f64>().unwrap_or_default();
        let price = if out_num > 0.0 {
            format!("{:.12}", in_num / out_num)
        } else {
            "0".to_string()
        };

        Ok(AdapterSwapResult {
            signature,
            amount_out: output_result,
            price,
            price_impact_bps: order_json
                .get("priceImpactPct")
                .and_then(Value::as_str)
                .and_then(|value| value.parse::<f64>().ok())
                .map(|value| (value * 10000.0) as i32)
                .unwrap_or_default(),
            requested_rail: None,
            accepted_rail: None,
            fee_policy_label: None,
            compute_priority_fee_micro_lamports: None,
            jito_tip_lamports: None,
            optimistic_state: None,
            jito_bundle_id: None,
            jito_accepted_at_ms: None,
            jito_retry_count: 0,
            jito_retry_reasons: Vec::new(),
            effective_signer_mode: Some(sign_outcome.effective_signer_mode),
            fallback_to_privy: Some(sign_outcome.fallback_to_privy),
            fallback_reason: sign_outcome.fallback_reason,
            jupiter_execute_attempt_count: Some(execute_attempt_count),
            jupiter_execute_final_outcome: Some(execute_final_outcome),
            writable_account_set_hash,
            stage_latencies: SwapStageLatencies {
                build_latency_ms: Some(build_latency_ms),
                sign_latency_ms: Some(sign_latency_ms),
                submit_latency_ms: Some(submit_latency_ms),
            },
        })
    }
}

pub struct CompositeAtomicAdapter {
    client: Client,
    trading_service: Arc<TradingService>,
    signer: Option<Arc<dyn ServerWalletSigner>>,
    base_url: String,
    api_key: Option<String>,
}

impl CompositeAtomicAdapter {
    pub fn new(
        trading_service: Arc<TradingService>,
        signer: Option<Arc<dyn ServerWalletSigner>>,
    ) -> Self {
        let api_key = std::env::var("JUPITER_API_KEY")
            .ok()
            .filter(|value| !value.is_empty());
        let default_base_url = if api_key.is_some() {
            "https://api.jup.ag/swap/v1"
        } else {
            "https://lite-api.jup.ag/swap/v1"
        };
        Self {
            client: Client::builder()
                .timeout(std::time::Duration::from_secs(8))
                .build()
                .unwrap_or_else(|_| Client::new()),
            trading_service,
            signer,
            base_url: std::env::var("JUPITER_API_BASE_URL")
                .unwrap_or_else(|_| default_base_url.to_string()),
            api_key,
        }
    }

    fn endpoint(&self, suffix: &str) -> String {
        format!("{}/{}", self.base_url.trim_end_matches('/'), suffix)
    }

    fn ensure_supported_request(&self, req: &CanonicalSwapRequest) -> Result<(), AppError> {
        if req.side != CanonicalTradeSide::Buy {
            return Err(AppError::UnsupportedToken {
                reason: "composite_atomic_sell_not_supported".to_string(),
            });
        }
        if !is_usdc_mint(&req.input_mint)
            || is_sol_mint(&req.output_mint)
            || is_usdc_mint(&req.output_mint)
        {
            return Err(AppError::UnsupportedToken {
                reason: "composite_atomic_requires_usdc_to_stm".to_string(),
            });
        }
        Ok(())
    }

    async fn fetch_usdc_to_sol_quote_json(
        &self,
        amount_in: &str,
        slippage_bps: u32,
    ) -> Result<Value, AppError> {
        let mut request = self.client.get(self.endpoint("quote")).query(&[
            ("inputMint", MAINNET_USDC_MINT_STR.to_string()),
            ("outputMint", SOL_MINT_STR.to_string()),
            ("amount", amount_in.to_string()),
            ("slippageBps", slippage_bps.to_string()),
            ("swapMode", "ExactIn".to_string()),
        ]);
        if let Some(api_key) = self.api_key.as_ref() {
            request = request.header("x-api-key", api_key);
        }
        let response = request
            .send()
            .await
            .map_err(|e| AppError::ServiceUnavailable(format!("Jupiter quote unavailable: {e}")))?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            return Err(map_upstream_http_error(status, &body, "Jupiter", "quote"));
        }
        response
            .json::<Value>()
            .await
            .map_err(|e| AppError::Internal(format!("Failed to parse Jupiter quote: {e}")))
    }

    async fn fetch_swap_instructions(
        &self,
        quote_json: &Value,
        user_public_key: &str,
        payer_public_key: &str,
    ) -> Result<JupiterSwapInstructionsResponse, AppError> {
        let mut request = self
            .client
            .post(self.endpoint("swap-instructions"))
            .json(&json!({
                "userPublicKey": user_public_key,
                "quoteResponse": quote_json,
                "payer": payer_public_key,
                "wrapAndUnwrapSol": false,
                "useSharedAccounts": true,
                "asLegacyTransaction": true,
                "dynamicComputeUnitLimit": false,
                "skipUserAccountsRpcCalls": false,
            }));
        if let Some(api_key) = self.api_key.as_ref() {
            request = request.header("x-api-key", api_key);
        }
        let response = request.send().await.map_err(|e| {
            AppError::ServiceUnavailable(format!("Jupiter swap instructions unavailable: {e}"))
        })?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            return Err(map_upstream_http_error(
                status,
                &body,
                "Jupiter",
                "swap-instructions",
            ));
        }
        response
            .json::<JupiterSwapInstructionsResponse>()
            .await
            .map_err(|e| {
                AppError::Internal(format!(
                    "Failed to parse Jupiter swap instructions response: {e}"
                ))
            })
    }

    fn parse_instruction_json(
        instruction: &JupiterSwapInstructionData,
    ) -> Result<SolInstruction, AppError> {
        let program_id = Pubkey::from_str(&instruction.program_id)
            .map_err(|e| AppError::Internal(format!("Invalid Jupiter program id: {e}")))?;
        let accounts = instruction
            .accounts
            .iter()
            .map(|account| {
                let pubkey = Pubkey::from_str(&account.pubkey).map_err(|e| {
                    AppError::Internal(format!("Invalid Jupiter instruction account: {e}"))
                })?;
                Ok(SolAccountMeta {
                    pubkey,
                    is_signer: account.is_signer,
                    is_writable: account.is_writable,
                })
            })
            .collect::<Result<Vec<_>, AppError>>()?;
        let data = BASE64
            .decode(&instruction.data)
            .map_err(|e| AppError::Internal(format!("Invalid Jupiter instruction data: {e}")))?;
        Ok(SolInstruction {
            program_id,
            accounts,
            data,
        })
    }

    fn build_system_transfer_instruction(
        from: &Pubkey,
        to: &Pubkey,
        lamports: u64,
    ) -> SolInstruction {
        let mut data = vec![0u8; 12];
        data[..4].copy_from_slice(&2u32.to_le_bytes());
        data[4..12].copy_from_slice(&lamports.to_le_bytes());

        SolInstruction {
            program_id: Pubkey::new_from_array([0u8; 32]),
            accounts: vec![
                SolAccountMeta::new(*from, true),
                SolAccountMeta::new(*to, false),
            ],
            data,
        }
    }
}

#[async_trait::async_trait]
impl TradeExecutionAdapter for CompositeAtomicAdapter {
    fn kind(&self) -> TradeAdapterKind {
        TradeAdapterKind::CompositeAtomic
    }

    async fn quote(
        &self,
        user: Option<&TradingUser>,
        req: &CanonicalQuoteRequest,
    ) -> Result<CanonicalQuoteResponse, AppError> {
        let manual_jupiter = JupiterAdapter::new(self.trading_service.clone(), self.signer.clone());
        let usdc_leg = manual_jupiter
            .quote(
                user,
                &CanonicalQuoteRequest {
                    token_mint: MAINNET_USDC_MINT_STR.to_string(),
                    side: CanonicalTradeSide::Sell,
                    amount_in: req.amount_in.clone(),
                    slippage_bps: req.slippage_bps,
                    slippage_explicit: true,
                },
            )
            .await?;
        let (stm_quote, _) = self
            .trading_service
            .get_quote_with_snapshot(&QuoteRequest {
                token_mint: req.token_mint.clone(),
                side: TradeSide::Buy,
                amount: usdc_leg.minimum_out.clone(),
            })
            .await
            .map_err(map_trading_error)?;
        let output_amount = stm_quote.output_amount.clone();
        let minimum_out = calculate_minimum_out(&output_amount, req.slippage_bps)?;
        Ok(CanonicalQuoteResponse {
            quote_id: Uuid::new_v4().to_string(),
            route_fingerprint: compute_asset_pair_route_fingerprint(
                MAINNET_USDC_MINT_STR,
                &req.token_mint,
                std::slice::from_ref(&usdc_leg),
            ),
            adapter: self.kind().as_str().to_string(),
            provider: self.kind().provider().to_string(),
            token_mint: req.token_mint.clone(),
            input_mint: MAINNET_USDC_MINT_STR.to_string(),
            output_mint: req.token_mint.clone(),
            input_decimals: 6,
            output_decimals: 6,
            route_type: TradeRouteType::CompositeAtomic,
            execution_strategy: TradeExecutionStrategy::AtomicSingleTransaction,
            legs: vec![
                usdc_leg
                    .legs
                    .first()
                    .cloned()
                    .unwrap_or_else(|| TradeRouteLegData {
                        leg_index: 0,
                        adapter: TradeAdapterKind::Jupiter.as_str().to_string(),
                        provider: TradeAdapterKind::Jupiter.provider().to_string(),
                        input_mint: MAINNET_USDC_MINT_STR.to_string(),
                        output_mint: SOL_MINT_STR.to_string(),
                        input_amount: req.amount_in.clone(),
                        output_amount: usdc_leg.output_amount.clone(),
                        minimum_out: usdc_leg.minimum_out.clone(),
                        input_amount_ui: usdc_leg.input_amount_ui.clone(),
                        expected_output_ui: usdc_leg.expected_output_ui.clone(),
                        minimum_output_ui: usdc_leg.minimum_output_ui.clone(),
                        input_decimals: 6,
                        output_decimals: 9,
                        quote_id: Some(usdc_leg.quote_id.clone()),
                        route_fingerprint: Some(usdc_leg.route_fingerprint.clone()),
                        price: Some(usdc_leg.price.clone()),
                        price_impact_bps: Some(usdc_leg.price_impact_bps),
                        status: None,
                        signature: None,
                    }),
                TradeRouteLegData {
                    leg_index: 1,
                    adapter: TradeAdapterKind::PumpStm.as_str().to_string(),
                    provider: TradeAdapterKind::PumpStm.provider().to_string(),
                    input_mint: SOL_MINT_STR.to_string(),
                    output_mint: req.token_mint.clone(),
                    input_amount: usdc_leg.minimum_out.clone(),
                    output_amount: output_amount.clone(),
                    minimum_out: minimum_out.clone(),
                    input_amount_ui: format_amount_ui(&usdc_leg.minimum_out, 9),
                    expected_output_ui: format_amount_ui(&output_amount, 6),
                    minimum_output_ui: format_amount_ui(&minimum_out, 6),
                    input_decimals: 9,
                    output_decimals: 6,
                    quote_id: None,
                    route_fingerprint: None,
                    price: Some(format!("{:.10}", stm_quote.price)),
                    price_impact_bps: Some(stm_quote.price_impact_bps as i32),
                    status: None,
                    signature: None,
                },
            ],
            input_amount: req.amount_in.clone(),
            output_amount: output_amount.clone(),
            minimum_out: minimum_out.clone(),
            input_amount_ui: format_amount_ui(&req.amount_in, 6),
            expected_output_ui: format_amount_ui(&output_amount, 6),
            minimum_output_ui: format_amount_ui(&minimum_out, 6),
            token_decimals: 6,
            quote_asset_decimals: 6,
            valid_until: Utc::now().timestamp_millis() + 20_000,
            fee_breakdown: json!({"network": "atomic", "provider": "streamfun+jupiter_manual", "platform": "0"}),
            execution_constraints: json!({
                "route_type": "composite_atomic",
                "execution_strategy": TradeExecutionStrategy::AtomicSingleTransaction,
                "jupiter_manual_quote": usdc_leg.provider_quote.clone(),
            }),
            warnings: priority_fee_warnings_for_adapter(self.kind()),
            price: format!("{:.10}", stm_quote.price),
            price_impact_bps: usdc_leg
                .price_impact_bps
                .saturating_add(stm_quote.price_impact_bps as i32),
            provider_quote: usdc_leg.provider_quote.clone(),
        })
    }

    async fn execute_swap(
        &self,
        user: &TradingUser,
        req: &CanonicalSwapRequest,
        pre_broadcast_observer: Option<&dyn TradePreBroadcastObserver>,
    ) -> Result<AdapterSwapResult, AdapterExecutionError> {
        let prepared = self.prepare_swap(user, req, pre_broadcast_observer).await?;
        self.submit_prepared_swap(prepared).await
    }

    async fn prepare_swap(
        &self,
        user: &TradingUser,
        req: &CanonicalSwapRequest,
        pre_broadcast_observer: Option<&dyn TradePreBroadcastObserver>,
    ) -> Result<PreparedAdapterSwap, AdapterExecutionError> {
        self.ensure_supported_request(req)
            .map_err(|error| AdapterExecutionError {
                error,
                stage_latencies: SwapStageLatencies::default(),
            })?;

        let server_wallet_id =
            user.server_wallet_id
                .as_ref()
                .ok_or_else(|| AdapterExecutionError {
                    error: AppError::Forbidden("Server wallet not configured".into()),
                    stage_latencies: SwapStageLatencies::default(),
                })?;
        let server_wallet_address =
            user.server_wallet_address
                .as_ref()
                .ok_or_else(|| AdapterExecutionError {
                    error: AppError::Forbidden("Server wallet address not configured".into()),
                    stage_latencies: SwapStageLatencies::default(),
                })?;
        let wallet_pubkey =
            Pubkey::from_str(server_wallet_address).map_err(|_| AdapterExecutionError {
                error: AppError::BadRequest("Invalid server wallet address".into()),
                stage_latencies: SwapStageLatencies::default(),
            })?;

        if matches!(req.signer_mode, Some(TradeSignerMode::DelegatedSession))
            && !local_signer_available_for_wallet(
                Some(server_wallet_id),
                Some(server_wallet_address),
            )
        {
            return Err(AdapterExecutionError {
                error: AppError::Forbidden(
                    "Sponsored atomic composite execution requires a local delegated signer".into(),
                ),
                stage_latencies: SwapStageLatencies::default(),
            });
        }

        let rail_selection = self.trading_service.stream_fun_submit_strategy().await;
        let fee_plan = self
            .trading_service
            .stream_fun_execution_fee_plan(req.priority_fee);
        let quote_json = if !req.allow_server_reroute {
            req.execution_constraints
                .as_ref()
                .and_then(|value| value.get("jupiter_manual_quote"))
                .cloned()
                .ok_or_else(|| AdapterExecutionError {
                    error: AppError::BadRequest(
                        "strict composite swap requires stored Jupiter manual quote".into(),
                    ),
                    stage_latencies: SwapStageLatencies::default(),
                })?
        } else {
            self.fetch_usdc_to_sol_quote_json(
                &req.amount_in,
                effective_slippage_bps(req.slippage_bps),
            )
            .await
            .map_err(|error| AdapterExecutionError {
                error,
                stage_latencies: SwapStageLatencies::default(),
            })?
        };

        let fixed_wsol_in = quote_json
            .get("otherAmountThreshold")
            .and_then(Value::as_str)
            .ok_or_else(|| AdapterExecutionError {
                error: AppError::Internal("Jupiter quote missing otherAmountThreshold".into()),
                stage_latencies: SwapStageLatencies::default(),
            })?
            .parse::<u64>()
            .map_err(|_| AdapterExecutionError {
                error: AppError::Internal("Invalid Jupiter minimum output".into()),
                stage_latencies: SwapStageLatencies::default(),
            })?;
        let minimum_out = req
            .minimum_out
            .parse::<u64>()
            .map_err(|_| AdapterExecutionError {
                error: AppError::BadRequest("Invalid minimum_out format".into()),
                stage_latencies: SwapStageLatencies::default(),
            })?;

        let build_started_at = std::time::Instant::now();
        let (_pool_record, pool_address, pool_state) = self
            .trading_service
            .validated_pool_state_for_token(&req.token_mint)
            .await
            .map_err(|error| AdapterExecutionError {
                error: map_trading_error(error),
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                    ..SwapStageLatencies::default()
                },
            })?;
        let expected_output = pool_state
            .calculate_output_amount(fixed_wsol_in, true)
            .map_err(|e| AdapterExecutionError {
                error: AppError::Internal(format!("AMM calculation error: {e}")),
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                    ..SwapStageLatencies::default()
                },
            })?;
        if expected_output < minimum_out {
            return Err(AdapterExecutionError {
                error: AppError::BadRequest(format!(
                    "Atomic composite minimum_out exceeds fixed STM output: expected {}, minimum {}",
                    expected_output, minimum_out
                )),
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                    ..SwapStageLatencies::default()
                },
            });
        }
        let price_impact_bps = pool_state.calculate_price_impact(fixed_wsol_in, true) as i32;
        let price = format!("{:.10}", pool_state.get_ui_price());

        let token_mint_pubkey =
            Pubkey::from_str(&req.token_mint).map_err(|_| AdapterExecutionError {
                error: AppError::BadRequest("Invalid token mint".into()),
                stage_latencies: SwapStageLatencies::default(),
            })?;
        let token_ata = token_trading::get_token_ata_address(&wallet_pubkey, &token_mint_pubkey);
        let wsol_ata = token_trading::get_wsol_ata_address(&wallet_pubkey);
        let (user_token_account, _) =
            token_trading::derive_user_token_account_pda(&wallet_pubkey, &token_mint_pubkey);
        let account_exists = self
            .trading_service
            .stream_fun_accounts_exist(&[token_ata, wsol_ata, user_token_account])
            .await
            .map_err(|error| AdapterExecutionError {
                error: map_trading_error(error),
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                    ..SwapStageLatencies::default()
                },
            })?;
        let token_ata_exists = account_exists.first().copied().unwrap_or(false);
        let wsol_ata_exists = account_exists.get(1).copied().unwrap_or(false);
        let user_token_account_exists = account_exists.get(2).copied().unwrap_or(false);

        let sponsor_config = TradingV2Orchestrator::composite_sponsor_config();
        let user_sol_balance = self
            .trading_service
            .stream_fun_sol_balance(&wallet_pubkey)
            .await
            .unwrap_or_default();
        let token_account_rent = self
            .trading_service
            .stream_fun_rent_exempt_minimum(165)
            .await
            .unwrap_or(2_039_280);
        let user_token_account_rent = if user_token_account_exists {
            0
        } else {
            self.trading_service
                .stream_fun_rent_exempt_minimum(sponsor_config.user_token_account_size)
                .await
                .unwrap_or(1_000_000)
        };
        let sponsor_wallet_id = sponsor_config.sponsor_wallet_id.clone().unwrap_or_default();
        let sponsor_wallet_address = sponsor_config
            .sponsor_wallet_address
            .clone()
            .unwrap_or_default();
        let sponsored_gas_used = sponsor_config.enabled
            && !sponsor_wallet_id.is_empty()
            && !sponsor_wallet_address.is_empty()
            && user_sol_balance < sponsor_config.min_user_sol_lamports;
        let estimated_sponsored_lamports = fee_plan
            .estimated_total_lamports
            .saturating_add(if token_ata_exists {
                0
            } else {
                token_account_rent
            })
            .saturating_add(if wsol_ata_exists {
                0
            } else {
                token_account_rent
            })
            .saturating_add(user_token_account_rent)
            .saturating_add(10_000);
        if sponsored_gas_used
            && estimated_sponsored_lamports > sponsor_config.max_sponsored_lamports
        {
            return Err(AdapterExecutionError {
                error: AppError::Forbidden(format!(
                    "Sponsored gas budget exceeded: {} > {}",
                    estimated_sponsored_lamports, sponsor_config.max_sponsored_lamports
                )),
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                    ..SwapStageLatencies::default()
                },
            });
        }

        let fee_payer_pubkey = if sponsored_gas_used {
            Pubkey::from_str(&sponsor_wallet_address).map_err(|_| AdapterExecutionError {
                error: AppError::BadRequest("Invalid sponsor wallet address".into()),
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                    ..SwapStageLatencies::default()
                },
            })?
        } else {
            wallet_pubkey
        };
        let fee_payer_wallet_id = if sponsored_gas_used {
            sponsor_wallet_id.as_str()
        } else {
            server_wallet_id.as_str()
        };
        let fee_payer_wallet_address = if sponsored_gas_used {
            sponsor_wallet_address.as_str()
        } else {
            server_wallet_address.as_str()
        };

        let swap_instructions = self
            .fetch_swap_instructions(&quote_json, server_wallet_address, fee_payer_wallet_address)
            .await
            .map_err(|error| AdapterExecutionError {
                error,
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                    ..SwapStageLatencies::default()
                },
            })?;

        let mut instructions: Vec<SolInstruction> = token_trading::build_priority_fee_instructions(
            fee_plan.compute_unit_price_micro_lamports,
            sponsor_config.composite_compute_unit_limit,
        );
        if let Some(jito_tip_ix) = self
            .trading_service
            .stream_fun_jito_tip_instruction(&fee_payer_pubkey, fee_plan.jito_tip_lamports)
        {
            instructions.push(jito_tip_ix);
        }
        if sponsored_gas_used && user_token_account_rent > 0 {
            instructions.push(Self::build_system_transfer_instruction(
                &fee_payer_pubkey,
                &wallet_pubkey,
                user_token_account_rent,
            ));
        }
        if !token_ata_exists {
            instructions.push(token_trading::build_create_ata_idempotent_instruction(
                &fee_payer_pubkey,
                &token_ata,
                &wallet_pubkey,
                &token_mint_pubkey,
                &token_trading::TOKEN_2022_PROGRAM_ID,
            ));
        }
        if !user_token_account_exists {
            instructions.push(
                token_trading::build_initialize_user_token_account_instruction(
                    &wallet_pubkey,
                    &token_mint_pubkey,
                )
                .map_err(|error| AdapterExecutionError {
                    error: map_trading_error(error),
                    stage_latencies: SwapStageLatencies {
                        build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                        ..SwapStageLatencies::default()
                    },
                })?,
            );
        }
        for ix in &swap_instructions.other_instructions {
            instructions.push(Self::parse_instruction_json(ix).map_err(|error| {
                AdapterExecutionError {
                    error,
                    stage_latencies: SwapStageLatencies {
                        build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                        ..SwapStageLatencies::default()
                    },
                }
            })?);
        }
        for ix in &swap_instructions.setup_instructions {
            instructions.push(Self::parse_instruction_json(ix).map_err(|error| {
                AdapterExecutionError {
                    error,
                    stage_latencies: SwapStageLatencies {
                        build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                        ..SwapStageLatencies::default()
                    },
                }
            })?);
        }
        if let Some(ix) = swap_instructions.swap_instruction.as_ref() {
            instructions.push(Self::parse_instruction_json(ix).map_err(|error| {
                AdapterExecutionError {
                    error,
                    stage_latencies: SwapStageLatencies {
                        build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                        ..SwapStageLatencies::default()
                    },
                }
            })?);
        }
        let stm_swap_ix = token_trading::build_swap_instruction_with_derived_vaults(
            &pool_state.config,
            &pool_address,
            &wallet_pubkey,
            &token_mint_pubkey,
            &token_ata,
            &wsol_ata,
            token_trading::TradeDirection::QuoteToBase,
            token_trading::SwapParameters {
                amount_in: fixed_wsol_in,
                minimum_amount_out: minimum_out,
            },
        )
        .map_err(|error| AdapterExecutionError {
            error: map_trading_error(error),
            stage_latencies: SwapStageLatencies {
                build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                ..SwapStageLatencies::default()
            },
        })?;
        instructions.push(stm_swap_ix);

        let recent_blockhash_context = self
            .trading_service
            .stream_fun_latest_blockhash_context()
            .await
            .map_err(|error| AdapterExecutionError {
                error: map_trading_error(error),
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                    ..SwapStageLatencies::default()
                },
            })?;
        let recent_blockhash = recent_blockhash_context.blockhash;
        let message = Message::new(&instructions, Some(&fee_payer_pubkey));
        let mut transaction = Transaction::new_unsigned(message);
        transaction.message.recent_blockhash = recent_blockhash;
        let tx_bytes = bincode::serialize(&transaction).map_err(|e| AdapterExecutionError {
            error: AppError::Internal(format!("Failed to serialize composite transaction: {e}")),
            stage_latencies: SwapStageLatencies {
                build_latency_ms: Some(build_started_at.elapsed().as_millis() as u64),
                ..SwapStageLatencies::default()
            },
        })?;
        let unsigned_tx_base64 = BASE64.encode(tx_bytes);
        let build_latency_ms = build_started_at.elapsed().as_millis() as u64;
        crate::metrics::trading_lifecycle_metrics()
            .record_submit_build_latency_ms(build_latency_ms);

        let sign_started_at = std::time::Instant::now();
        let user_sign_outcome = self
            .signer
            .as_ref()
            .ok_or_else(|| AdapterExecutionError {
                error: AppError::ServiceUnavailable("Signer unavailable".into()),
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_latency_ms),
                    ..SwapStageLatencies::default()
                },
            })?
            .sign_transaction(TransactionSignRequest {
                wallet_id: server_wallet_id,
                wallet_address: Some(server_wallet_address),
                transaction_base64: &unsigned_tx_base64,
                use_mainnet: true,
                signer_mode: req.signer_mode,
                delegated_session_id: req.delegated_session_id.as_deref(),
            })
            .await
            .map_err(|error| AdapterExecutionError {
                error,
                stage_latencies: SwapStageLatencies {
                    build_latency_ms: Some(build_latency_ms),
                    sign_latency_ms: Some(sign_started_at.elapsed().as_millis() as u64),
                    ..SwapStageLatencies::default()
                },
            })?;
        let mut signed_tx_base64 = user_sign_outcome.signed_transaction_base64.clone();
        if fee_payer_wallet_id != server_wallet_id {
            let sponsor_sign_outcome = self
                .signer
                .as_ref()
                .ok_or_else(|| AdapterExecutionError {
                    error: AppError::ServiceUnavailable("Sponsor signer unavailable".into()),
                    stage_latencies: SwapStageLatencies {
                        build_latency_ms: Some(build_latency_ms),
                        sign_latency_ms: Some(sign_started_at.elapsed().as_millis() as u64),
                        ..SwapStageLatencies::default()
                    },
                })?
                .sign_transaction(TransactionSignRequest {
                    wallet_id: fee_payer_wallet_id,
                    wallet_address: Some(fee_payer_wallet_address),
                    transaction_base64: &signed_tx_base64,
                    use_mainnet: true,
                    signer_mode: Some(TradeSignerMode::PrivyServerWallet),
                    delegated_session_id: None,
                })
                .await
                .map_err(|error| AdapterExecutionError {
                    error,
                    stage_latencies: SwapStageLatencies {
                        build_latency_ms: Some(build_latency_ms),
                        sign_latency_ms: Some(sign_started_at.elapsed().as_millis() as u64),
                        ..SwapStageLatencies::default()
                    },
                })?;
            signed_tx_base64 = sponsor_sign_outcome.signed_transaction_base64;
        }
        let sign_latency_ms = sign_started_at.elapsed().as_millis() as u64;
        crate::metrics::trading_lifecycle_metrics().record_submit_sign_latency_ms(sign_latency_ms);

        let pre_broadcast_signature = match extract_signature_from_signed_transaction_base64(
            &signed_tx_base64,
        ) {
            Ok(signature) => {
                if let Some(observer) = pre_broadcast_observer {
                    observer
                        .observe_pre_broadcast(PreBroadcastTradeObservation {
                            signature: signature.clone(),
                            effective_signer_mode: user_sign_outcome.effective_signer_mode,
                            fallback_to_privy: user_sign_outcome.fallback_to_privy,
                            fallback_reason: user_sign_outcome.fallback_reason.clone(),
                        })
                        .await;
                }
                Some(signature)
            }
            Err(error) => {
                tracing::warn!(error = %error, adapter = %self.kind().as_str(), "Failed to extract signed transaction signature before broadcast");
                None
            }
        };

        Ok(PreparedAdapterSwap {
            signed_transaction_base64: signed_tx_base64,
            expected_signature: pre_broadcast_signature,
            amount_out: expected_output.to_string(),
            price,
            price_impact_bps,
            requested_rail: Some(rail_selection.requested_rail.clone()),
            rail_ordering: Some(BroadcastRailOrdering {
                requested_rail: Some(rail_selection.requested_rail.clone()),
                ordered_rails: rail_selection.rail_order.clone(),
                include_jito: rail_selection.include_jito,
            }),
            fee_policy_label: Some(fee_plan.policy_label),
            compute_priority_fee_micro_lamports: Some(fee_plan.compute_unit_price_micro_lamports),
            jito_tip_lamports: Some(fee_plan.jito_tip_lamports),
            last_valid_block_height: Some(recent_blockhash_context.last_valid_block_height),
            blockhash_fetched_at_ms: Some(recent_blockhash_context.fetched_at_ms),
            effective_signer_mode: user_sign_outcome.effective_signer_mode,
            fallback_to_privy: user_sign_outcome.fallback_to_privy,
            fallback_reason: user_sign_outcome.fallback_reason,
            stage_latencies: SwapStageLatencies {
                build_latency_ms: Some(build_latency_ms),
                sign_latency_ms: Some(sign_latency_ms),
                submit_latency_ms: None,
            },
        })
    }

    async fn submit_prepared_swap(
        &self,
        prepared: PreparedAdapterSwap,
    ) -> Result<AdapterSwapResult, AdapterExecutionError> {
        let submit_started_at = std::time::Instant::now();
        let broadcast = self
            .trading_service
            .broadcast_signed_transaction_for_cluster_with_rail_ordering(
                &prepared.signed_transaction_base64,
                true,
                prepared.rail_ordering.clone(),
            )
            .await
            .map_err(|error| AdapterExecutionError {
                error: AppError::Internal(format!("Transaction send failed: {error}")),
                stage_latencies: SwapStageLatencies {
                    submit_latency_ms: Some(submit_started_at.elapsed().as_millis() as u64),
                    ..prepared.stage_latencies.clone()
                },
            })?;
        let submit_latency_ms = submit_started_at.elapsed().as_millis() as u64;
        crate::metrics::trading_lifecycle_metrics().record_submit_rpc_latency_ms(submit_latency_ms);
        Ok(adapter_swap_result_from_broadcast(
            prepared,
            broadcast,
            submit_latency_ms,
        ))
    }
}

#[derive(Clone)]
pub struct TradeSubmitContext {
    db_manager: DatabaseManager,
    trading_cache: Option<Arc<cache::TradingCache>>,
    trading_service: Arc<TradingService>,
    prepared_intent_freshness_tracker:
        Option<Arc<crate::services::prepared_intent_freshness::PreparedIntentFreshnessTracker>>,
    confirmation_source: Option<Arc<dyn TradeConfirmationSource>>,
    signer: Option<Arc<dyn ServerWalletSigner>>,
    submit_producer: Option<TradeSubmitRequestedProducer>,
    local_hot_submit_tx: Arc<RwLock<Option<tokio::sync::mpsc::Sender<TradeSubmitRequestedEvent>>>>,
}

impl TradeSubmitContext {
    pub fn new(
        db_manager: DatabaseManager,
        trading_cache: Option<Arc<cache::TradingCache>>,
        trading_service: Arc<TradingService>,
        prepared_intent_freshness_tracker: Option<
            Arc<crate::services::prepared_intent_freshness::PreparedIntentFreshnessTracker>,
        >,
        confirmation_source: Option<Arc<dyn TradeConfirmationSource>>,
        privy_client: Option<Arc<privy::PrivyClient>>,
        submit_producer: Option<TradeSubmitRequestedProducer>,
        local_hot_submit_tx: Arc<
            RwLock<Option<tokio::sync::mpsc::Sender<TradeSubmitRequestedEvent>>>,
        >,
    ) -> Self {
        Self {
            db_manager,
            trading_cache,
            trading_service,
            prepared_intent_freshness_tracker,
            confirmation_source,
            signer: Some(Arc::new(FallbackServerWalletSigner::new(privy_client))
                as Arc<dyn ServerWalletSigner>),
            submit_producer,
            local_hot_submit_tx,
        }
    }

    pub fn from_state(state: &AppState) -> Result<Self, AppError> {
        let trading_service = state
            .trading_service
            .as_ref()
            .ok_or_else(|| AppError::ServiceUnavailable("Trading service unavailable".into()))?
            .clone();

        Ok(Self::new(
            state.db_manager.clone(),
            state.trading_cache.clone(),
            trading_service,
            state.prepared_intent_freshness_tracker.clone(),
            state.trade_confirmation_source.clone(),
            state.privy_client.clone(),
            if redpanda_submit_enabled() {
                TradeSubmitRequestedProducer::new(&RedpandaConfig::from_env()).ok()
            } else {
                None
            },
            state.local_hot_submit_tx.clone(),
        ))
    }
}

#[derive(Debug, Clone)]
pub struct QueuedSwapExecutionRequest {
    pub order_id: Uuid,
    pub user_id: Uuid,
    pub server_wallet_id: String,
    pub server_wallet_address: String,
    pub priority_fee: Option<u64>,
    pub allow_server_reroute: bool,
    pub enqueued_at_ms: i64,
    pub create_order: Option<QueuedTradeOrderCreatePayload>,
}

#[derive(Clone)]
pub struct TradingV2Orchestrator {
    context: TradeSubmitContext,
    trade_v2_queries: TradeV2Queries,
    pump_adapter: Arc<dyn TradeExecutionAdapter>,
    jupiter_adapter: Arc<dyn TradeExecutionAdapter>,
    jupiter_ultra_adapter: Arc<dyn TradeExecutionAdapter>,
    composite_atomic_adapter: Arc<dyn TradeExecutionAdapter>,
    hot_execution_gateway: HotExecutionGateway,
}

struct QueuedTradePreBroadcastObserver {
    trading_cache: Option<Arc<cache::TradingCache>>,
    confirmation_source: Option<Arc<dyn TradeConfirmationSource>>,
    payload_template: PendingTradePayload,
}

#[async_trait::async_trait]
impl TradePreBroadcastObserver for QueuedTradePreBroadcastObserver {
    async fn observe_pre_broadcast(&self, observation: PreBroadcastTradeObservation) {
        let Some(trading_cache) = self.trading_cache.as_deref() else {
            return;
        };

        let mut payload = self.payload_template.clone();
        payload.signature = Some(observation.signature);
        payload.effective_signer_mode =
            Some(observation.effective_signer_mode.as_str().to_string());
        payload.fallback_to_privy = Some(observation.fallback_to_privy);
        payload.fallback_reason = observation.fallback_reason;
        payload.confirmation_registered_at_ms = Some(Utc::now().timestamp_millis());

        TradingV2Orchestrator::register_confirmation_tracking_payload(
            trading_cache,
            self.confirmation_source.clone(),
            &payload,
            "pre_broadcast",
        )
        .await;
    }
}

impl TradingV2Orchestrator {
    pub fn new(state: AppState) -> Result<Self, AppError> {
        let context = TradeSubmitContext::from_state(&state)?;
        Ok(Self::from_context(context))
    }

    pub fn from_context(context: TradeSubmitContext) -> Self {
        Self {
            trade_v2_queries: TradeV2Queries::new(context.db_manager.write_pool().clone()),
            pump_adapter: Arc::new(PumpStmAdapter::new(
                context.trading_service.clone(),
                context.signer.clone(),
            )),
            jupiter_adapter: Arc::new(JupiterAdapter::new(
                context.trading_service.clone(),
                context.signer.clone(),
            )),
            jupiter_ultra_adapter: Arc::new(JupiterUltraAdapter::new(context.signer.clone())),
            composite_atomic_adapter: Arc::new(CompositeAtomicAdapter::new(
                context.trading_service.clone(),
                context.signer.clone(),
            )),
            hot_execution_gateway: HotExecutionGateway::new(
                context.submit_producer.clone(),
                context.trading_cache.clone(),
                context.local_hot_submit_tx.clone(),
            ),
            context,
        }
    }

    pub async fn quote_asset_pair(
        &self,
        user: Option<&TradingUser>,
        req: AssetPairQuoteRequest,
    ) -> Result<CanonicalQuoteResponse, AppError> {
        let asset_pair = self
            .classify_asset_pair(&req.input_mint, &req.output_mint)
            .await?;
        let fee_plan = if jupiter_swap_fee_applies_to_asset_pair(&asset_pair) {
            maybe_plan_jupiter_swap_fee(&req.amount_in, &canonicalize_trade_mint(&req.input_mint))?
        } else {
            None
        };
        let effective_amount_in = fee_plan
            .as_ref()
            .map(|plan| plan.net_amount_in.clone())
            .unwrap_or_else(|| req.amount_in.clone());

        let mut response = match asset_pair {
            AssetPairKind::SolToStm { token_mint } => {
                self.quote_with_user_internal(
                    user,
                    CanonicalQuoteRequest {
                        token_mint,
                        side: CanonicalTradeSide::Buy,
                        amount_in: req.amount_in,
                        slippage_bps: req.slippage_bps,
                        slippage_explicit: req.slippage_explicit,
                    },
                    true,
                )
                .await
            }
            AssetPairKind::StmToSol { token_mint } => {
                self.quote_with_user_internal(
                    user,
                    CanonicalQuoteRequest {
                        token_mint,
                        side: CanonicalTradeSide::Sell,
                        amount_in: req.amount_in,
                        slippage_bps: req.slippage_bps,
                        slippage_explicit: req.slippage_explicit,
                    },
                    true,
                )
                .await
            }
            AssetPairKind::UsdcToStm { token_mint } => {
                self.ensure_stream_fun_mainnet_for_composite()?;
                let usdc_leg = self
                    .jupiter_adapter
                    .quote(
                        user,
                        &CanonicalQuoteRequest {
                            token_mint: MAINNET_USDC_MINT_STR.to_string(),
                            side: CanonicalTradeSide::Sell,
                            amount_in: effective_amount_in.clone(),
                            slippage_bps: req.slippage_bps,
                            slippage_explicit: true,
                        },
                    )
                    .await?;
                let stm_leg_from_min = self
                    .quote_with_user_internal(
                        user,
                        CanonicalQuoteRequest {
                            token_mint: token_mint.clone(),
                            side: CanonicalTradeSide::Buy,
                            amount_in: usdc_leg.minimum_out.clone(),
                            slippage_bps: req.slippage_bps,
                            slippage_explicit: req.slippage_explicit,
                        },
                        false,
                    )
                    .await?;
                Ok(self.compose_atomic_quote_response(
                    req.input_mint,
                    req.output_mint,
                    vec![usdc_leg, stm_leg_from_min.clone()],
                    stm_leg_from_min.output_amount,
                    stm_leg_from_min.minimum_out,
                ))
            }
            AssetPairKind::StmToUsdc { token_mint } => {
                self.ensure_stream_fun_mainnet_for_composite()?;
                let stm_leg = self
                    .quote_with_user_internal(
                        user,
                        CanonicalQuoteRequest {
                            token_mint: token_mint.clone(),
                            side: CanonicalTradeSide::Sell,
                            amount_in: effective_amount_in.clone(),
                            slippage_bps: req.slippage_bps,
                            slippage_explicit: req.slippage_explicit,
                        },
                        false,
                    )
                    .await?;
                let usdc_leg_expected = self
                    .quote_with_user_internal(
                        user,
                        CanonicalQuoteRequest {
                            token_mint: MAINNET_USDC_MINT_STR.to_string(),
                            side: CanonicalTradeSide::Buy,
                            amount_in: stm_leg.output_amount.clone(),
                            slippage_bps: req.slippage_bps,
                            slippage_explicit: true,
                        },
                        false,
                    )
                    .await?;
                let usdc_leg_min = self
                    .quote_with_user_internal(
                        user,
                        CanonicalQuoteRequest {
                            token_mint: MAINNET_USDC_MINT_STR.to_string(),
                            side: CanonicalTradeSide::Buy,
                            amount_in: stm_leg.minimum_out.clone(),
                            slippage_bps: req.slippage_bps,
                            slippage_explicit: true,
                        },
                        false,
                    )
                    .await?;
                Ok(self.compose_quote_response(
                    req.input_mint,
                    req.output_mint,
                    TradeExecutionStrategy::SequentialHybrid,
                    vec![stm_leg, usdc_leg_expected.clone()],
                    usdc_leg_expected.output_amount,
                    usdc_leg_min.minimum_out,
                ))
            }
        }?;

        if let Some(fee_plan) = fee_plan.as_ref() {
            apply_jupiter_swap_fee_to_quote_response(&mut response, fee_plan);
        }

        Ok(response)
    }

    pub async fn flow_family_for_asset_pair(
        &self,
        input_mint: &str,
        output_mint: &str,
    ) -> Result<TradeFlowFamily, AppError> {
        let token_mint = match self.classify_asset_pair(input_mint, output_mint).await? {
            AssetPairKind::SolToStm { token_mint }
            | AssetPairKind::StmToSol { token_mint }
            | AssetPairKind::UsdcToStm { token_mint }
            | AssetPairKind::StmToUsdc { token_mint } => token_mint,
        };

        let (policy, adapter) = self.resolve_policy_and_adapter(&token_mint).await?;
        let market_profile = build_market_profile(
            Some(&policy),
            adapter.kind() == TradeAdapterKind::PumpStm,
            &majors_allowlist_from_env(),
            &owned_read_majors_allowlist_from_env(),
            &token_mint,
        );

        Ok(flow_family_from_routing(
            adapter.kind().as_str(),
            adapter.kind().provider(),
            market_profile.execution_tier.eq_ignore_ascii_case("hot"),
        ))
    }

    pub async fn swap_asset_pair(
        &self,
        user: &TradingUser,
        req: AssetPairSwapRequest,
    ) -> Result<CanonicalSwapSubmitResponse, AppError> {
        match self
            .classify_asset_pair(&req.input_mint, &req.output_mint)
            .await?
        {
            AssetPairKind::SolToStm { token_mint } => {
                self.swap(
                    user,
                    CanonicalSwapRequest {
                        token_mint,
                        side: CanonicalTradeSide::Buy,
                        input_mint: req.input_mint,
                        output_mint: req.output_mint,
                        amount_in: req.amount_in,
                        minimum_out: req.minimum_out,
                        slippage_bps: req.slippage_bps,
                        slippage_explicit: req.slippage_explicit,
                        priority_fee: req.priority_fee,
                        idempotency_key: req.idempotency_key,
                        quote_id: req.quote_id,
                        route_fingerprint: req.route_fingerprint,
                        quote_valid_until: req.quote_valid_until,
                        allow_server_reroute: req.allow_server_reroute,
                        prepared_intent_id: req.prepared_intent_id,
                        delegated_session_id: req.delegated_session_id,
                        signer_mode: None,
                        execution_constraints: None,
                        provider_quote: None,
                        prepared_execution_cache: None,
                        retry_attempt: 0,
                    },
                )
                .await
            }
            AssetPairKind::StmToSol { token_mint } => {
                self.swap(
                    user,
                    CanonicalSwapRequest {
                        token_mint,
                        side: CanonicalTradeSide::Sell,
                        input_mint: req.input_mint,
                        output_mint: req.output_mint,
                        amount_in: req.amount_in,
                        minimum_out: req.minimum_out,
                        slippage_bps: req.slippage_bps,
                        slippage_explicit: req.slippage_explicit,
                        priority_fee: req.priority_fee,
                        idempotency_key: req.idempotency_key,
                        quote_id: req.quote_id,
                        route_fingerprint: req.route_fingerprint,
                        quote_valid_until: req.quote_valid_until,
                        allow_server_reroute: req.allow_server_reroute,
                        prepared_intent_id: req.prepared_intent_id,
                        delegated_session_id: req.delegated_session_id,
                        signer_mode: None,
                        execution_constraints: None,
                        provider_quote: None,
                        prepared_execution_cache: None,
                        retry_attempt: 0,
                    },
                )
                .await
            }
            AssetPairKind::UsdcToStm { token_mint } => {
                self.enqueue_atomic_composite_buy(user, req, token_mint)
                    .await
            }
            AssetPairKind::StmToUsdc { token_mint } => {
                self.enqueue_composite_swap(user, req, token_mint, CanonicalTradeSide::Sell)
                    .await
            }
        }
    }

    async fn load_existing_confirmation_payload(
        trading_cache: &cache::TradingCache,
        order_id: &str,
        signature: Option<&str>,
    ) -> Option<PendingTradePayload> {
        let existing = trading_cache
            .get_pending_trade_payload_by_id(order_id)
            .await
            .ok()
            .flatten();
        let existing = match existing {
            Some(existing) => Some(existing),
            None => {
                let Some(signature) = signature else {
                    return None;
                };
                trading_cache
                    .get_pending_trade_payload_by_id(signature)
                    .await
                    .ok()
                    .flatten()
            }
        }?;
        serde_json::from_value(existing).ok()
    }

    fn merge_confirmation_tracking_metadata(
        payload: &mut PendingTradePayload,
        existing: Option<&PendingTradePayload>,
    ) {
        if let Some(existing) = existing {
            if payload.confirmation_registered_at_ms.is_none() {
                payload.confirmation_registered_at_ms = existing.confirmation_registered_at_ms;
            }
            if payload.pending_published_at_ms.is_none() {
                payload.pending_published_at_ms = existing.pending_published_at_ms;
            }
            if payload.requested_rail.is_none() {
                payload.requested_rail = existing.requested_rail.clone();
            }
            if payload.accepted_rail.is_none() {
                payload.accepted_rail = existing.accepted_rail.clone();
            }
            if payload.fee_policy_label.is_none() {
                payload.fee_policy_label = existing.fee_policy_label.clone();
            }
            if payload.compute_priority_fee_micro_lamports.is_none() {
                payload.compute_priority_fee_micro_lamports =
                    existing.compute_priority_fee_micro_lamports;
            }
            if payload.jito_tip_lamports.is_none() {
                payload.jito_tip_lamports = existing.jito_tip_lamports;
            }
            if payload.optimistic_state.is_none() {
                payload.optimistic_state = existing.optimistic_state.clone();
            }
            if payload.jito_bundle_id.is_none() {
                payload.jito_bundle_id = existing.jito_bundle_id.clone();
            }
            if payload.jito_accepted_at_ms.is_none() {
                payload.jito_accepted_at_ms = existing.jito_accepted_at_ms;
            }
            if payload.jito_retry_count.is_none() {
                payload.jito_retry_count = existing.jito_retry_count;
            }
            if payload.jito_retry_reasons.is_none() {
                payload.jito_retry_reasons = existing.jito_retry_reasons.clone();
            }
            if payload.optimistic_applied_at_ms.is_none() {
                payload.optimistic_applied_at_ms = existing.optimistic_applied_at_ms;
            }
            if payload.optimistic_reverted_at_ms.is_none() {
                payload.optimistic_reverted_at_ms = existing.optimistic_reverted_at_ms;
            }
            if payload.final_truth_source.is_none() {
                payload.final_truth_source = existing.final_truth_source.clone();
            }
            if payload.final_truth_at_ms.is_none() {
                payload.final_truth_at_ms = existing.final_truth_at_ms;
            }
        }
    }

    async fn store_confirmation_payload(
        trading_cache: &cache::TradingCache,
        payload: &PendingTradePayload,
    ) {
        let Ok(payload_json) = serde_json::to_value(payload) else {
            return;
        };
        let ttl = pending_payload_ttl_secs();
        let _ = trading_cache
            .store_pending_trade_payload_by_id(&payload.order_id, &payload_json, ttl)
            .await;
        if let Some(signature) = payload.signature.as_deref() {
            let _ = trading_cache
                .store_pending_trade_payload_by_id(signature, &payload_json, ttl)
                .await;
        }
    }

    async fn register_confirmation_tracking_payload(
        trading_cache: &cache::TradingCache,
        confirmation_source: Option<Arc<dyn TradeConfirmationSource>>,
        payload: &PendingTradePayload,
        registration_source: &str,
    ) {
        let Some(signature) = payload.signature.as_deref() else {
            return;
        };

        let existing = Self::load_existing_confirmation_payload(
            trading_cache,
            &payload.order_id,
            Some(signature),
        )
        .await;
        if let Some(existing_payload) = existing.as_ref() {
            if existing_payload.signature.as_deref() != Some(signature)
                && existing_payload.pending_published_at_ms.is_none()
            {
                if let Some(stale_signature) = existing_payload.signature.as_deref() {
                    let _ = trading_cache
                        .remove_pending_trade_payload_by_id(stale_signature)
                        .await;
                    let _ = trading_cache
                        .remove_pending_signature(stale_signature)
                        .await;
                }
            }
        }

        let mut merged_payload = payload.clone();
        Self::merge_confirmation_tracking_metadata(&mut merged_payload, existing.as_ref());
        let registered_at_ms = merged_payload
            .confirmation_registered_at_ms
            .unwrap_or_else(|| Utc::now().timestamp_millis());
        merged_payload.confirmation_registered_at_ms = Some(registered_at_ms);

        Self::store_confirmation_payload(trading_cache, &merged_payload).await;
        let flow_family = merged_payload
            .execution_constraints
            .as_ref()
            .and_then(flow_family_from_execution_constraints);
        let confirmation_shard = merged_payload
            .execution_constraints
            .as_ref()
            .and_then(confirmation_shard_from_execution_constraints)
            .or_else(|| {
                merged_payload
                    .execution_constraints
                    .as_ref()
                    .and_then(submit_shard_from_execution_constraints)
            });
        let pending_registry_result = match (flow_family.as_deref(), confirmation_shard) {
            (Some(flow_family), Some(shard)) => {
                trading_cache
                    .add_pending_signature_with_retention_for_family(
                        signature,
                        registered_at_ms,
                        pending_signature_retention_secs(),
                        flow_family,
                        shard,
                    )
                    .await
            }
            _ => {
                trading_cache
                    .add_pending_signature_with_retention(
                        signature,
                        registered_at_ms,
                        pending_signature_retention_secs(),
                    )
                    .await
            }
        };
        let _ = pending_registry_result;
        if let Some(source) = confirmation_source {
            source.register_signatures(&[signature.to_string()]).await;
            if !merged_payload.wallet_address.is_empty() {
                source
                    .register_wallets(&[merged_payload.wallet_address.clone()])
                    .await;
            }
        }

        trade_latency::update_v2_order_trace(
            Some(trading_cache),
            &merged_payload.order_id,
            |trace| {
                trace
                    .order_id
                    .get_or_insert(merged_payload.order_id.clone());
                trace.signature = Some(signature.to_string());
                trace
                    .token_mint
                    .get_or_insert(merged_payload.token_mint.clone());
                trace
                    .confirmation_registered_at_ms
                    .get_or_insert(registered_at_ms);
                trace
                    .confirmation_registration_source
                    .get_or_insert(registration_source.to_string());
                trace.confirmation_registered_before_rpc_send = Some(
                    trace
                        .rpc_sent_at_ms
                        .map(|rpc_sent_at_ms| registered_at_ms <= rpc_sent_at_ms)
                        .unwrap_or(true),
                );
                if trace.effective_signer_mode.is_none() {
                    trace.effective_signer_mode = merged_payload.effective_signer_mode.clone();
                }
                if trace.signer_fallback_to_privy.is_none() {
                    trace.signer_fallback_to_privy = merged_payload.fallback_to_privy;
                }
                if trace.signer_fallback_reason.is_none() {
                    trace.signer_fallback_reason = merged_payload.fallback_reason.clone();
                }
            },
        )
        .await;
        trade_latency::mirror_v2_order_trace_to_signature(
            Some(trading_cache),
            &merged_payload.order_id,
            signature,
        )
        .await;
    }

    async fn publish_pending_confirmation_payload(
        trading_cache: &cache::TradingCache,
        confirmation_source: Option<Arc<dyn TradeConfirmationSource>>,
        payload: &PendingTradePayload,
    ) {
        let Some(signature) = payload.signature.as_deref() else {
            return;
        };

        let existing = Self::load_existing_confirmation_payload(
            trading_cache,
            &payload.order_id,
            Some(signature),
        )
        .await;
        let mut merged_payload = payload.clone();
        Self::merge_confirmation_tracking_metadata(&mut merged_payload, existing.as_ref());
        if merged_payload.confirmation_registered_at_ms.is_none() {
            merged_payload.confirmation_registered_at_ms = Some(Utc::now().timestamp_millis());
        }
        let pending_published_at_ms = merged_payload
            .pending_published_at_ms
            .unwrap_or_else(|| Utc::now().timestamp_millis());
        merged_payload.pending_published_at_ms = Some(pending_published_at_ms);

        Self::register_confirmation_tracking_payload(
            trading_cache,
            confirmation_source,
            &merged_payload,
            "pending_transition",
        )
        .await;
        Self::store_confirmation_payload(trading_cache, &merged_payload).await;

        let _ = trading_cache
            .remove_queued_order(&merged_payload.order_id)
            .await;
        trade_latency::update_v2_order_trace(
            Some(trading_cache),
            &merged_payload.order_id,
            |trace| {
                trace.pending_recorded_at_ms = Some(pending_published_at_ms);
                trace.pending_source = Some("user_ws".to_string());
            },
        )
        .await;
        trade_latency::mirror_v2_order_trace_to_signature(
            Some(trading_cache),
            &merged_payload.order_id,
            signature,
        )
        .await;
    }

    pub async fn quote(
        &self,
        req: CanonicalQuoteRequest,
    ) -> Result<CanonicalQuoteResponse, AppError> {
        self.quote_with_user_internal(None, req, true).await
    }

    pub async fn quote_with_user(
        &self,
        user: Option<&TradingUser>,
        req: CanonicalQuoteRequest,
    ) -> Result<CanonicalQuoteResponse, AppError> {
        self.quote_with_user_internal(user, req, true).await
    }

    async fn quote_with_user_internal(
        &self,
        user: Option<&TradingUser>,
        req: CanonicalQuoteRequest,
        apply_jupiter_swap_fee: bool,
    ) -> Result<CanonicalQuoteResponse, AppError> {
        let (policy, resolved_adapter) = self.resolve_policy_and_adapter(&req.token_mint).await?;
        let adapter = resolved_adapter;
        let fee_plan =
            if apply_jupiter_swap_fee && jupiter_swap_fee_applies_to_adapter(adapter.kind()) {
                maybe_plan_jupiter_swap_fee(&req.amount_in, &quote_input_mint_for_request(&req))?
            } else {
                None
            };
        let mut effective_req = req.clone();
        if let Some(fee_plan) = fee_plan.as_ref() {
            effective_req.amount_in = fee_plan.net_amount_in.clone();
        }

        let mut quote = adapter.quote(user, &effective_req).await?;
        let token_decimals = token_decimals_from_policy(policy.decimals);
        if let Some(fee_plan) = fee_plan.as_ref() {
            apply_jupiter_swap_fee_to_quote_response(&mut quote, fee_plan);
        }
        quote.input_amount_ui = format_amount_ui(
            &quote.input_amount,
            input_decimals_for_side(req.side, token_decimals),
        );
        quote.expected_output_ui = format_amount_ui(
            &quote.output_amount,
            output_decimals_for_side(req.side, token_decimals),
        );
        quote.minimum_output_ui = format_amount_ui(
            &quote.minimum_out,
            output_decimals_for_side(req.side, token_decimals),
        );
        quote.token_decimals = token_decimals;
        quote.quote_asset_decimals = 9;
        Ok(quote)
    }

    pub async fn swap(
        &self,
        user: &TradingUser,
        mut req: CanonicalSwapRequest,
    ) -> Result<CanonicalSwapSubmitResponse, AppError> {
        if !redpanda_submit_enabled() {
            return Err(AppError::ServiceUnavailable(
                "Canonical v2 submit requires the Redpanda execution backbone".into(),
            ));
        }
        if !broker_projection_enabled() {
            return Err(AppError::ServiceUnavailable(
                "Canonical v2 submit requires the broker projection worker".into(),
            ));
        }
        if broker_first_submit_required() && !async_submit_enabled() {
            return Err(AppError::ServiceUnavailable(
                "Canonical v2 submit requires async broker-backed submit outside local".into(),
            ));
        }

        if !req.allow_server_reroute {
            if req.quote_id.is_none()
                || req.route_fingerprint.is_none()
                || req.quote_valid_until.is_none()
            {
                return Err(AppError::BadRequest(
                    "strict swap requires quote_id, route_fingerprint, and quote_valid_until or allow_server_reroute=true"
                        .into(),
                ));
            }
        }

        enforce_server_wallet(user)?;

        let async_submit = async_submit_enabled();
        let idempotency_cache_key = req
            .idempotency_key
            .as_ref()
            .map(|key| format!("idem:{}:{}", user.user_id, key));
        let idempotency_lock_key = idempotency_cache_key
            .as_ref()
            .map(|key| format!("{key}:lock"));

        if async_submit {
            if let (Some(trading_cache), Some(cache_key)) = (
                self.context.trading_cache.as_deref(),
                idempotency_cache_key.as_deref(),
            ) {
                if let Some(existing) = trading_cache
                    .get_idempotent_result(cache_key)
                    .await
                    .map_err(|e| {
                        AppError::Internal(format!("Failed to load idempotent response: {e}"))
                    })?
                {
                    let response = serde_json::from_value(existing).map_err(|e| {
                        AppError::Internal(format!(
                            "Failed to deserialize idempotent response: {e}"
                        ))
                    })?;
                    return Ok(response);
                }
            }
        }

        if let Some(ref idem_key) = req.idempotency_key {
            if let Some(existing) = self
                .trade_v2_queries
                .get_order_by_user_idempotency(user.user_id, idem_key)
                .await
                .map_err(|e| AppError::Internal(format!("Failed to load idempotent order: {e}")))?
            {
                return Ok(Self::submit_response_from_order(existing));
            }
        }

        let mut idempotency_lock_acquired = false;
        if async_submit {
            if let (Some(trading_cache), Some(lock_key)) = (
                self.context.trading_cache.as_deref(),
                idempotency_lock_key.as_deref(),
            ) {
                let acquired = trading_cache
                    .try_acquire_idempotency_lock(
                        lock_key,
                        std::time::Duration::from_secs(pending_payload_ttl_secs().max(60)),
                    )
                    .await
                    .map_err(|e| {
                        AppError::TradingProtectionUnavailable(format!(
                            "Idempotency reservation unavailable: {e}"
                        ))
                    })?;
                if !acquired {
                    return Err(AppError::Conflict(
                        "Duplicate request in progress for this idempotency_key. Retry shortly."
                            .into(),
                    ));
                }
                idempotency_lock_acquired = true;
            }
        }

        let composite_plan = req
            .execution_constraints
            .as_ref()
            .and_then(|value| value.get("composite_plan"))
            .cloned()
            .and_then(|value| serde_json::from_value::<CompositeExecutionPlan>(value).ok());
        let (policy, resolved_adapter) = self.resolve_policy_and_adapter(&req.token_mint).await?;
        let adapter_kind = match composite_plan.as_ref().map(|plan| &plan.route_type) {
            Some(TradeRouteType::CompositeAtomic) => TradeAdapterKind::CompositeAtomic,
            Some(TradeRouteType::Composite) => TradeAdapterKind::CompositeSequential,
            _ => resolved_adapter.kind(),
        };
        let adapter = match adapter_kind {
            TradeAdapterKind::CompositeAtomic => self.composite_atomic_adapter.clone(),
            _ => resolved_adapter.clone(),
        };
        let jupiter_fee_plan = if jupiter_swap_fee_applies_to_adapter(adapter_kind) {
            maybe_plan_jupiter_swap_fee(&req.amount_in, &canonicalize_trade_mint(&req.input_mint))?
        } else {
            None
        };
        let slippage_explicit = req.slippage_bps.is_some();
        let priority_fee_explicit = req.priority_fee.is_some();
        req.slippage_bps = Some(effective_slippage_bps(req.slippage_bps));
        req.priority_fee = effective_priority_fee_for_adapter(adapter_kind, req.priority_fee);
        crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
            "v2",
            if slippage_explicit {
                "slippage_requested"
            } else {
                "slippage_defaulted"
            },
            1,
        );
        crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
            "v2",
            if priority_fee_explicit {
                "priority_fee_requested"
            } else {
                "priority_fee_defaulted"
            },
            1,
        );
        crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
            "v2",
            &format!(
                "priority_fee_policy_{}",
                priority_fee_policy_for_adapter(adapter_kind)
            ),
            1,
        );

        let mut traced_expected_out: Option<String> = None;
        if !req.allow_server_reroute && req.provider_quote.is_none() {
            if let (Some(trading_cache), Some(quote_id)) = (
                self.context.trading_cache.as_deref(),
                req.quote_id.as_deref(),
            ) {
                if let Ok(Some(trace)) = trade_latency::load_trade_latency_trace(
                    trading_cache,
                    &trade_latency::v2_quote_trace_key(quote_id),
                )
                .await
                {
                    if trace.route_fingerprint.as_deref() == req.route_fingerprint.as_deref() {
                        traced_expected_out = trace.expected_out.clone();
                        req.provider_quote = trace.provider_quote;
                    }
                }
            }
        }

        let quote_req = CanonicalQuoteRequest {
            token_mint: req.token_mint.clone(),
            side: req.side,
            amount_in: jupiter_fee_plan
                .as_ref()
                .map(|plan| plan.net_amount_in.clone())
                .unwrap_or_else(|| req.amount_in.clone()),
            slippage_bps: effective_slippage_bps(req.slippage_bps),
            slippage_explicit: req.slippage_explicit,
        };
        let fresh_quote = if composite_plan.is_some() {
            if req.allow_server_reroute {
                Some(
                    self.quote_asset_pair(
                        Some(user),
                        AssetPairQuoteRequest {
                            input_mint: req.input_mint.clone(),
                            output_mint: req.output_mint.clone(),
                            amount_in: req.amount_in.clone(),
                            slippage_bps: effective_slippage_bps(req.slippage_bps),
                            slippage_explicit: req.slippage_explicit,
                        },
                    )
                    .await?,
                )
            } else {
                None
            }
        } else if !req.allow_server_reroute && req.provider_quote.is_some() {
            None
        } else {
            Some(adapter.quote(Some(user), &quote_req).await?)
        };

        let effective_strict_route_fingerprint = fresh_quote
            .as_ref()
            .map(|quote| quote.route_fingerprint.as_str())
            .or(req.route_fingerprint.as_deref())
            .unwrap_or_default();
        validate_strict_quote(
            req.allow_server_reroute,
            req.route_fingerprint.as_deref(),
            req.quote_valid_until,
            effective_strict_route_fingerprint,
        )?;

        let effective_quote_id = fresh_quote
            .as_ref()
            .map(|quote| quote.quote_id.clone())
            .or_else(|| req.quote_id.clone())
            .ok_or_else(|| AppError::BadRequest("strict swap requires quote_id".into()))?;
        let effective_route_fingerprint = fresh_quote
            .as_ref()
            .map(|quote| quote.route_fingerprint.clone())
            .or_else(|| req.route_fingerprint.clone())
            .ok_or_else(|| AppError::BadRequest("strict swap requires route_fingerprint".into()))?;
        let effective_valid_until = fresh_quote
            .as_ref()
            .map(|quote| quote.valid_until)
            .or(req.quote_valid_until)
            .ok_or_else(|| AppError::BadRequest("strict swap requires quote_valid_until".into()))?;
        let effective_fee_breakdown = merge_jupiter_swap_fee_into_fee_breakdown(
            fresh_quote
                .as_ref()
                .map(|quote| quote.fee_breakdown.clone())
                .unwrap_or_else(|| json!({"network": "0", "provider": "0", "platform": "0"})),
            jupiter_fee_plan.as_ref(),
        );
        let mut effective_execution_constraints = if let Some(quote) = fresh_quote.as_ref() {
            persist_execution_constraints(
                quote.execution_constraints.clone(),
                quote.provider_quote.clone(),
            )
        } else {
            persist_execution_constraints(
                req.execution_constraints.clone().unwrap_or_else(|| {
                    json!({
                        "slippage_bps": quote_req.slippage_bps,
                        "deadline_ms": effective_valid_until,
                        "expected_out": traced_expected_out,
                    })
                }),
                req.provider_quote.clone(),
            )
        };
        effective_execution_constraints = merge_jupiter_swap_fee_into_execution_constraints(
            effective_execution_constraints,
            jupiter_fee_plan.as_ref(),
        );
        effective_execution_constraints = enrich_execution_constraints(
            adapter_kind,
            effective_execution_constraints,
            effective_slippage_bps(req.slippage_bps),
            req.priority_fee,
        );
        effective_execution_constraints = persist_prepared_execution_cache(
            effective_execution_constraints,
            req.prepared_execution_cache.clone(),
        );
        if let Some(signer_mode) = req.signer_mode {
            if let Some(object) = effective_execution_constraints.as_object_mut() {
                object.insert(
                    "requested_signer_mode".to_string(),
                    Value::String(signer_mode.as_str().to_string()),
                );
            }
        }
        if let Some(server_wallet_address) = user
            .server_wallet_address
            .clone()
            .filter(|value| !value.is_empty())
        {
            if let Some(object) = effective_execution_constraints.as_object_mut() {
                object.insert(
                    "server_wallet_address".to_string(),
                    Value::String(server_wallet_address),
                );
            } else {
                effective_execution_constraints = json!({
                    "server_wallet_address": server_wallet_address,
                });
            }
        }
        if let Some(server_wallet_id) = user
            .server_wallet_id
            .clone()
            .filter(|value| !value.is_empty())
        {
            if let Some(object) = effective_execution_constraints.as_object_mut() {
                object.insert(
                    "server_wallet_id".to_string(),
                    Value::String(server_wallet_id),
                );
            }
        }

        let order_id = Uuid::new_v4();
        let amount_in_dec = req
            .amount_in
            .parse::<u128>()
            .ok()
            .map(|value| value.to_decimal())
            .ok_or_else(|| AppError::BadRequest("Invalid amount_in format".into()))?;
        let strict_expected_out = resolve_strict_expected_out(
            fresh_quote.as_ref(),
            &effective_execution_constraints,
            traced_expected_out.as_deref(),
            req.provider_quote.as_ref(),
        );
        let minimum_out_validation = reconcile_requested_minimum_out(
            req.slippage_bps,
            req.allow_server_reroute,
            &req.minimum_out,
            strict_expected_out
                .as_ref()
                .map(|resolved| resolved.value.as_str()),
        )?;
        let requested_minimum_out = req.minimum_out.clone();
        req.minimum_out = minimum_out_validation.effective_minimum_out.clone();
        if minimum_out_validation.reconciled {
            let expected_out_source = strict_expected_out
                .as_ref()
                .map(|resolved| resolved.source.as_str())
                .unwrap_or("unknown");
            tracing::info!(
                requested_minimum_out = %requested_minimum_out,
                canonical_minimum_out = %req.minimum_out,
                quote_id = %effective_quote_id,
                route_fingerprint = %effective_route_fingerprint,
                expected_out_source,
                "Reconciled strict swap minimum_out from slippage_bps"
            );
            crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
                "v2",
                &format!("strict_minimum_out_reconciled_{expected_out_source}"),
                1,
            );
        }
        let minimum_out_dec = req
            .minimum_out
            .parse::<u128>()
            .ok()
            .map(|value| value.to_decimal())
            .ok_or_else(|| AppError::BadRequest("Invalid minimum_out format".into()))?;
        let market_profile = build_market_profile(
            Some(&policy),
            adapter.kind() == TradeAdapterKind::PumpStm,
            &majors_allowlist_from_env(),
            &owned_read_majors_allowlist_from_env(),
            &req.token_mint,
        );
        let is_hot_market = market_profile.execution_tier.eq_ignore_ascii_case("hot");
        let flow_family = flow_family_from_routing(
            adapter_kind.as_str(),
            adapter_kind.provider(),
            is_hot_market,
        );
        let (route_input_mint, route_output_mint) = composite_plan
            .as_ref()
            .map(|plan| (plan.input_mint.clone(), plan.output_mint.clone()))
            .unwrap_or_else(|| match req.side {
                CanonicalTradeSide::Buy => (SOL_MINT_STR.to_string(), req.token_mint.clone()),
                CanonicalTradeSide::Sell => (req.token_mint.clone(), SOL_MINT_STR.to_string()),
            });
        let submit_shard = flow_family.infer_submit_shard(
            &req.token_mint,
            Some(&route_input_mint),
            Some(&route_output_mint),
        );
        if let Some(object) = effective_execution_constraints.as_object_mut() {
            object.insert("is_hot".to_string(), Value::Bool(is_hot_market));
            object.insert(
                "market_mode".to_string(),
                Value::String(market_profile.market_mode.clone()),
            );
            object.insert(
                "execution_tier".to_string(),
                Value::String(market_profile.execution_tier.clone()),
            );
            object.insert(
                "execution_provider".to_string(),
                Value::String(market_profile.execution_provider.clone()),
            );
            object.insert(
                "flow_family".to_string(),
                Value::String(flow_family.as_str().to_string()),
            );
            object.insert(
                "submit_shard".to_string(),
                Value::from(u64::from(submit_shard)),
            );
            object.insert(
                "confirmation_shard".to_string(),
                Value::from(u64::from(submit_shard)),
            );
            object.insert(
                "input_mint".to_string(),
                Value::String(route_input_mint.clone()),
            );
            object.insert(
                "output_mint".to_string(),
                Value::String(route_output_mint.clone()),
            );
        } else {
            effective_execution_constraints = json!({
                "is_hot": is_hot_market,
                "market_mode": market_profile.market_mode,
                "execution_tier": market_profile.execution_tier,
                "execution_provider": market_profile.execution_provider,
                "flow_family": flow_family.as_str(),
                "submit_shard": submit_shard,
                "confirmation_shard": submit_shard,
                "input_mint": route_input_mint,
                "output_mint": route_output_mint,
            });
        }

        let create_params = CreateTradeOrderV2Params {
            order_id,
            user_id: user.user_id,
            idempotency_key: req.idempotency_key.clone(),
            token_mint: req.token_mint.clone(),
            side: req.side.as_str().to_string(),
            amount_in: amount_in_dec,
            minimum_out: minimum_out_dec,
            expected_out: fresh_quote
                .as_ref()
                .map(|quote| parse_raw_decimal(&quote.output_amount))
                .transpose()?
                .or_else(|| {
                    strict_expected_out
                        .as_ref()
                        .and_then(|resolved| parse_raw_decimal(&resolved.value).ok())
                })
                .or_else(|| {
                    parse_provider_expected_out(req.provider_quote.as_ref())
                        .ok()
                        .flatten()
                }),
            status: "queued".to_string(),
            adapter: adapter_kind.as_str().to_string(),
            provider: adapter_kind.provider().to_string(),
            quote_id: Some(effective_quote_id),
            route_fingerprint: Some(effective_route_fingerprint),
            valid_until_ms: Some(effective_valid_until),
            token_decimals: Some(token_decimals_from_policy(policy.decimals) as i16),
            quote_asset_decimals: composite_plan
                .as_ref()
                .map(|plan| {
                    let token_decimals = token_decimals_from_policy(policy.decimals);
                    let input_decimals = trade_decimals_for_mint(&plan.input_mint, token_decimals);
                    let output_decimals =
                        trade_decimals_for_mint(&plan.output_mint, token_decimals);
                    quote_asset_decimals_for_route(req.side, input_decimals, output_decimals) as i16
                })
                .unwrap_or(9),
            fee_breakdown: effective_fee_breakdown,
            execution_constraints: effective_execution_constraints,
            policy_snapshot: json!({
                "tradability_status": policy.tradability_status,
                "risk_flags": policy.risk_flags,
                "provider_flags": policy.provider_flags,
                "source": policy.source,
                "decimals": policy.decimals,
            }),
        };

        let queued_created_at_ms = Utc::now().timestamp_millis();
        let mut outboxes = vec![db::CreateTradeOutboxParams {
            topic: "trade.order.lifecycle".to_string(),
            payload: json!({
                "order_id": order_id,
                "user_id": user.user_id,
                "status": "queued",
                "token_mint": req.token_mint,
                "side": req.side.as_str(),
                "amount_in": req.amount_in,
                "minimum_out": req.minimum_out,
                "expected_out": strict_expected_out
                    .as_ref()
                    .map(|resolved| resolved.value.clone()),
                "actual_out": Value::Null,
                "token_decimals": token_decimals_from_policy(policy.decimals),
                "quote_asset_decimals": 9u8,
                "adapter": adapter_kind.as_str(),
                "provider": adapter_kind.provider(),
                "lifecycle_seq": 1u64,
                "signature": Value::Null,
                "error_class": Value::Null,
                "retryable": Value::Null,
                "unsupported_reason": Value::Null,
                "error_message": Value::Null,
                "created_at": queued_created_at_ms,
                "confirmed_at": Value::Null,
            }),
        }];
        let server_wallet_id = user
            .server_wallet_id
            .as_ref()
            .ok_or_else(|| AppError::Forbidden("Server wallet not configured".into()))?;
        let server_wallet_address = user
            .server_wallet_address
            .as_ref()
            .ok_or_else(|| AppError::Forbidden("Server wallet address not configured".into()))?;
        let submit_requested = TradeSubmitRequestedEvent {
            event_id: Uuid::new_v4(),
            order_id,
            user_id: user.user_id,
            token_mint: req.token_mint.clone(),
            input_mint: Some(route_input_mint.clone()),
            output_mint: Some(route_output_mint.clone()),
            side: req.side.as_str().to_string(),
            adapter: adapter_kind.as_str().to_string(),
            provider: adapter_kind.provider().to_string(),
            server_wallet_id: server_wallet_id.clone(),
            server_wallet_address: server_wallet_address.clone(),
            priority_fee: req.priority_fee,
            allow_server_reroute: req.allow_server_reroute,
            is_hot: is_hot_market,
            flow_family,
            submit_shard,
            submit_source: if async_submit {
                "api_enqueue".to_string()
            } else {
                "outbox_relay".to_string()
            },
            attempt: 0,
            created_at_ms: queued_created_at_ms,
            enqueued_at_ms: queued_created_at_ms,
            create_order: if async_submit {
                Some(Self::queued_create_payload_from_params(&create_params))
            } else {
                None
            },
        };

        if async_submit {
            let response = Self::submit_response_from_create_params(&create_params);
            let pending_payload = Self::pending_trade_payload_from_create_params(
                user,
                &create_params,
                queued_created_at_ms,
                req.priority_fee,
            )?;

            if let Err(error) = self
                .track_pending_payload_for_async_submit(&pending_payload)
                .await
            {
                self.release_async_submit_idempotency_lock(
                    idempotency_lock_acquired,
                    idempotency_lock_key.as_deref(),
                );
                return Err(error);
            }

            if let Err(error) = self
                .enqueue_submit_requested(
                    &market_profile,
                    adapter_kind.as_str(),
                    submit_requested.clone(),
                )
                .await
            {
                self.cleanup_queued_trade_tracking(user.user_id, order_id);
                self.release_async_submit_idempotency_lock(
                    idempotency_lock_acquired,
                    idempotency_lock_key.as_deref(),
                );
                return Err(error);
            }

            if let Some(trading_cache) = self.context.trading_cache.as_deref() {
                if let Some(cache_key) = idempotency_cache_key.as_deref() {
                    if let Ok(response_json) = serde_json::to_value(&response) {
                        let _ = trading_cache
                            .set_idempotent_result(
                                cache_key,
                                &response_json,
                                std::time::Duration::from_secs(pending_payload_ttl_secs().max(60)),
                            )
                            .await;
                    }
                }
            }

            trade_latency::update_v2_order_trace(
                self.context.trading_cache.as_deref(),
                &order_id.to_string(),
                |trace| {
                    trace.cluster = market_profile
                        .execution_cluster()
                        .map(|cluster| cluster.as_str().to_string());
                },
            )
            .await;

            return Ok(response);
        }

        outboxes.push(db::CreateTradeOutboxParams {
            topic: TRADE_SUBMIT_REQUESTED_TOPIC.to_string(),
            payload: serde_json::to_value(&submit_requested).map_err(|e| {
                AppError::Internal(format!("Failed to serialize submit requested event: {e}"))
            })?,
        });

        let queued_order = self
            .trade_v2_queries
            .create_order_with_event_and_outboxes(
                create_params,
                json!({"state": "queued"}),
                outboxes,
            )
            .await
            .map_err(|e| AppError::Internal(format!("Failed to create trade order: {e}")))?;

        if let Err(err) = self
            .track_queued_trade_for_submit(user, &queued_order, req.priority_fee)
            .await
        {
            let _ = self
                .transition_failed_order(
                    &queued_order,
                    "queue_unavailable".to_string(),
                    true,
                    err.to_string(),
                )
                .await;
            self.cleanup_queued_trade_tracking(user.user_id, order_id);
            return Err(err);
        }

        if self.hot_execution_gateway.can_dispatch_fast_lane(
            &market_profile.market_mode,
            &market_profile.execution_tier,
            adapter_kind.as_str(),
        ) {
            self.hot_execution_gateway
                .dispatch_hot_submit(submit_requested.clone());
        }

        trade_latency::update_v2_order_trace(
            self.context.trading_cache.as_deref(),
            &queued_order.order_id.to_string(),
            |trace| {
                trace.cluster = market_profile
                    .execution_cluster()
                    .map(|cluster| cluster.as_str().to_string());
            },
        )
        .await;

        Ok(Self::submit_response_from_order(queued_order))
    }

    pub async fn status(
        &self,
        user_id: Uuid,
        order_id: Uuid,
    ) -> Result<CanonicalStatusResponse, AppError> {
        let cached_payload = self
            .cached_trade_payload_from_cache(user_id, order_id)
            .await?;
        let trace_payload = self
            .cached_trade_payload_from_latency_trace(user_id, order_id)
            .await?;
        let preferred_terminal_payload = cached_payload
            .as_ref()
            .filter(|payload| Self::payload_is_terminal(payload))
            .or_else(|| {
                trace_payload
                    .as_ref()
                    .filter(|payload| Self::payload_is_terminal(payload))
            });
        let preferred_fallback_payload = preferred_terminal_payload
            .or(cached_payload.as_ref())
            .or(trace_payload.as_ref());
        let mut order = match self
            .trade_v2_queries
            .get_order_for_user(user_id, order_id)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to fetch order status: {e}")))?
        {
            Some(order) => order,
            None => {
                if let Some(payload) = preferred_fallback_payload {
                    crate::metrics::trading_lifecycle_metrics()
                        .record_status_missing_projected_row();
                    if Self::payload_is_terminal(payload) {
                        crate::metrics::trading_lifecycle_metrics()
                            .record_synthetic_terminal_status_served();
                    } else {
                        crate::metrics::trading_lifecycle_metrics()
                            .record_synthetic_pending_status_served();
                    }
                    let mut response = Self::status_response_from_cached_payload(payload);
                    self.enrich_status_response_from_latency_trace(&mut response)
                        .await;
                    return Ok(response);
                }
                return Err(AppError::NotFound("Trade not found".into()));
            }
        };

        if !broker_projection_enabled() && order.status == "pending" {
            if let Some(signature) = order.signature.clone() {
                self.maybe_reconcile_pending_status_from_chain(&order, &signature)
                    .await?;
                order = self
                    .trade_v2_queries
                    .get_order_for_user(user_id, order_id)
                    .await
                    .map_err(|e| {
                        AppError::Internal(format!("Failed to refresh order status: {e}"))
                    })?
                    .ok_or_else(|| AppError::NotFound("Trade not found".into()))?;
            }
        }

        if broker_projection_enabled() && order.status == "pending" {
            if let Some(payload) = preferred_terminal_payload {
                if Self::payload_is_terminal(payload) {
                    crate::metrics::trading_lifecycle_metrics()
                        .record_synthetic_terminal_status_served();
                    let mut response = Self::status_response_from_cached_payload(payload);
                    self.enrich_status_response_from_latency_trace(&mut response)
                        .await;
                    return Ok(response);
                }
            }
        }

        if !broker_projection_enabled() && order.status == "confirmed" && order.actual_out.is_none()
        {
            if let Some(signature) = order.signature.clone() {
                if let Some(actual_out) = self
                    .actual_output_from_chain_for_order(&order, &signature)
                    .await
                {
                    order = self
                        .trade_v2_queries
                        .update_actual_out(order.order_id, actual_out)
                        .await
                        .map_err(|e| {
                            AppError::Internal(format!(
                                "Failed to refresh confirmed actual_out: {e}"
                            ))
                        })?
                        .ok_or_else(|| AppError::NotFound("Trade not found".into()))?;
                }
            }
        }

        let mut response = Self::status_response_from_order(order);
        self.enrich_status_response_from_latency_trace(&mut response)
            .await;
        Ok(response)
    }

    fn compose_quote_response(
        &self,
        input_mint: String,
        output_mint: String,
        execution_strategy: TradeExecutionStrategy,
        legs: Vec<CanonicalQuoteResponse>,
        output_amount: String,
        minimum_out: String,
    ) -> CanonicalQuoteResponse {
        let route_fingerprint =
            compute_asset_pair_route_fingerprint(&input_mint, &output_mint, &legs);
        let quote_id = Uuid::new_v4().to_string();
        let first = legs
            .first()
            .cloned()
            .expect("composite quote requires at least one leg");
        let last = legs
            .last()
            .cloned()
            .expect("composite quote requires at least one leg");
        let warnings = first
            .warnings
            .iter()
            .cloned()
            .chain(last.warnings.iter().cloned())
            .collect::<Vec<_>>();
        let mapped_legs = legs
            .into_iter()
            .enumerate()
            .map(|(index, leg)| TradeRouteLegData {
                leg_index: index as u8,
                adapter: leg.adapter.clone(),
                provider: leg.provider.clone(),
                input_mint: leg.input_mint.clone(),
                output_mint: leg.output_mint.clone(),
                input_amount: leg.input_amount.clone(),
                output_amount: leg.output_amount.clone(),
                minimum_out: leg.minimum_out.clone(),
                input_amount_ui: leg.input_amount_ui.clone(),
                expected_output_ui: leg.expected_output_ui.clone(),
                minimum_output_ui: leg.minimum_output_ui.clone(),
                input_decimals: leg.input_decimals,
                output_decimals: leg.output_decimals,
                quote_id: Some(leg.quote_id.clone()),
                route_fingerprint: Some(leg.route_fingerprint.clone()),
                price: Some(leg.price.clone()),
                price_impact_bps: Some(leg.price_impact_bps),
                status: None,
                signature: None,
            })
            .collect::<Vec<_>>();

        CanonicalQuoteResponse {
            quote_id,
            route_fingerprint,
            adapter: "composite_hybrid".to_string(),
            provider: "streamfun+jupiter".to_string(),
            token_mint: if is_sol_mint(&input_mint) || is_usdc_mint(&input_mint) {
                output_mint.clone()
            } else {
                input_mint.clone()
            },
            input_mint,
            output_mint,
            input_decimals: first.input_decimals,
            output_decimals: last.output_decimals,
            route_type: TradeRouteType::Composite,
            execution_strategy: execution_strategy.clone(),
            legs: mapped_legs.clone(),
            input_amount: first.input_amount.clone(),
            output_amount: output_amount.clone(),
            minimum_out: minimum_out.clone(),
            input_amount_ui: first.input_amount_ui.clone(),
            expected_output_ui: last.expected_output_ui.clone(),
            minimum_output_ui: format_amount_ui(&minimum_out, last.output_decimals),
            token_decimals: last.output_decimals,
            quote_asset_decimals: first.input_decimals,
            valid_until: first.valid_until.min(last.valid_until),
            fee_breakdown: json!({
                "legs": [
                    first.fee_breakdown.clone(),
                    last.fee_breakdown.clone()
                ]
            }),
            execution_constraints: json!({
                "route_type": "composite",
                "execution_strategy": execution_strategy,
                "legs": mapped_legs,
                "expected_out": output_amount,
            }),
            warnings,
            price: last.price.clone(),
            price_impact_bps: first.price_impact_bps.saturating_add(last.price_impact_bps),
            provider_quote: None,
        }
    }

    fn compose_atomic_quote_response(
        &self,
        input_mint: String,
        output_mint: String,
        legs: Vec<CanonicalQuoteResponse>,
        output_amount: String,
        minimum_out: String,
    ) -> CanonicalQuoteResponse {
        let mut response = self.compose_quote_response(
            input_mint,
            output_mint,
            TradeExecutionStrategy::AtomicSingleTransaction,
            legs,
            output_amount,
            minimum_out,
        );
        response.adapter = TradeAdapterKind::CompositeAtomic.as_str().to_string();
        response.provider = TradeAdapterKind::CompositeAtomic.provider().to_string();
        response.route_type = TradeRouteType::CompositeAtomic;
        response.execution_constraints = json!({
            "route_type": "composite_atomic",
            "execution_strategy": TradeExecutionStrategy::AtomicSingleTransaction,
            "legs": response.legs.clone(),
            "expected_out": response.output_amount.clone(),
        });
        response
    }

    fn composite_sponsor_config() -> CompositeSponsorConfig {
        CompositeSponsorConfig {
            enabled: std::env::var("TRADING_STM_COMPOSITE_SPONSORED_GAS_ENABLED")
                .map(|value| value.eq_ignore_ascii_case("true"))
                .unwrap_or(false),
            sponsor_wallet_id: std::env::var("TRADING_STM_COMPOSITE_SPONSOR_WALLET_ID")
                .ok()
                .filter(|value| !value.is_empty()),
            sponsor_wallet_address: std::env::var("TRADING_STM_COMPOSITE_SPONSOR_WALLET_ADDRESS")
                .ok()
                .filter(|value| !value.is_empty()),
            min_user_sol_lamports: std::env::var(
                "TRADING_STM_COMPOSITE_SPONSOR_MIN_USER_SOL_LAMPORTS",
            )
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(200_000),
            max_sponsored_lamports: std::env::var("TRADING_STM_COMPOSITE_SPONSOR_MAX_LAMPORTS")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(10_000_000),
            user_token_account_size: std::env::var("TRADING_STM_USER_TOKEN_ACCOUNT_SIZE")
                .ok()
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(73),
            composite_compute_unit_limit: std::env::var("TRADING_STM_COMPOSITE_COMPUTE_UNIT_LIMIT")
                .ok()
                .and_then(|value| value.parse::<u32>().ok())
                .unwrap_or(400_000),
        }
    }

    fn composite_atomic_enabled() -> bool {
        std::env::var("TRADING_STM_COMPOSITE_ATOMIC_ENABLED")
            .map(|value| !value.eq_ignore_ascii_case("false"))
            .unwrap_or(true)
    }

    fn ensure_stream_fun_mainnet_for_composite(&self) -> Result<(), AppError> {
        if self.context.trading_service.stream_fun_use_mainnet() {
            Ok(())
        } else {
            Err(AppError::UnsupportedToken {
                reason: "stream_fun_mainnet_required".to_string(),
            })
        }
    }

    async fn classify_asset_pair(
        &self,
        input_mint: &str,
        output_mint: &str,
    ) -> Result<AssetPairKind, AppError> {
        let input_mint = canonicalize_trade_mint(input_mint);
        let output_mint = canonicalize_trade_mint(output_mint);
        let input_is_sol = is_sol_mint(&input_mint);
        let output_is_sol = is_sol_mint(&output_mint);
        let input_is_usdc = is_usdc_mint(&input_mint);
        let output_is_usdc = is_usdc_mint(&output_mint);

        if input_is_sol && !output_is_sol && !output_is_usdc {
            return Ok(AssetPairKind::SolToStm {
                token_mint: output_mint,
            });
        }
        if output_is_sol && !input_is_sol && !input_is_usdc {
            return Ok(AssetPairKind::StmToSol {
                token_mint: input_mint,
            });
        }
        if input_is_usdc && !output_is_sol && !output_is_usdc {
            return Ok(AssetPairKind::UsdcToStm {
                token_mint: output_mint,
            });
        }
        if output_is_usdc && !input_is_sol && !input_is_usdc {
            return Ok(AssetPairKind::StmToUsdc {
                token_mint: input_mint,
            });
        }

        Err(AppError::UnsupportedToken {
            reason: "unsupported_asset_pair".to_string(),
        })
    }

    async fn enqueue_composite_swap(
        &self,
        user: &TradingUser,
        req: AssetPairSwapRequest,
        token_mint: String,
        side: CanonicalTradeSide,
    ) -> Result<CanonicalSwapSubmitResponse, AppError> {
        if !composite_execution_enabled() {
            return Err(AppError::UnsupportedToken {
                reason: "composite_execution_not_enabled".to_string(),
            });
        }
        self.ensure_stream_fun_mainnet_for_composite()?;
        let execution_strategy = TradeExecutionStrategy::SequentialHybrid;
        let quote = self
            .quote_asset_pair(
                Some(user),
                AssetPairQuoteRequest {
                    input_mint: req.input_mint.clone(),
                    output_mint: req.output_mint.clone(),
                    amount_in: req.amount_in.clone(),
                    slippage_bps: effective_slippage_bps(req.slippage_bps),
                    slippage_explicit: req.slippage_explicit,
                },
            )
            .await?;

        let plan = CompositeExecutionPlan {
            input_mint: req.input_mint.clone(),
            output_mint: req.output_mint.clone(),
            route_type: TradeRouteType::Composite,
            execution_strategy: execution_strategy.clone(),
            legs: quote.legs.clone(),
            aggregate_quote_id: quote.quote_id.clone(),
            aggregate_route_fingerprint: quote.route_fingerprint.clone(),
            inventory_requested: false,
            inventory_eligible: false,
            inventory_reason: None,
            sponsored_gas_eligible: false,
            sponsored_gas_used: false,
            fee_payer_mode: None,
            partial_status: None,
            intermediate_asset_mint: None,
        };

        self.swap(
            user,
            CanonicalSwapRequest {
                token_mint,
                side,
                input_mint: req.input_mint,
                output_mint: req.output_mint,
                amount_in: req.amount_in,
                minimum_out: req.minimum_out,
                slippage_bps: req.slippage_bps,
                slippage_explicit: req.slippage_explicit,
                priority_fee: req.priority_fee,
                idempotency_key: req.idempotency_key,
                quote_id: Some(quote.quote_id),
                route_fingerprint: Some(quote.route_fingerprint),
                quote_valid_until: Some(quote.valid_until),
                allow_server_reroute: req.allow_server_reroute,
                prepared_intent_id: req.prepared_intent_id,
                delegated_session_id: req.delegated_session_id,
                signer_mode: None,
                execution_constraints: Some(merge_composite_execution_constraints(
                    quote.execution_constraints.clone(),
                    plan,
                    None,
                )),
                provider_quote: None,
                prepared_execution_cache: None,
                retry_attempt: 0,
            },
        )
        .await
    }

    async fn enqueue_atomic_composite_buy(
        &self,
        user: &TradingUser,
        req: AssetPairSwapRequest,
        token_mint: String,
    ) -> Result<CanonicalSwapSubmitResponse, AppError> {
        if !Self::composite_atomic_enabled() {
            return Err(AppError::UnsupportedToken {
                reason: "composite_atomic_not_enabled".to_string(),
            });
        }
        self.ensure_stream_fun_mainnet_for_composite()?;

        let sponsor_config = Self::composite_sponsor_config();
        let sponsored_gas_eligible = sponsor_config.enabled
            && sponsor_config.sponsor_wallet_id.is_some()
            && sponsor_config.sponsor_wallet_address.is_some()
            && user.server_wallet_id.is_some()
            && user.server_wallet_address.is_some();
        let mut sponsored_gas_used = false;
        let mut fee_payer_mode = Some("user_wallet".to_string());
        if sponsored_gas_eligible {
            if let Some(server_wallet_address) = user.server_wallet_address.as_deref() {
                if let Ok(server_wallet_pubkey) = Pubkey::from_str(server_wallet_address) {
                    let user_sol_balance = self
                        .context
                        .trading_service
                        .stream_fun_sol_balance(&server_wallet_pubkey)
                        .await
                        .unwrap_or_default();
                    sponsored_gas_used = user_sol_balance < sponsor_config.min_user_sol_lamports;
                    if sponsored_gas_used {
                        fee_payer_mode = Some("sponsor_wallet".to_string());
                    }
                }
            }
        }
        let fee_plan =
            maybe_plan_jupiter_swap_fee(&req.amount_in, &canonicalize_trade_mint(&req.input_mint))?;
        let effective_amount_in = fee_plan
            .as_ref()
            .map(|plan| plan.net_amount_in.clone())
            .unwrap_or_else(|| req.amount_in.clone());

        let usdc_leg = self
            .jupiter_adapter
            .quote(
                Some(user),
                &CanonicalQuoteRequest {
                    token_mint: MAINNET_USDC_MINT_STR.to_string(),
                    side: CanonicalTradeSide::Sell,
                    amount_in: effective_amount_in,
                    slippage_bps: effective_slippage_bps(req.slippage_bps),
                    slippage_explicit: true,
                },
            )
            .await?;
        let stm_leg = self
            .quote_with_user_internal(
                Some(user),
                CanonicalQuoteRequest {
                    token_mint: token_mint.clone(),
                    side: CanonicalTradeSide::Buy,
                    amount_in: usdc_leg.minimum_out.clone(),
                    slippage_bps: effective_slippage_bps(req.slippage_bps),
                    slippage_explicit: req.slippage_explicit,
                },
                false,
            )
            .await?;

        let plan = CompositeExecutionPlan {
            input_mint: req.input_mint.clone(),
            output_mint: req.output_mint.clone(),
            route_type: TradeRouteType::CompositeAtomic,
            execution_strategy: TradeExecutionStrategy::AtomicSingleTransaction,
            legs: vec![
                usdc_leg
                    .legs
                    .first()
                    .cloned()
                    .unwrap_or_else(|| TradeRouteLegData {
                        leg_index: 0,
                        adapter: TradeAdapterKind::Jupiter.as_str().to_string(),
                        provider: TradeAdapterKind::Jupiter.provider().to_string(),
                        input_mint: req.input_mint.clone(),
                        output_mint: SOL_MINT_STR.to_string(),
                        input_amount: req.amount_in.clone(),
                        output_amount: usdc_leg.output_amount.clone(),
                        minimum_out: usdc_leg.minimum_out.clone(),
                        input_amount_ui: usdc_leg.input_amount_ui.clone(),
                        expected_output_ui: usdc_leg.expected_output_ui.clone(),
                        minimum_output_ui: usdc_leg.minimum_output_ui.clone(),
                        input_decimals: usdc_leg.input_decimals,
                        output_decimals: usdc_leg.output_decimals,
                        quote_id: Some(usdc_leg.quote_id.clone()),
                        route_fingerprint: Some(usdc_leg.route_fingerprint.clone()),
                        price: Some(usdc_leg.price.clone()),
                        price_impact_bps: Some(usdc_leg.price_impact_bps),
                        status: None,
                        signature: None,
                    }),
                stm_leg
                    .legs
                    .first()
                    .cloned()
                    .unwrap_or_else(|| TradeRouteLegData {
                        leg_index: 1,
                        adapter: TradeAdapterKind::PumpStm.as_str().to_string(),
                        provider: TradeAdapterKind::PumpStm.provider().to_string(),
                        input_mint: SOL_MINT_STR.to_string(),
                        output_mint: token_mint.clone(),
                        input_amount: usdc_leg.minimum_out.clone(),
                        output_amount: stm_leg.output_amount.clone(),
                        minimum_out: stm_leg.minimum_out.clone(),
                        input_amount_ui: format_amount_ui(&usdc_leg.minimum_out, 9),
                        expected_output_ui: stm_leg.expected_output_ui.clone(),
                        minimum_output_ui: stm_leg.minimum_output_ui.clone(),
                        input_decimals: 9,
                        output_decimals: stm_leg.output_decimals,
                        quote_id: Some(stm_leg.quote_id.clone()),
                        route_fingerprint: Some(stm_leg.route_fingerprint.clone()),
                        price: Some(stm_leg.price.clone()),
                        price_impact_bps: Some(stm_leg.price_impact_bps),
                        status: None,
                        signature: None,
                    }),
            ],
            aggregate_quote_id: stm_leg.quote_id.clone(),
            aggregate_route_fingerprint: compute_asset_pair_route_fingerprint(
                &req.input_mint,
                &req.output_mint,
                &[usdc_leg.clone(), stm_leg.clone()],
            ),
            inventory_requested: false,
            inventory_eligible: false,
            inventory_reason: None,
            sponsored_gas_eligible,
            sponsored_gas_used,
            fee_payer_mode: fee_payer_mode.clone(),
            partial_status: None,
            intermediate_asset_mint: None,
        };

        self.swap(
            user,
            CanonicalSwapRequest {
                token_mint,
                side: CanonicalTradeSide::Buy,
                input_mint: req.input_mint,
                output_mint: req.output_mint,
                amount_in: req.amount_in,
                minimum_out: req.minimum_out,
                slippage_bps: req.slippage_bps,
                slippage_explicit: req.slippage_explicit,
                priority_fee: req.priority_fee,
                idempotency_key: req.idempotency_key,
                quote_id: Some(plan.aggregate_quote_id.clone()),
                route_fingerprint: Some(plan.aggregate_route_fingerprint.clone()),
                quote_valid_until: Some(usdc_leg.valid_until.min(stm_leg.valid_until)),
                allow_server_reroute: req.allow_server_reroute,
                prepared_intent_id: req.prepared_intent_id,
                delegated_session_id: req.delegated_session_id,
                signer_mode: None,
                execution_constraints: Some(merge_composite_execution_constraints(
                    merge_jupiter_swap_fee_into_execution_constraints(
                        stm_leg.execution_constraints.clone(),
                        fee_plan.as_ref(),
                    ),
                    plan,
                    usdc_leg.provider_quote.clone(),
                )),
                provider_quote: None,
                prepared_execution_cache: None,
                retry_attempt: 0,
            },
        )
        .await
    }

    async fn refresh_swap_request_for_retry(
        &self,
        user: &TradingUser,
        adapter: &Arc<dyn TradeExecutionAdapter>,
        request: &CanonicalSwapRequest,
    ) -> Result<CanonicalSwapRequest, AppError> {
        let quote = adapter
            .quote(
                Some(user),
                &CanonicalQuoteRequest {
                    token_mint: request.token_mint.clone(),
                    side: request.side,
                    amount_in: request.amount_in.clone(),
                    slippage_bps: effective_slippage_bps(request.slippage_bps),
                    slippage_explicit: request.slippage_explicit,
                },
            )
            .await?;

        if !request.allow_server_reroute {
            if let Some(expected_fingerprint) = request.route_fingerprint.as_deref() {
                if expected_fingerprint != quote.route_fingerprint {
                    return Err(AppError::Conflict(
                        "Quote route fingerprint mismatch; reroute not allowed".into(),
                    ));
                }
            }
        }

        Ok(CanonicalSwapRequest {
            token_mint: request.token_mint.clone(),
            side: request.side,
            input_mint: request.input_mint.clone(),
            output_mint: request.output_mint.clone(),
            amount_in: request.amount_in.clone(),
            minimum_out: if request.allow_server_reroute {
                quote.minimum_out.clone()
            } else {
                request.minimum_out.clone()
            },
            slippage_bps: Some(effective_slippage_bps(request.slippage_bps)),
            slippage_explicit: request.slippage_explicit,
            priority_fee: request.priority_fee,
            idempotency_key: request.idempotency_key.clone(),
            quote_id: Some(quote.quote_id),
            route_fingerprint: Some(quote.route_fingerprint),
            quote_valid_until: Some(quote.valid_until),
            allow_server_reroute: request.allow_server_reroute,
            prepared_intent_id: request.prepared_intent_id.clone(),
            delegated_session_id: request.delegated_session_id.clone(),
            signer_mode: request.signer_mode,
            execution_constraints: Some(quote.execution_constraints),
            provider_quote: quote.provider_quote,
            prepared_execution_cache: None,
            retry_attempt: request.retry_attempt.saturating_add(1),
        })
    }

    async fn execute_composite_sequential_queued_swap(
        &self,
        request: QueuedSwapExecutionRequest,
        current_order: &TradeOrderV2,
        order_seed: QueuedTradeOrderCreatePayload,
        user: TradingUser,
    ) -> Result<QueuedSwapExecutionOutcome, AppError> {
        self.ensure_stream_fun_mainnet_for_composite()?;

        let mut plan =
            parse_composite_plan(Some(&order_seed.execution_constraints)).ok_or_else(|| {
                AppError::Internal("Missing composite execution plan for queued order".into())
            })?;
        let slippage_bps =
            parse_execution_constraint_slippage_bps(&order_seed.execution_constraints)
                .unwrap_or(DEFAULT_SLIPPAGE_BPS);

        let mut first_leg_request = CanonicalSwapRequest {
            token_mint: order_seed.token_mint.clone(),
            side: CanonicalTradeSide::Sell,
            input_mint: order_seed.token_mint.clone(),
            output_mint: SOL_MINT_STR.to_string(),
            amount_in: order_seed.amount_in.to_string(),
            minimum_out: plan
                .legs
                .first()
                .map(|leg| leg.minimum_out.clone())
                .unwrap_or_else(|| order_seed.minimum_out.to_string()),
            slippage_bps: Some(slippage_bps),
            slippage_explicit: order_seed
                .execution_constraints
                .get("slippage_explicit")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            priority_fee: request.priority_fee,
            idempotency_key: order_seed.idempotency_key.clone(),
            quote_id: plan.legs.first().and_then(|leg| leg.quote_id.clone()),
            route_fingerprint: plan
                .legs
                .first()
                .and_then(|leg| leg.route_fingerprint.clone()),
            quote_valid_until: order_seed.valid_until_ms,
            allow_server_reroute: request.allow_server_reroute,
            prepared_intent_id: None,
            delegated_session_id: None,
            signer_mode: parse_execution_constraint_signer_mode(&order_seed.execution_constraints),
            execution_constraints: Some(order_seed.execution_constraints.clone()),
            provider_quote: order_seed
                .execution_constraints
                .get("provider_quote")
                .cloned(),
            prepared_execution_cache: order_seed
                .execution_constraints
                .get("prepared_execution_cache")
                .cloned(),
            retry_attempt: 0,
        };
        apply_persisted_jupiter_swap_fee_to_request(&mut first_leg_request);

        let first_leg_execution = self
            .pump_adapter
            .execute_swap(&user, &first_leg_request, None)
            .await
            .map_err(|err| err.error)?;

        self.context
            .trading_service
            .confirm_transaction_observed(
                &first_leg_execution.signature,
                sequential_composite_confirmation_timeout_secs(),
            )
            .await
            .map_err(|error| {
                AppError::ServiceUnavailable(format!(
                    "STM leg confirmation failed before SOL->USDC execution: {error}"
                ))
            })?;

        let wallet_address = user
            .server_wallet_address
            .as_deref()
            .ok_or_else(|| AppError::Forbidden("Server wallet address not configured".into()))?;
        let first_leg_actual_out = self
            .context
            .trading_service
            .get_actual_amount_out(
                &first_leg_execution.signature,
                wallet_address,
                &order_seed.token_mint,
                "sell",
            )
            .await
            .map_err(map_trading_error)?
            .unwrap_or_else(|| {
                first_leg_execution
                    .amount_out
                    .parse::<u64>()
                    .unwrap_or_default()
            });

        set_composite_leg_state(
            &mut plan,
            0,
            "confirmed",
            Some(&first_leg_execution.signature),
        );

        let second_leg_amount_in = first_leg_actual_out.to_string();
        let second_leg_quote = self
            .jupiter_ultra_adapter
            .quote(
                Some(&user),
                &CanonicalQuoteRequest {
                    token_mint: MAINNET_USDC_MINT_STR.to_string(),
                    side: CanonicalTradeSide::Buy,
                    amount_in: second_leg_amount_in.clone(),
                    slippage_bps,
                    slippage_explicit: order_seed
                        .execution_constraints
                        .get("slippage_explicit")
                        .and_then(Value::as_bool)
                        .unwrap_or(true),
                },
            )
            .await
            .map_err(|error| {
                AppError::ServiceUnavailable(format!(
                    "SOL->USDC quote failed after STM leg confirmation: {error}"
                ))
            });

        let second_leg_quote = match second_leg_quote {
            Ok(quote) => quote,
            Err(error) => {
                plan.partial_status = Some("partial_complete".to_string());
                plan.intermediate_asset_mint = Some(SOL_MINT_STR.to_string());
                set_composite_leg_state(&mut plan, 1, "failed", None);
                let updated_execution_constraints =
                    persist_composite_plan(&order_seed.execution_constraints, &plan)?;
                let failed_order = self
                    .trade_v2_queries
                    .transition_order_with_event_and_outbox(
                        TransitionTradeOrderV2Params {
                            order_id: current_order.order_id,
                            expected_status: Some("queued".to_string()),
                            to_status: "failed".to_string(),
                            event_type: "trade.failed".to_string(),
                            signature: Some(first_leg_execution.signature.clone()),
                            expected_out: current_order.expected_out,
                            actual_out: None,
                            error_class: Some("partial_complete".to_string()),
                            retryable: Some(false),
                            unsupported_reason: None,
                            error_message: Some(error.to_string()),
                            execution_constraints: Some(updated_execution_constraints),
                            payload: json!({
                                "state": "failed",
                                "partial_status": "partial_complete",
                                "intermediate_asset_mint": SOL_MINT_STR,
                                "signature": first_leg_execution.signature,
                                "error": error.to_string(),
                            }),
                        },
                        "trade.order.lifecycle",
                        lifecycle_outbox_payload(
                            current_order,
                            "failed",
                            current_order.lifecycle_seq as u64 + 1,
                            Some(&first_leg_execution.signature),
                            None,
                            None,
                            None,
                            Some("partial_complete"),
                            Some(false),
                            None,
                            Some(&error.to_string()),
                        ),
                    )
                    .await
                    .map_err(|e| {
                        AppError::Internal(format!(
                            "Failed to persist composite partial-complete order: {e}"
                        ))
                    })?;
                self.cleanup_terminal_trade_tracking(
                    current_order.user_id,
                    current_order.order_id,
                    Some(&first_leg_execution.signature),
                );
                return Ok(QueuedSwapExecutionOutcome {
                    response: Self::submit_response_from_order(failed_order),
                    stage_latencies: first_leg_execution.stage_latencies,
                });
            }
        };

        update_composite_leg_from_quote(&mut plan, 1, &second_leg_quote);

        let second_leg_request = CanonicalSwapRequest {
            token_mint: MAINNET_USDC_MINT_STR.to_string(),
            side: CanonicalTradeSide::Buy,
            input_mint: SOL_MINT_STR.to_string(),
            output_mint: MAINNET_USDC_MINT_STR.to_string(),
            amount_in: second_leg_amount_in,
            minimum_out: second_leg_quote.minimum_out.clone(),
            slippage_bps: Some(slippage_bps),
            slippage_explicit: order_seed
                .execution_constraints
                .get("slippage_explicit")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            priority_fee: None,
            idempotency_key: order_seed.idempotency_key.clone(),
            quote_id: Some(second_leg_quote.quote_id.clone()),
            route_fingerprint: Some(second_leg_quote.route_fingerprint.clone()),
            quote_valid_until: Some(second_leg_quote.valid_until),
            allow_server_reroute: request.allow_server_reroute,
            prepared_intent_id: None,
            delegated_session_id: None,
            signer_mode: parse_execution_constraint_signer_mode(&order_seed.execution_constraints),
            execution_constraints: Some(second_leg_quote.execution_constraints.clone()),
            provider_quote: second_leg_quote.provider_quote.clone(),
            prepared_execution_cache: None,
            retry_attempt: 0,
        };

        let second_leg_execution = match self
            .jupiter_ultra_adapter
            .execute_swap(&user, &second_leg_request, None)
            .await
        {
            Ok(execution) => execution,
            Err(err) => {
                plan.partial_status = Some("partial_complete".to_string());
                plan.intermediate_asset_mint = Some(SOL_MINT_STR.to_string());
                set_composite_leg_state(&mut plan, 1, "failed", None);
                let updated_execution_constraints =
                    persist_composite_plan(&order_seed.execution_constraints, &plan)?;
                let error_message = format!(
                    "STM->SOL completed, but SOL->USDC submission failed: {}",
                    err.error
                );
                let failed_order = self
                    .trade_v2_queries
                    .transition_order_with_event_and_outbox(
                        TransitionTradeOrderV2Params {
                            order_id: current_order.order_id,
                            expected_status: Some("queued".to_string()),
                            to_status: "failed".to_string(),
                            event_type: "trade.failed".to_string(),
                            signature: Some(first_leg_execution.signature.clone()),
                            expected_out: current_order.expected_out,
                            actual_out: None,
                            error_class: Some("partial_complete".to_string()),
                            retryable: Some(false),
                            unsupported_reason: None,
                            error_message: Some(error_message.clone()),
                            execution_constraints: Some(updated_execution_constraints),
                            payload: json!({
                                "state": "failed",
                                "partial_status": "partial_complete",
                                "intermediate_asset_mint": SOL_MINT_STR,
                                "signature": first_leg_execution.signature,
                                "error": error_message,
                            }),
                        },
                        "trade.order.lifecycle",
                        lifecycle_outbox_payload(
                            current_order,
                            "failed",
                            current_order.lifecycle_seq as u64 + 1,
                            Some(&first_leg_execution.signature),
                            None,
                            None,
                            None,
                            Some("partial_complete"),
                            Some(false),
                            None,
                            Some(&error_message),
                        ),
                    )
                    .await
                    .map_err(|e| {
                        AppError::Internal(format!(
                            "Failed to persist composite partial-complete order: {e}"
                        ))
                    })?;
                self.cleanup_terminal_trade_tracking(
                    current_order.user_id,
                    current_order.order_id,
                    Some(&first_leg_execution.signature),
                );
                return Ok(QueuedSwapExecutionOutcome {
                    response: Self::submit_response_from_order(failed_order),
                    stage_latencies: merge_stage_latencies(
                        &first_leg_execution.stage_latencies,
                        &err.stage_latencies,
                    ),
                });
            }
        };

        set_composite_leg_state(
            &mut plan,
            1,
            "pending",
            Some(&second_leg_execution.signature),
        );
        plan.partial_status = None;
        plan.intermediate_asset_mint = None;

        let fee_transfer_result = self
            .execute_post_swap_fee_transfer(&user, &order_seed.execution_constraints)
            .await;
        let updated_execution_constraints =
            merge_jupiter_fee_transfer_result_into_execution_constraints(
                persist_composite_plan(&order_seed.execution_constraints, &plan)?,
                fee_transfer_result.as_ref(),
            );
        let pending_order = self
            .trade_v2_queries
            .transition_order_with_event_and_outbox(
                TransitionTradeOrderV2Params {
                    order_id: current_order.order_id,
                    expected_status: Some("queued".to_string()),
                    to_status: "pending".to_string(),
                    event_type: "trade.pending".to_string(),
                    signature: Some(second_leg_execution.signature.clone()),
                    expected_out: Some(parse_raw_decimal(&second_leg_execution.amount_out)?),
                    actual_out: None,
                    error_class: None,
                    retryable: None,
                    unsupported_reason: None,
                    error_message: None,
                    execution_constraints: Some(updated_execution_constraints),
                    payload: json!({
                        "state": "pending",
                        "signature": second_leg_execution.signature.clone(),
                        "composite_leg_confirmed_signature": first_leg_execution.signature,
                        "accepted_rail": second_leg_execution.accepted_rail.clone(),
                        "optimistic_state": second_leg_execution.optimistic_state.clone(),
                        "jito_accepted_at_ms": second_leg_execution.jito_accepted_at_ms,
                    }),
                },
                "trade.order.lifecycle",
                lifecycle_outbox_payload(
                    current_order,
                    "pending",
                    current_order.lifecycle_seq as u64 + 1,
                    Some(&second_leg_execution.signature),
                    second_leg_execution.accepted_rail.as_deref(),
                    second_leg_execution.optimistic_state.as_deref(),
                    second_leg_execution.jito_accepted_at_ms,
                    None,
                    None,
                    None,
                    None,
                ),
            )
            .await
            .map_err(|e| {
                AppError::Internal(format!("Failed to mark composite order pending: {e}"))
            })?;

        self.track_pending_trade_for_confirmation(
            &user,
            &pending_order,
            &second_leg_execution.signature,
            &second_leg_execution.amount_out,
            &second_leg_execution.price,
            second_leg_execution.price_impact_bps,
            second_leg_execution.effective_signer_mode,
            second_leg_execution.fallback_to_privy,
            second_leg_execution.fallback_reason.clone(),
            second_leg_execution.requested_rail.clone(),
            second_leg_execution.accepted_rail.clone(),
            second_leg_execution.fee_policy_label.clone(),
            second_leg_execution.compute_priority_fee_micro_lamports,
            second_leg_execution.jito_tip_lamports,
            second_leg_execution.optimistic_state.clone(),
            second_leg_execution.jito_bundle_id.clone(),
            second_leg_execution.jito_accepted_at_ms,
            Some(second_leg_execution.jito_retry_count),
            Some(second_leg_execution.jito_retry_reasons.clone()),
        )
        .await;

        let combined_latencies = merge_stage_latencies(
            &first_leg_execution.stage_latencies,
            &second_leg_execution.stage_latencies,
        );
        Ok(QueuedSwapExecutionOutcome {
            response: Self::submit_response_from_order(pending_order),
            stage_latencies: combined_latencies,
        })
    }

    pub async fn execute_queued_swap(
        &self,
        request: QueuedSwapExecutionRequest,
    ) -> Result<QueuedSwapExecutionOutcome, AppError> {
        let submit_started_at_ms = Utc::now().timestamp_millis();
        let submit_start_delay_ms = Utc::now()
            .timestamp_millis()
            .saturating_sub(request.enqueued_at_ms)
            .max(0) as u64;
        crate::metrics::trading_lifecycle_metrics()
            .record_submit_start_delay_ms(submit_start_delay_ms);
        crate::metrics::trading_lifecycle_metrics()
            .set_pending_submit_lag_ms(submit_start_delay_ms);

        let current_order = self
            .trade_v2_queries
            .get_order(request.order_id)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to load queued order: {e}")))?;

        if let Some(order) = current_order.as_ref() {
            if order.status != "queued" {
                return Ok(QueuedSwapExecutionOutcome {
                    response: Self::submit_response_from_order(order.clone()),
                    stage_latencies: SwapStageLatencies::default(),
                });
            }
        }

        let mut order_seed = current_order
            .as_ref()
            .map(Self::queued_create_payload_from_order)
            .or(request.create_order.clone())
            .ok_or_else(|| AppError::NotFound("Queued trade order not found".into()))?;

        let user = TradingUser(crate::middleware::AuthenticatedUser {
            user_id: request.user_id,
            privy_user_id: String::new(),
            wallet_address: request.server_wallet_address.clone(),
            delegation_status: "active".to_string(),
            username: String::new(),
            server_wallet_id: Some(request.server_wallet_id.clone()),
            server_wallet_address: Some(request.server_wallet_address.clone()),
        });

        let side = CanonicalTradeSide::from_str(&order_seed.side)?;
        if order_seed.adapter == TradeAdapterKind::CompositeSequential.as_str() {
            return self
                .execute_composite_sequential_queued_swap(
                    request,
                    current_order
                        .as_ref()
                        .ok_or_else(|| AppError::NotFound("Queued trade order not found".into()))?,
                    order_seed,
                    user,
                )
                .await;
        }
        let adapter = self.adapter_for_adapter_name(&order_seed.adapter)?;
        let mut swap_req = CanonicalSwapRequest {
            token_mint: order_seed.token_mint.clone(),
            side,
            input_mint: direct_input_output_mints(side, &order_seed.token_mint).0,
            output_mint: direct_input_output_mints(side, &order_seed.token_mint).1,
            amount_in: order_seed.amount_in.to_string(),
            minimum_out: order_seed.minimum_out.to_string(),
            slippage_bps: parse_execution_constraint_slippage_bps(
                &order_seed.execution_constraints,
            ),
            slippage_explicit: order_seed
                .execution_constraints
                .get("slippage_explicit")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            priority_fee: request.priority_fee,
            idempotency_key: order_seed.idempotency_key.clone(),
            quote_id: order_seed.quote_id.clone(),
            route_fingerprint: order_seed.route_fingerprint.clone(),
            quote_valid_until: order_seed.valid_until_ms,
            allow_server_reroute: request.allow_server_reroute,
            prepared_intent_id: None,
            delegated_session_id: None,
            signer_mode: parse_execution_constraint_signer_mode(&order_seed.execution_constraints),
            execution_constraints: Some(order_seed.execution_constraints.clone()),
            provider_quote: order_seed
                .execution_constraints
                .get("provider_quote")
                .cloned(),
            prepared_execution_cache: order_seed
                .execution_constraints
                .get("prepared_execution_cache")
                .cloned(),
            retry_attempt: 0,
        };
        apply_persisted_jupiter_swap_fee_to_request(&mut swap_req);
        let mut retried = false;
        let queued_created_at_ms = current_order
            .as_ref()
            .map(|order| order.created_at.timestamp_millis())
            .unwrap_or(request.enqueued_at_ms);
        let pre_broadcast_observer = self.queued_pre_broadcast_observer(
            &user,
            &order_seed,
            queued_created_at_ms,
            request.priority_fee,
        );

        let prepared_cache_stale = if let (Some(marker), Some(tracker)) = (
            swap_req
                .prepared_execution_cache
                .as_ref()
                .and_then(parse_prepared_freshness_marker),
            self.context.prepared_intent_freshness_tracker.as_ref(),
        ) {
            tracker.has_material_update_since(&marker).await
        } else {
            false
        };

        if prepared_cache_stale {
            swap_req = self
                .refresh_swap_request_for_retry(&user, &adapter, &swap_req)
                .await?;
            retried = true;
            crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
                "v2",
                "prepare_invalidation_yellowstone",
                1,
            );
        }

        if let Err(error) =
            validate_queued_strict_quote(adapter.kind(), &swap_req, Some(&user), &*adapter).await
        {
            if !retried && matches!(error, AppError::QuoteExpired | AppError::Conflict(_)) {
                swap_req = self
                    .refresh_swap_request_for_retry(&user, &adapter, &swap_req)
                    .await?;
                retried = true;
                crate::metrics::trading_lifecycle_metrics().record_submit_source("retry");
                crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
                    "v2",
                    "retry_validation_refresh",
                    1,
                );
            } else {
                let (error_class, error_message) = match error {
                    AppError::QuoteExpired => {
                        ("quote_expired".to_string(), "Quote expired".to_string())
                    }
                    AppError::Conflict(message) => ("conflict".to_string(), message),
                    other => ("bad_request".to_string(), other.to_string()),
                };
                if broker_projection_enabled() {
                    return Ok(QueuedSwapExecutionOutcome {
                        response: self.cached_failed_response_for_projection(
                            &user,
                            &order_seed,
                            request.priority_fee,
                            request.enqueued_at_ms,
                            error_class,
                            false,
                            error_message,
                        )?,
                        stage_latencies: SwapStageLatencies::default(),
                    });
                }
                return Ok(QueuedSwapExecutionOutcome {
                    response: self
                        .transition_failed_order(
                            current_order.as_ref().ok_or_else(|| {
                                AppError::NotFound("Queued trade order not found".into())
                            })?,
                            error_class,
                            false,
                            error_message,
                        )
                        .await?,
                    stage_latencies: SwapStageLatencies::default(),
                });
            }
        }

        let execution = match adapter
            .execute_swap(
                &user,
                &swap_req,
                pre_broadcast_observer
                    .as_ref()
                    .map(|observer| observer as &dyn TradePreBroadcastObserver),
            )
            .await
        {
            Ok(value) => value,
            Err(err) => {
                let (error_class, retryable) = classify_app_error(&err.error);
                if retryable && !retried {
                    swap_req = self
                        .refresh_swap_request_for_retry(&user, &adapter, &swap_req)
                        .await?;
                    crate::metrics::trading_lifecycle_metrics().record_submit_source("retry");
                    crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
                        "v2",
                        "retry_submit_refresh",
                        1,
                    );
                    match adapter
                        .execute_swap(
                            &user,
                            &swap_req,
                            pre_broadcast_observer
                                .as_ref()
                                .map(|observer| observer as &dyn TradePreBroadcastObserver),
                        )
                        .await
                    {
                        Ok(value) => value,
                        Err(retry_err) => {
                            let (retry_error_class, retry_retryable) =
                                classify_app_error(&retry_err.error);
                            if broker_projection_enabled() {
                                return Ok(QueuedSwapExecutionOutcome {
                                    response: self.cached_failed_response_for_projection(
                                        &user,
                                        &order_seed,
                                        request.priority_fee,
                                        request.enqueued_at_ms,
                                        retry_error_class,
                                        retry_retryable,
                                        retry_err.error.to_string(),
                                    )?,
                                    stage_latencies: retry_err.stage_latencies,
                                });
                            }
                            return Ok(QueuedSwapExecutionOutcome {
                                response: self
                                    .transition_failed_order(
                                        current_order.as_ref().ok_or_else(|| {
                                            AppError::NotFound(
                                                "Queued trade order not found".into(),
                                            )
                                        })?,
                                        retry_error_class,
                                        retry_retryable,
                                        retry_err.error.to_string(),
                                    )
                                    .await?,
                                stage_latencies: retry_err.stage_latencies,
                            });
                        }
                    }
                } else if broker_projection_enabled() {
                    return Ok(QueuedSwapExecutionOutcome {
                        response: self.cached_failed_response_for_projection(
                            &user,
                            &order_seed,
                            request.priority_fee,
                            request.enqueued_at_ms,
                            error_class,
                            retryable,
                            err.error.to_string(),
                        )?,
                        stage_latencies: err.stage_latencies,
                    });
                } else {
                    return Ok(QueuedSwapExecutionOutcome {
                        response: self
                            .transition_failed_order(
                                current_order.as_ref().ok_or_else(|| {
                                    AppError::NotFound("Queued trade order not found".into())
                                })?,
                                error_class,
                                retryable,
                                err.error.to_string(),
                            )
                            .await?,
                        stage_latencies: err.stage_latencies,
                    });
                }
            }
        };
        let fee_transfer_result = self
            .execute_post_swap_fee_transfer(&user, &order_seed.execution_constraints)
            .await;
        order_seed.execution_constraints =
            merge_jupiter_fee_transfer_result_into_execution_constraints(
                order_seed.execution_constraints.clone(),
                fee_transfer_result.as_ref(),
            );
        let build_completed_at_ms = execution
            .stage_latencies
            .build_latency_ms
            .map(|value| submit_started_at_ms.saturating_add(value as i64));
        let sign_completed_at_ms = execution.stage_latencies.sign_latency_ms.map(|value| {
            build_completed_at_ms
                .unwrap_or(submit_started_at_ms)
                .saturating_add(value as i64)
        });
        let rpc_sent_at_ms = execution.stage_latencies.submit_latency_ms.map(|value| {
            sign_completed_at_ms
                .unwrap_or(build_completed_at_ms.unwrap_or(submit_started_at_ms))
                .saturating_add(value as i64)
        });
        if let Some(value) = execution.stage_latencies.build_latency_ms {
            crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
                "v2",
                "submit_start_to_build_done",
                value,
            );
        }
        if let Some(value) = execution.stage_latencies.sign_latency_ms {
            crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
                "v2",
                "build_done_to_sign_done",
                value,
            );
        }
        if let Some(value) = execution.stage_latencies.submit_latency_ms {
            crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
                "v2",
                "sign_done_to_rpc_sent",
                value,
            );
        }

        if broker_projection_enabled() {
            let pending_payload = self.pending_trade_payload_from_execution_seed(
                &user,
                &order_seed,
                request.priority_fee,
                request.enqueued_at_ms,
                &execution.signature,
                &execution.amount_out,
                &execution.price,
                execution.price_impact_bps,
                execution.effective_signer_mode,
                execution.fallback_to_privy,
                execution.fallback_reason.clone(),
                execution.requested_rail.clone(),
                execution.accepted_rail.clone(),
                execution.fee_policy_label.clone(),
                execution.compute_priority_fee_micro_lamports,
                execution.jito_tip_lamports,
                execution.optimistic_state.clone(),
                execution.jito_bundle_id.clone(),
                execution.jito_accepted_at_ms,
                Some(execution.jito_retry_count),
                Some(execution.jito_retry_reasons.clone()),
            )?;
            self.store_pending_confirmation_payload(&pending_payload)
                .await;
            let pending_recorded_at_ms = Utc::now().timestamp_millis();
            let queued_to_pending_ms = pending_recorded_at_ms
                .saturating_sub(request.enqueued_at_ms)
                .max(0) as u64;
            crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
                "v2",
                "queued_to_pending",
                queued_to_pending_ms,
            );
            trade_latency::update_v2_order_trace(
                self.context.trading_cache.as_deref(),
                &order_seed.order_id.to_string(),
                |trace| {
                    trace.order_id = Some(order_seed.order_id.to_string());
                    trace.signature = Some(execution.signature.clone());
                    trace.token_mint = Some(order_seed.token_mint.clone());
                    trace.submit_started_at_ms = Some(submit_started_at_ms);
                    trace.build_completed_at_ms = build_completed_at_ms;
                    trace.sign_completed_at_ms = sign_completed_at_ms;
                    trace.rpc_sent_at_ms = rpc_sent_at_ms;
                    trace.requested_rail = execution.requested_rail.clone();
                    trace.broadcast_accepted_rail = execution.accepted_rail.clone();
                    trace.jito_bundle_id = execution.jito_bundle_id.clone();
                    trace.jito_accepted_at_ms = execution.jito_accepted_at_ms;
                    trace.jito_retry_count = Some(execution.jito_retry_count);
                    trace.jito_retry_reasons = execution.jito_retry_reasons.clone();
                    trace.jupiter_execute_attempt_count = execution.jupiter_execute_attempt_count;
                    trace.jupiter_execute_final_outcome =
                        execution.jupiter_execute_final_outcome.clone();
                    trace.writable_account_set_hash = execution.writable_account_set_hash.clone();
                    trace.fee_policy_label = execution.fee_policy_label.clone();
                    trace.compute_priority_fee_micro_lamports =
                        execution.compute_priority_fee_micro_lamports;
                    trace.jito_tip_lamports = execution.jito_tip_lamports;
                    trace.optimistic_state = execution.optimistic_state.clone();
                    if let (Some(registered_at_ms), Some(rpc_sent_at_ms)) =
                        (trace.confirmation_registered_at_ms, rpc_sent_at_ms)
                    {
                        trace.confirmation_registered_before_rpc_send =
                            Some(registered_at_ms <= rpc_sent_at_ms);
                    }
                    trace.pending_recorded_at_ms = Some(pending_recorded_at_ms);
                    trace.effective_signer_mode = execution
                        .effective_signer_mode
                        .map(|mode| mode.as_str().to_string());
                    trace.signer_fallback_to_privy = execution.fallback_to_privy;
                    trace.signer_fallback_reason = execution.fallback_reason.clone();
                    trace.final_status = Some("pending".to_string());
                },
            )
            .await;
            trade_latency::mirror_v2_order_trace_to_signature(
                self.context.trading_cache.as_deref(),
                &order_seed.order_id.to_string(),
                &execution.signature,
            )
            .await;
            self.maybe_publish_optimistic_acceptance(&pending_payload)
                .await;

            let token_decimals = order_seed.token_decimals.unwrap_or(6) as u8;
            let route = response_route_context(
                &order_seed.token_mint,
                side,
                token_decimals,
                Some(&order_seed.execution_constraints),
                Some(&order_seed.adapter),
                Some(&order_seed.provider),
            );
            return Ok(QueuedSwapExecutionOutcome {
                response: CanonicalSwapSubmitResponse {
                    order_id: order_seed.order_id.to_string(),
                    status: "pending".to_string(),
                    signature: Some(execution.signature),
                    adapter: order_seed.adapter.clone(),
                    provider: order_seed.provider.clone(),
                    quote_id: order_seed.quote_id.clone(),
                    route_fingerprint: order_seed.route_fingerprint.clone(),
                    token_mint: order_seed.token_mint.clone(),
                    side: order_seed.side.clone(),
                    input_mint: route.input_mint,
                    output_mint: route.output_mint,
                    input_decimals: route.input_decimals,
                    output_decimals: route.output_decimals,
                    route_type: route.route_type,
                    execution_strategy: route.execution_strategy,
                    legs: route.legs,
                    amount_in: order_seed.amount_in.to_string(),
                    amount_out: execution.amount_out.clone(),
                    minimum_out: order_seed.minimum_out.to_string(),
                    expected_out: execution.amount_out.clone(),
                    actual_out: None,
                    input_amount_ui: format_amount_ui(
                        &order_seed.amount_in.to_string(),
                        input_decimals_for_side(side, token_decimals),
                    ),
                    minimum_output_ui: format_amount_ui(
                        &order_seed.minimum_out.to_string(),
                        output_decimals_for_side(side, token_decimals),
                    ),
                    expected_output_ui: format_amount_ui(
                        &execution.amount_out,
                        output_decimals_for_side(side, token_decimals),
                    ),
                    actual_output_ui: None,
                    token_decimals,
                    quote_asset_decimals: order_seed.quote_asset_decimals as u8,
                    price: execution.price,
                    price_impact_bps: execution.price_impact_bps,
                    effective_signer_mode: execution
                        .effective_signer_mode
                        .map(|mode| mode.as_str().to_string()),
                    fallback_to_privy: execution.fallback_to_privy,
                    fallback_reason: execution.fallback_reason.clone(),
                    error_class: None,
                    error_message: None,
                    retryable: None,
                    unsupported_reason: None,
                    requested_rail: execution.requested_rail.clone(),
                    accepted_rail: execution.accepted_rail.clone(),
                    flow_family: flow_family_from_execution_constraints(
                        &order_seed.execution_constraints,
                    ),
                    submit_shard: submit_shard_from_execution_constraints(
                        &order_seed.execution_constraints,
                    ),
                    confirmation_shard: confirmation_shard_from_execution_constraints(
                        &order_seed.execution_constraints,
                    ),
                    fee_policy_label: execution.fee_policy_label.clone(),
                    compute_priority_fee_micro_lamports: execution
                        .compute_priority_fee_micro_lamports,
                    jito_tip_lamports: execution.jito_tip_lamports,
                    optimistic_state: execution.optimistic_state.clone(),
                    jito_bundle_id: execution.jito_bundle_id.clone(),
                    jito_accepted_at_ms: execution.jito_accepted_at_ms,
                    jito_retry_count: Some(execution.jito_retry_count),
                    jito_retry_reasons: Some(execution.jito_retry_reasons.clone()),
                    partial_status: route.partial_status,
                    intermediate_asset_mint: route.intermediate_asset_mint,
                    sponsored_gas_eligible: route.sponsored_gas_eligible,
                    sponsored_gas_used: route.sponsored_gas_used,
                    fee_payer_mode: route.fee_payer_mode,
                    inventory_requested: route.inventory_requested,
                    inventory_eligible: route.inventory_eligible,
                    inventory_used: route.inventory_used,
                    inventory_reason: route.inventory_reason,
                },
                stage_latencies: execution.stage_latencies,
            });
        }

        let pending_order = self
            .trade_v2_queries
            .transition_order_with_event_and_outbox(
                TransitionTradeOrderV2Params {
                    order_id: current_order
                        .as_ref()
                        .ok_or_else(|| AppError::NotFound("Queued trade order not found".into()))?
                        .order_id,
                    expected_status: Some("queued".to_string()),
                    to_status: "pending".to_string(),
                    event_type: "trade.pending".to_string(),
                    signature: Some(execution.signature.clone()),
                    expected_out: Some(parse_raw_decimal(&execution.amount_out)?),
                    actual_out: None,
                    error_class: None,
                    retryable: None,
                    unsupported_reason: None,
                    error_message: None,
                    execution_constraints: Some(order_seed.execution_constraints.clone()),
                    payload: json!({
                        "state": "pending",
                        "signature": execution.signature.clone(),
                        "accepted_rail": execution.accepted_rail.clone(),
                        "optimistic_state": execution.optimistic_state.clone(),
                        "jito_accepted_at_ms": execution.jito_accepted_at_ms,
                    }),
                },
                "trade.order.lifecycle",
                lifecycle_outbox_payload(
                    current_order
                        .as_ref()
                        .ok_or_else(|| AppError::NotFound("Queued trade order not found".into()))?,
                    "pending",
                    2,
                    Some(&execution.signature),
                    execution.accepted_rail.as_deref(),
                    execution.optimistic_state.as_deref(),
                    execution.jito_accepted_at_ms,
                    None,
                    None,
                    None,
                    None,
                ),
            )
            .await
            .map_err(|e| AppError::Internal(format!("Failed to mark order pending: {e}")))?;
        let pending_recorded_at_ms = Utc::now().timestamp_millis();
        let queued_to_pending_ms = pending_recorded_at_ms
            .saturating_sub(
                current_order
                    .as_ref()
                    .map(|order| order.created_at.timestamp_millis())
                    .unwrap_or(request.enqueued_at_ms),
            )
            .max(0) as u64;
        crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
            "v2",
            "queued_to_pending",
            queued_to_pending_ms,
        );
        trade_latency::update_v2_order_trace(
            self.context.trading_cache.as_deref(),
            &pending_order.order_id.to_string(),
            |trace| {
                trace.order_id = Some(pending_order.order_id.to_string());
                trace.signature = Some(execution.signature.clone());
                trace.token_mint = Some(pending_order.token_mint.clone());
                trace.submit_started_at_ms = Some(submit_started_at_ms);
                trace.build_completed_at_ms = build_completed_at_ms;
                trace.sign_completed_at_ms = sign_completed_at_ms;
                trace.rpc_sent_at_ms = rpc_sent_at_ms;
                trace.requested_rail = execution.requested_rail.clone();
                trace.broadcast_accepted_rail = execution.accepted_rail.clone();
                trace.jito_bundle_id = execution.jito_bundle_id.clone();
                trace.jito_accepted_at_ms = execution.jito_accepted_at_ms;
                trace.jito_retry_count = Some(execution.jito_retry_count);
                trace.jito_retry_reasons = execution.jito_retry_reasons.clone();
                trace.jupiter_execute_attempt_count = execution.jupiter_execute_attempt_count;
                trace.jupiter_execute_final_outcome =
                    execution.jupiter_execute_final_outcome.clone();
                trace.writable_account_set_hash = execution.writable_account_set_hash.clone();
                trace.fee_policy_label = execution.fee_policy_label.clone();
                trace.compute_priority_fee_micro_lamports =
                    execution.compute_priority_fee_micro_lamports;
                trace.jito_tip_lamports = execution.jito_tip_lamports;
                trace.optimistic_state = execution.optimistic_state.clone();
                if let (Some(registered_at_ms), Some(rpc_sent_at_ms)) =
                    (trace.confirmation_registered_at_ms, rpc_sent_at_ms)
                {
                    trace.confirmation_registered_before_rpc_send =
                        Some(registered_at_ms <= rpc_sent_at_ms);
                }
                trace.pending_recorded_at_ms = Some(pending_recorded_at_ms);
                trace.effective_signer_mode = execution
                    .effective_signer_mode
                    .map(|mode| mode.as_str().to_string());
                trace.signer_fallback_to_privy = execution.fallback_to_privy;
                trace.signer_fallback_reason = execution.fallback_reason.clone();
                trace.final_status = Some("pending".to_string());
            },
        )
        .await;
        trade_latency::mirror_v2_order_trace_to_signature(
            self.context.trading_cache.as_deref(),
            &pending_order.order_id.to_string(),
            &execution.signature,
        )
        .await;

        self.track_pending_trade_for_confirmation(
            &user,
            &pending_order,
            &execution.signature,
            &execution.amount_out,
            &execution.price,
            execution.price_impact_bps,
            execution.effective_signer_mode,
            execution.fallback_to_privy,
            execution.fallback_reason.clone(),
            execution.requested_rail.clone(),
            execution.accepted_rail.clone(),
            execution.fee_policy_label.clone(),
            execution.compute_priority_fee_micro_lamports,
            execution.jito_tip_lamports,
            execution.optimistic_state.clone(),
            execution.jito_bundle_id.clone(),
            execution.jito_accepted_at_ms,
            Some(execution.jito_retry_count),
            Some(execution.jito_retry_reasons.clone()),
        )
        .await;
        let optimistic_payload = self.pending_trade_payload_from_execution_seed(
            &user,
            &Self::queued_create_payload_from_order(&pending_order),
            request.priority_fee,
            pending_order.created_at.timestamp_millis(),
            &execution.signature,
            &execution.amount_out,
            &execution.price,
            execution.price_impact_bps,
            execution.effective_signer_mode,
            execution.fallback_to_privy,
            execution.fallback_reason.clone(),
            execution.requested_rail.clone(),
            execution.accepted_rail.clone(),
            execution.fee_policy_label.clone(),
            execution.compute_priority_fee_micro_lamports,
            execution.jito_tip_lamports,
            execution.optimistic_state.clone(),
            execution.jito_bundle_id.clone(),
            execution.jito_accepted_at_ms,
            Some(execution.jito_retry_count),
            Some(execution.jito_retry_reasons.clone()),
        )?;
        self.maybe_publish_optimistic_acceptance(&optimistic_payload)
            .await;
        let pending_token_decimals = token_decimals_from_order(&pending_order);
        let route = response_route_context(
            &pending_order.token_mint,
            side,
            pending_token_decimals,
            Some(&pending_order.execution_constraints),
            Some(&pending_order.adapter),
            Some(&pending_order.provider),
        );

        Ok(QueuedSwapExecutionOutcome {
            response: CanonicalSwapSubmitResponse {
                order_id: pending_order.order_id.to_string(),
                status: pending_order.status,
                signature: Some(execution.signature),
                adapter: pending_order.adapter,
                provider: pending_order.provider,
                quote_id: pending_order.quote_id,
                route_fingerprint: pending_order.route_fingerprint,
                token_mint: pending_order.token_mint,
                side: pending_order.side,
                input_mint: route.input_mint,
                output_mint: route.output_mint,
                input_decimals: route.input_decimals,
                output_decimals: route.output_decimals,
                route_type: route.route_type,
                execution_strategy: route.execution_strategy,
                legs: route.legs,
                amount_in: pending_order.amount_in.to_string(),
                amount_out: execution.amount_out.clone(),
                minimum_out: pending_order.minimum_out.to_string(),
                expected_out: pending_order
                    .expected_out
                    .unwrap_or(pending_order.minimum_out)
                    .to_string(),
                actual_out: None,
                input_amount_ui: format_amount_ui(
                    &pending_order.amount_in.to_string(),
                    input_decimals_for_side(side, pending_token_decimals),
                ),
                minimum_output_ui: format_amount_ui(
                    &pending_order.minimum_out.to_string(),
                    output_decimals_for_side(side, pending_token_decimals),
                ),
                expected_output_ui: format_amount_ui(
                    &execution.amount_out,
                    output_decimals_for_side(side, pending_token_decimals),
                ),
                actual_output_ui: None,
                token_decimals: pending_token_decimals,
                quote_asset_decimals: pending_order.quote_asset_decimals as u8,
                price: execution.price,
                price_impact_bps: execution.price_impact_bps,
                effective_signer_mode: execution
                    .effective_signer_mode
                    .map(|mode| mode.as_str().to_string()),
                fallback_to_privy: execution.fallback_to_privy,
                fallback_reason: execution.fallback_reason,
                error_class: None,
                error_message: None,
                retryable: None,
                unsupported_reason: None,
                requested_rail: execution.requested_rail.clone(),
                accepted_rail: execution.accepted_rail.clone(),
                flow_family: flow_family_from_execution_constraints(
                    &pending_order.execution_constraints,
                ),
                submit_shard: submit_shard_from_execution_constraints(
                    &pending_order.execution_constraints,
                ),
                confirmation_shard: confirmation_shard_from_execution_constraints(
                    &pending_order.execution_constraints,
                ),
                fee_policy_label: execution.fee_policy_label.clone(),
                compute_priority_fee_micro_lamports: execution.compute_priority_fee_micro_lamports,
                jito_tip_lamports: execution.jito_tip_lamports,
                optimistic_state: execution.optimistic_state.clone(),
                jito_bundle_id: execution.jito_bundle_id.clone(),
                jito_accepted_at_ms: execution.jito_accepted_at_ms,
                jito_retry_count: Some(execution.jito_retry_count),
                jito_retry_reasons: Some(execution.jito_retry_reasons.clone()),
                partial_status: route.partial_status,
                intermediate_asset_mint: route.intermediate_asset_mint,
                sponsored_gas_eligible: route.sponsored_gas_eligible,
                sponsored_gas_used: route.sponsored_gas_used,
                fee_payer_mode: route.fee_payer_mode,
                inventory_requested: route.inventory_requested,
                inventory_eligible: route.inventory_eligible,
                inventory_used: route.inventory_used,
                inventory_reason: route.inventory_reason,
            },
            stage_latencies: execution.stage_latencies,
        })
    }

    pub async fn prepare_queued_swap_for_submit(
        &self,
        request: QueuedSwapExecutionRequest,
    ) -> Result<QueuedSwapPreparationResult, AppError> {
        let current_order = self
            .trade_v2_queries
            .get_order(request.order_id)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to load queued order: {e}")))?;

        if let Some(order) = current_order.as_ref() {
            if order.status != "queued" {
                return Ok(QueuedSwapPreparationResult::Completed(
                    QueuedSwapExecutionOutcome {
                        response: Self::submit_response_from_order(order.clone()),
                        stage_latencies: SwapStageLatencies::default(),
                    },
                ));
            }
        }

        let order_seed = current_order
            .as_ref()
            .map(Self::queued_create_payload_from_order)
            .or(request.create_order.clone())
            .ok_or_else(|| AppError::NotFound("Queued trade order not found".into()))?;

        if order_seed.adapter != TradeAdapterKind::PumpStm.as_str() {
            return self
                .execute_queued_swap(request)
                .await
                .map(QueuedSwapPreparationResult::Completed);
        }

        let user = TradingUser(crate::middleware::AuthenticatedUser {
            user_id: request.user_id,
            privy_user_id: String::new(),
            wallet_address: request.server_wallet_address.clone(),
            delegation_status: "active".to_string(),
            username: String::new(),
            server_wallet_id: Some(request.server_wallet_id.clone()),
            server_wallet_address: Some(request.server_wallet_address.clone()),
        });

        let adapter = self.adapter_for_adapter_name(&order_seed.adapter)?;
        let mut swap_req = CanonicalSwapRequest {
            token_mint: order_seed.token_mint.clone(),
            side: CanonicalTradeSide::from_str(&order_seed.side)?,
            input_mint: direct_input_output_mints(
                CanonicalTradeSide::from_str(&order_seed.side)?,
                &order_seed.token_mint,
            )
            .0,
            output_mint: direct_input_output_mints(
                CanonicalTradeSide::from_str(&order_seed.side)?,
                &order_seed.token_mint,
            )
            .1,
            amount_in: order_seed.amount_in.to_string(),
            minimum_out: order_seed.minimum_out.to_string(),
            slippage_bps: parse_execution_constraint_slippage_bps(
                &order_seed.execution_constraints,
            ),
            slippage_explicit: order_seed
                .execution_constraints
                .get("slippage_explicit")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            priority_fee: request.priority_fee,
            idempotency_key: order_seed.idempotency_key.clone(),
            quote_id: order_seed.quote_id.clone(),
            route_fingerprint: order_seed.route_fingerprint.clone(),
            quote_valid_until: order_seed.valid_until_ms,
            allow_server_reroute: request.allow_server_reroute,
            prepared_intent_id: None,
            delegated_session_id: None,
            signer_mode: parse_execution_constraint_signer_mode(&order_seed.execution_constraints),
            execution_constraints: Some(order_seed.execution_constraints.clone()),
            provider_quote: order_seed
                .execution_constraints
                .get("provider_quote")
                .cloned(),
            prepared_execution_cache: order_seed
                .execution_constraints
                .get("prepared_execution_cache")
                .cloned(),
            retry_attempt: 0,
        };
        apply_persisted_jupiter_swap_fee_to_request(&mut swap_req);
        let mut retried = false;
        let queued_created_at_ms = current_order
            .as_ref()
            .map(|order| order.created_at.timestamp_millis())
            .unwrap_or(request.enqueued_at_ms);
        let pre_broadcast_observer = self
            .pending_trade_payload_from_create_payload(
                &user,
                &order_seed,
                queued_created_at_ms,
                request.priority_fee,
            )
            .ok()
            .map(|mut payload| {
                payload.status = "pending".to_string();
                payload.pending_published_at_ms = None;
                QueuedTradePreBroadcastObserver {
                    trading_cache: self.context.trading_cache.clone(),
                    confirmation_source: self.context.confirmation_source.clone(),
                    payload_template: payload,
                }
            });

        let prepared_cache_stale = if let (Some(marker), Some(tracker)) = (
            swap_req
                .prepared_execution_cache
                .as_ref()
                .and_then(parse_prepared_freshness_marker),
            self.context.prepared_intent_freshness_tracker.as_ref(),
        ) {
            tracker.has_material_update_since(&marker).await
        } else {
            false
        };

        if prepared_cache_stale {
            swap_req = self
                .refresh_swap_request_for_retry(&user, &adapter, &swap_req)
                .await?;
            retried = true;
            crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
                "v2",
                "prepare_invalidation_yellowstone",
                1,
            );
        }

        if let Err(error) =
            validate_queued_strict_quote(adapter.kind(), &swap_req, Some(&user), &*adapter).await
        {
            if !retried && matches!(error, AppError::QuoteExpired | AppError::Conflict(_)) {
                swap_req = self
                    .refresh_swap_request_for_retry(&user, &adapter, &swap_req)
                    .await?;
                retried = true;
                crate::metrics::trading_lifecycle_metrics().record_submit_source("retry");
                crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
                    "v2",
                    "retry_validation_refresh",
                    1,
                );
            } else {
                let (error_class, error_message) = match error {
                    AppError::QuoteExpired => {
                        ("quote_expired".to_string(), "Quote expired".to_string())
                    }
                    AppError::Conflict(message) => ("conflict".to_string(), message),
                    other => ("bad_request".to_string(), other.to_string()),
                };
                let outcome = if broker_projection_enabled() {
                    QueuedSwapExecutionOutcome {
                        response: self.cached_failed_response_for_projection(
                            &user,
                            &order_seed,
                            request.priority_fee,
                            request.enqueued_at_ms,
                            error_class,
                            false,
                            error_message,
                        )?,
                        stage_latencies: SwapStageLatencies::default(),
                    }
                } else {
                    QueuedSwapExecutionOutcome {
                        response: self
                            .transition_failed_order(
                                current_order.as_ref().ok_or_else(|| {
                                    AppError::NotFound("Queued trade order not found".into())
                                })?,
                                error_class,
                                false,
                                error_message,
                            )
                            .await?,
                        stage_latencies: SwapStageLatencies::default(),
                    }
                };
                return Ok(QueuedSwapPreparationResult::Completed(outcome));
            }
        }

        let prepared_swap = match adapter
            .prepare_swap(
                &user,
                &swap_req,
                pre_broadcast_observer
                    .as_ref()
                    .map(|observer| observer as &dyn TradePreBroadcastObserver),
            )
            .await
        {
            Ok(prepared) => prepared,
            Err(err) => {
                let (error_class, retryable) = classify_app_error(&err.error);
                if retryable && !retried {
                    swap_req = self
                        .refresh_swap_request_for_retry(&user, &adapter, &swap_req)
                        .await?;
                    crate::metrics::trading_lifecycle_metrics().record_submit_source("retry");
                    crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
                        "v2",
                        "retry_submit_refresh",
                        1,
                    );
                    match adapter
                        .prepare_swap(
                            &user,
                            &swap_req,
                            pre_broadcast_observer
                                .as_ref()
                                .map(|observer| observer as &dyn TradePreBroadcastObserver),
                        )
                        .await
                    {
                        Ok(prepared) => prepared,
                        Err(retry_err) => {
                            let (retry_error_class, retry_retryable) =
                                classify_app_error(&retry_err.error);
                            let outcome = if broker_projection_enabled() {
                                QueuedSwapExecutionOutcome {
                                    response: self.cached_failed_response_for_projection(
                                        &user,
                                        &order_seed,
                                        request.priority_fee,
                                        request.enqueued_at_ms,
                                        retry_error_class,
                                        retry_retryable,
                                        retry_err.error.to_string(),
                                    )?,
                                    stage_latencies: retry_err.stage_latencies,
                                }
                            } else {
                                QueuedSwapExecutionOutcome {
                                    response: self
                                        .transition_failed_order(
                                            current_order.as_ref().ok_or_else(|| {
                                                AppError::NotFound(
                                                    "Queued trade order not found".into(),
                                                )
                                            })?,
                                            retry_error_class,
                                            retry_retryable,
                                            retry_err.error.to_string(),
                                        )
                                        .await?,
                                    stage_latencies: retry_err.stage_latencies,
                                }
                            };
                            return Ok(QueuedSwapPreparationResult::Completed(outcome));
                        }
                    }
                } else {
                    let outcome = if broker_projection_enabled() {
                        QueuedSwapExecutionOutcome {
                            response: self.cached_failed_response_for_projection(
                                &user,
                                &order_seed,
                                request.priority_fee,
                                request.enqueued_at_ms,
                                error_class,
                                retryable,
                                err.error.to_string(),
                            )?,
                            stage_latencies: err.stage_latencies,
                        }
                    } else {
                        QueuedSwapExecutionOutcome {
                            response: self
                                .transition_failed_order(
                                    current_order.as_ref().ok_or_else(|| {
                                        AppError::NotFound("Queued trade order not found".into())
                                    })?,
                                    error_class,
                                    retryable,
                                    err.error.to_string(),
                                )
                                .await?,
                            stage_latencies: err.stage_latencies,
                        }
                    };
                    return Ok(QueuedSwapPreparationResult::Completed(outcome));
                }
            }
        };

        Ok(QueuedSwapPreparationResult::Prepared(
            PreparedQueuedSwapExecution {
                order_seed,
                user,
                swap_request: swap_req,
                priority_fee: request.priority_fee,
                enqueued_at_ms: request.enqueued_at_ms,
                queued_created_at_ms,
                adapter,
                prepared_swap,
            },
        ))
    }

    pub async fn submit_prepared_queued_swap(
        &self,
        prepared: PreparedQueuedSwapExecution,
        submit_started_at_ms: i64,
        build_started_at_ms: i64,
        broadcast_started_at_ms: i64,
    ) -> Result<QueuedSwapExecutionOutcome, AppError> {
        let prepared = self.refresh_prepared_swap_if_near_expiry(prepared).await?;
        let current_order = self
            .trade_v2_queries
            .get_order(prepared.order_seed.order_id)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to load queued order: {e}")))?;

        if let Some(order) = current_order.as_ref() {
            if order.status != "queued" {
                return Ok(QueuedSwapExecutionOutcome {
                    response: Self::submit_response_from_order(order.clone()),
                    stage_latencies: SwapStageLatencies::default(),
                });
            }
        }

        let execution = match prepared
            .adapter
            .submit_prepared_swap(prepared.prepared_swap.clone())
            .await
        {
            Ok(execution) => execution,
            Err(err) => {
                let (error_class, retryable) = classify_app_error(&err.error);
                if broker_projection_enabled() {
                    return Ok(QueuedSwapExecutionOutcome {
                        response: self.cached_failed_response_for_projection(
                            &prepared.user,
                            &prepared.order_seed,
                            prepared.priority_fee,
                            prepared.enqueued_at_ms,
                            error_class,
                            retryable,
                            err.error.to_string(),
                        )?,
                        stage_latencies: err.stage_latencies,
                    });
                }
                return Ok(QueuedSwapExecutionOutcome {
                    response: self
                        .transition_failed_order(
                            current_order.as_ref().ok_or_else(|| {
                                AppError::NotFound("Queued trade order not found".into())
                            })?,
                            error_class,
                            retryable,
                            err.error.to_string(),
                        )
                        .await?,
                    stage_latencies: err.stage_latencies,
                });
            }
        };
        let mut prepared_order_seed = prepared.order_seed.clone();
        let fee_transfer_result = self
            .execute_post_swap_fee_transfer(
                &prepared.user,
                &prepared_order_seed.execution_constraints,
            )
            .await;
        prepared_order_seed.execution_constraints =
            merge_jupiter_fee_transfer_result_into_execution_constraints(
                prepared_order_seed.execution_constraints.clone(),
                fee_transfer_result.as_ref(),
            );

        let build_completed_at_ms = execution
            .stage_latencies
            .build_latency_ms
            .map(|value| build_started_at_ms.saturating_add(value as i64));
        let sign_completed_at_ms = execution.stage_latencies.sign_latency_ms.map(|value| {
            build_completed_at_ms
                .unwrap_or(build_started_at_ms)
                .saturating_add(value as i64)
        });
        let rpc_sent_at_ms = execution
            .stage_latencies
            .submit_latency_ms
            .map(|value| broadcast_started_at_ms.saturating_add(value as i64));

        if broker_projection_enabled() {
            let pending_payload = self.pending_trade_payload_from_execution_seed(
                &prepared.user,
                &prepared_order_seed,
                prepared.priority_fee,
                prepared.enqueued_at_ms,
                &execution.signature,
                &execution.amount_out,
                &execution.price,
                execution.price_impact_bps,
                execution.effective_signer_mode,
                execution.fallback_to_privy,
                execution.fallback_reason.clone(),
                execution.requested_rail.clone(),
                execution.accepted_rail.clone(),
                execution.fee_policy_label.clone(),
                execution.compute_priority_fee_micro_lamports,
                execution.jito_tip_lamports,
                execution.optimistic_state.clone(),
                execution.jito_bundle_id.clone(),
                execution.jito_accepted_at_ms,
                Some(execution.jito_retry_count),
                Some(execution.jito_retry_reasons.clone()),
            )?;
            self.store_pending_confirmation_payload(&pending_payload)
                .await;
            let pending_recorded_at_ms = Utc::now().timestamp_millis();
            trade_latency::update_v2_order_trace(
                self.context.trading_cache.as_deref(),
                &prepared_order_seed.order_id.to_string(),
                |trace| {
                    trace.order_id = Some(prepared_order_seed.order_id.to_string());
                    trace.signature = Some(execution.signature.clone());
                    trace.token_mint = Some(prepared_order_seed.token_mint.clone());
                    trace.submit_started_at_ms = Some(submit_started_at_ms);
                    trace.build_completed_at_ms = build_completed_at_ms;
                    trace.sign_completed_at_ms = sign_completed_at_ms;
                    trace.rpc_sent_at_ms = rpc_sent_at_ms;
                    trace.requested_rail = execution.requested_rail.clone();
                    trace.broadcast_accepted_rail = execution.accepted_rail.clone();
                    trace.jito_bundle_id = execution.jito_bundle_id.clone();
                    trace.jito_accepted_at_ms = execution.jito_accepted_at_ms;
                    trace.jito_retry_count = Some(execution.jito_retry_count);
                    trace.jito_retry_reasons = execution.jito_retry_reasons.clone();
                    trace.jupiter_execute_attempt_count = execution.jupiter_execute_attempt_count;
                    trace.jupiter_execute_final_outcome =
                        execution.jupiter_execute_final_outcome.clone();
                    trace.writable_account_set_hash = execution.writable_account_set_hash.clone();
                    trace.fee_policy_label = execution.fee_policy_label.clone();
                    trace.compute_priority_fee_micro_lamports =
                        execution.compute_priority_fee_micro_lamports;
                    trace.jito_tip_lamports = execution.jito_tip_lamports;
                    trace.optimistic_state = execution.optimistic_state.clone();
                    if let (Some(registered_at_ms), Some(rpc_sent_at_ms)) =
                        (trace.confirmation_registered_at_ms, rpc_sent_at_ms)
                    {
                        trace.confirmation_registered_before_rpc_send =
                            Some(registered_at_ms <= rpc_sent_at_ms);
                    }
                    trace.pending_recorded_at_ms = Some(pending_recorded_at_ms);
                    trace.effective_signer_mode = execution
                        .effective_signer_mode
                        .map(|mode| mode.as_str().to_string());
                    trace.signer_fallback_to_privy = execution.fallback_to_privy;
                    trace.signer_fallback_reason = execution.fallback_reason.clone();
                    trace.final_status = Some("pending".to_string());
                },
            )
            .await;
            trade_latency::mirror_v2_order_trace_to_signature(
                self.context.trading_cache.as_deref(),
                &prepared_order_seed.order_id.to_string(),
                &execution.signature,
            )
            .await;
            self.maybe_publish_optimistic_acceptance(&pending_payload)
                .await;

            let side = CanonicalTradeSide::from_str(&prepared_order_seed.side)
                .unwrap_or(CanonicalTradeSide::Buy);
            let token_decimals = prepared_order_seed.token_decimals.unwrap_or(6) as u8;
            let route = response_route_context(
                &prepared_order_seed.token_mint,
                side,
                token_decimals,
                Some(&prepared_order_seed.execution_constraints),
                Some(&prepared_order_seed.adapter),
                Some(&prepared_order_seed.provider),
            );
            return Ok(QueuedSwapExecutionOutcome {
                response: CanonicalSwapSubmitResponse {
                    order_id: prepared_order_seed.order_id.to_string(),
                    status: "pending".to_string(),
                    signature: Some(execution.signature),
                    adapter: prepared_order_seed.adapter.clone(),
                    provider: prepared_order_seed.provider.clone(),
                    quote_id: prepared_order_seed.quote_id.clone(),
                    route_fingerprint: prepared_order_seed.route_fingerprint.clone(),
                    token_mint: prepared_order_seed.token_mint.clone(),
                    side: prepared_order_seed.side.clone(),
                    input_mint: route.input_mint,
                    output_mint: route.output_mint,
                    input_decimals: route.input_decimals,
                    output_decimals: route.output_decimals,
                    route_type: route.route_type,
                    execution_strategy: route.execution_strategy,
                    legs: route.legs,
                    amount_in: prepared_order_seed.amount_in.to_string(),
                    amount_out: execution.amount_out.clone(),
                    minimum_out: prepared_order_seed.minimum_out.to_string(),
                    expected_out: execution.amount_out.clone(),
                    actual_out: None,
                    input_amount_ui: format_amount_ui(
                        &prepared_order_seed.amount_in.to_string(),
                        input_decimals_for_side(side, token_decimals),
                    ),
                    minimum_output_ui: format_amount_ui(
                        &prepared_order_seed.minimum_out.to_string(),
                        output_decimals_for_side(side, token_decimals),
                    ),
                    expected_output_ui: format_amount_ui(
                        &execution.amount_out,
                        output_decimals_for_side(side, token_decimals),
                    ),
                    actual_output_ui: None,
                    token_decimals,
                    quote_asset_decimals: prepared_order_seed.quote_asset_decimals as u8,
                    price: execution.price,
                    price_impact_bps: execution.price_impact_bps,
                    effective_signer_mode: execution
                        .effective_signer_mode
                        .map(|mode| mode.as_str().to_string()),
                    fallback_to_privy: execution.fallback_to_privy,
                    fallback_reason: execution.fallback_reason,
                    error_class: None,
                    error_message: None,
                    retryable: None,
                    unsupported_reason: None,
                    requested_rail: execution.requested_rail.clone(),
                    accepted_rail: execution.accepted_rail.clone(),
                    flow_family: flow_family_from_execution_constraints(
                        &prepared_order_seed.execution_constraints,
                    ),
                    submit_shard: submit_shard_from_execution_constraints(
                        &prepared_order_seed.execution_constraints,
                    ),
                    confirmation_shard: confirmation_shard_from_execution_constraints(
                        &prepared_order_seed.execution_constraints,
                    ),
                    fee_policy_label: execution.fee_policy_label.clone(),
                    compute_priority_fee_micro_lamports: execution
                        .compute_priority_fee_micro_lamports,
                    jito_tip_lamports: execution.jito_tip_lamports,
                    optimistic_state: execution.optimistic_state.clone(),
                    jito_bundle_id: execution.jito_bundle_id.clone(),
                    jito_accepted_at_ms: execution.jito_accepted_at_ms,
                    jito_retry_count: Some(execution.jito_retry_count),
                    jito_retry_reasons: Some(execution.jito_retry_reasons.clone()),
                    partial_status: route.partial_status,
                    intermediate_asset_mint: route.intermediate_asset_mint,
                    sponsored_gas_eligible: route.sponsored_gas_eligible,
                    sponsored_gas_used: route.sponsored_gas_used,
                    fee_payer_mode: route.fee_payer_mode,
                    inventory_requested: route.inventory_requested,
                    inventory_eligible: route.inventory_eligible,
                    inventory_used: route.inventory_used,
                    inventory_reason: route.inventory_reason,
                },
                stage_latencies: execution.stage_latencies,
            });
        }

        let pending_order = self
            .trade_v2_queries
            .transition_order_with_event_and_outbox(
                TransitionTradeOrderV2Params {
                    order_id: current_order
                        .as_ref()
                        .ok_or_else(|| AppError::NotFound("Queued trade order not found".into()))?
                        .order_id,
                    expected_status: Some("queued".to_string()),
                    to_status: "pending".to_string(),
                    event_type: "trade.pending".to_string(),
                    signature: Some(execution.signature.clone()),
                    expected_out: Some(parse_raw_decimal(&execution.amount_out)?),
                    actual_out: None,
                    error_class: None,
                    retryable: None,
                    unsupported_reason: None,
                    error_message: None,
                    execution_constraints: Some(prepared_order_seed.execution_constraints.clone()),
                    payload: json!({
                        "state": "pending",
                        "signature": execution.signature.clone(),
                        "accepted_rail": execution.accepted_rail.clone(),
                        "optimistic_state": execution.optimistic_state.clone(),
                        "jito_accepted_at_ms": execution.jito_accepted_at_ms,
                    }),
                },
                "trade.order.lifecycle",
                lifecycle_outbox_payload(
                    current_order
                        .as_ref()
                        .ok_or_else(|| AppError::NotFound("Queued trade order not found".into()))?,
                    "pending",
                    2,
                    Some(&execution.signature),
                    execution.accepted_rail.as_deref(),
                    execution.optimistic_state.as_deref(),
                    execution.jito_accepted_at_ms,
                    None,
                    None,
                    None,
                    None,
                ),
            )
            .await
            .map_err(|e| AppError::Internal(format!("Failed to mark order pending: {e}")))?;
        let pending_recorded_at_ms = Utc::now().timestamp_millis();
        let queued_to_pending_ms = pending_recorded_at_ms
            .saturating_sub(prepared.queued_created_at_ms)
            .max(0) as u64;
        crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
            "v2",
            "queued_to_pending",
            queued_to_pending_ms,
        );
        trade_latency::update_v2_order_trace(
            self.context.trading_cache.as_deref(),
            &pending_order.order_id.to_string(),
            |trace| {
                trace.order_id = Some(pending_order.order_id.to_string());
                trace.signature = Some(execution.signature.clone());
                trace.token_mint = Some(pending_order.token_mint.clone());
                trace.submit_started_at_ms = Some(submit_started_at_ms);
                trace.build_completed_at_ms = build_completed_at_ms;
                trace.sign_completed_at_ms = sign_completed_at_ms;
                trace.rpc_sent_at_ms = rpc_sent_at_ms;
                trace.requested_rail = execution.requested_rail.clone();
                trace.broadcast_accepted_rail = execution.accepted_rail.clone();
                trace.jito_bundle_id = execution.jito_bundle_id.clone();
                trace.jito_accepted_at_ms = execution.jito_accepted_at_ms;
                trace.jito_retry_count = Some(execution.jito_retry_count);
                trace.jito_retry_reasons = execution.jito_retry_reasons.clone();
                trace.jupiter_execute_attempt_count = execution.jupiter_execute_attempt_count;
                trace.jupiter_execute_final_outcome =
                    execution.jupiter_execute_final_outcome.clone();
                trace.writable_account_set_hash = execution.writable_account_set_hash.clone();
                trace.fee_policy_label = execution.fee_policy_label.clone();
                trace.compute_priority_fee_micro_lamports =
                    execution.compute_priority_fee_micro_lamports;
                trace.jito_tip_lamports = execution.jito_tip_lamports;
                trace.optimistic_state = execution.optimistic_state.clone();
                if let (Some(registered_at_ms), Some(rpc_sent_at_ms)) =
                    (trace.confirmation_registered_at_ms, rpc_sent_at_ms)
                {
                    trace.confirmation_registered_before_rpc_send =
                        Some(registered_at_ms <= rpc_sent_at_ms);
                }
                trace.pending_recorded_at_ms = Some(pending_recorded_at_ms);
                trace.effective_signer_mode = execution
                    .effective_signer_mode
                    .map(|mode| mode.as_str().to_string());
                trace.signer_fallback_to_privy = execution.fallback_to_privy;
                trace.signer_fallback_reason = execution.fallback_reason.clone();
                trace.final_status = Some("pending".to_string());
            },
        )
        .await;
        trade_latency::mirror_v2_order_trace_to_signature(
            self.context.trading_cache.as_deref(),
            &pending_order.order_id.to_string(),
            &execution.signature,
        )
        .await;

        self.track_pending_trade_for_confirmation(
            &prepared.user,
            &pending_order,
            &execution.signature,
            &execution.amount_out,
            &execution.price,
            execution.price_impact_bps,
            execution.effective_signer_mode,
            execution.fallback_to_privy,
            execution.fallback_reason.clone(),
            execution.requested_rail.clone(),
            execution.accepted_rail.clone(),
            execution.fee_policy_label.clone(),
            execution.compute_priority_fee_micro_lamports,
            execution.jito_tip_lamports,
            execution.optimistic_state.clone(),
            execution.jito_bundle_id.clone(),
            execution.jito_accepted_at_ms,
            Some(execution.jito_retry_count),
            Some(execution.jito_retry_reasons.clone()),
        )
        .await;
        let optimistic_payload = self.pending_trade_payload_from_execution_seed(
            &prepared.user,
            &Self::queued_create_payload_from_order(&pending_order),
            prepared.priority_fee,
            pending_order.created_at.timestamp_millis(),
            &execution.signature,
            &execution.amount_out,
            &execution.price,
            execution.price_impact_bps,
            execution.effective_signer_mode,
            execution.fallback_to_privy,
            execution.fallback_reason.clone(),
            execution.requested_rail.clone(),
            execution.accepted_rail.clone(),
            execution.fee_policy_label.clone(),
            execution.compute_priority_fee_micro_lamports,
            execution.jito_tip_lamports,
            execution.optimistic_state.clone(),
            execution.jito_bundle_id.clone(),
            execution.jito_accepted_at_ms,
            Some(execution.jito_retry_count),
            Some(execution.jito_retry_reasons.clone()),
        )?;
        self.maybe_publish_optimistic_acceptance(&optimistic_payload)
            .await;
        let pending_side =
            CanonicalTradeSide::from_str(&pending_order.side).unwrap_or(CanonicalTradeSide::Buy);
        let pending_token_decimals = token_decimals_from_order(&pending_order);
        let route = response_route_context(
            &pending_order.token_mint,
            pending_side,
            pending_token_decimals,
            Some(&pending_order.execution_constraints),
            Some(&pending_order.adapter),
            Some(&pending_order.provider),
        );

        Ok(QueuedSwapExecutionOutcome {
            response: CanonicalSwapSubmitResponse {
                order_id: pending_order.order_id.to_string(),
                status: pending_order.status,
                signature: Some(execution.signature),
                adapter: pending_order.adapter,
                provider: pending_order.provider,
                quote_id: pending_order.quote_id,
                route_fingerprint: pending_order.route_fingerprint,
                token_mint: pending_order.token_mint,
                side: pending_order.side,
                input_mint: route.input_mint,
                output_mint: route.output_mint,
                input_decimals: route.input_decimals,
                output_decimals: route.output_decimals,
                route_type: route.route_type,
                execution_strategy: route.execution_strategy,
                legs: route.legs,
                amount_in: pending_order.amount_in.to_string(),
                amount_out: execution.amount_out.clone(),
                minimum_out: pending_order.minimum_out.to_string(),
                expected_out: pending_order
                    .expected_out
                    .unwrap_or(pending_order.minimum_out)
                    .to_string(),
                actual_out: None,
                input_amount_ui: format_amount_ui(
                    &pending_order.amount_in.to_string(),
                    input_decimals_for_side(pending_side, pending_token_decimals),
                ),
                minimum_output_ui: format_amount_ui(
                    &pending_order.minimum_out.to_string(),
                    output_decimals_for_side(pending_side, pending_token_decimals),
                ),
                expected_output_ui: format_amount_ui(
                    &execution.amount_out,
                    output_decimals_for_side(pending_side, pending_token_decimals),
                ),
                actual_output_ui: None,
                token_decimals: pending_token_decimals,
                quote_asset_decimals: pending_order.quote_asset_decimals as u8,
                price: execution.price,
                price_impact_bps: execution.price_impact_bps,
                effective_signer_mode: execution
                    .effective_signer_mode
                    .map(|mode| mode.as_str().to_string()),
                fallback_to_privy: execution.fallback_to_privy,
                fallback_reason: execution.fallback_reason,
                error_class: None,
                error_message: None,
                retryable: None,
                unsupported_reason: None,
                requested_rail: execution.requested_rail.clone(),
                accepted_rail: execution.accepted_rail.clone(),
                flow_family: flow_family_from_execution_constraints(
                    &pending_order.execution_constraints,
                ),
                submit_shard: submit_shard_from_execution_constraints(
                    &pending_order.execution_constraints,
                ),
                confirmation_shard: confirmation_shard_from_execution_constraints(
                    &pending_order.execution_constraints,
                ),
                fee_policy_label: execution.fee_policy_label.clone(),
                compute_priority_fee_micro_lamports: execution.compute_priority_fee_micro_lamports,
                jito_tip_lamports: execution.jito_tip_lamports,
                optimistic_state: execution.optimistic_state.clone(),
                jito_bundle_id: execution.jito_bundle_id.clone(),
                jito_accepted_at_ms: execution.jito_accepted_at_ms,
                jito_retry_count: Some(execution.jito_retry_count),
                jito_retry_reasons: Some(execution.jito_retry_reasons.clone()),
                partial_status: route.partial_status,
                intermediate_asset_mint: route.intermediate_asset_mint,
                sponsored_gas_eligible: route.sponsored_gas_eligible,
                sponsored_gas_used: route.sponsored_gas_used,
                fee_payer_mode: route.fee_payer_mode,
                inventory_requested: route.inventory_requested,
                inventory_eligible: route.inventory_eligible,
                inventory_used: route.inventory_used,
                inventory_reason: route.inventory_reason,
            },
            stage_latencies: execution.stage_latencies,
        })
    }

    fn queued_pre_broadcast_observer(
        &self,
        user: &TradingUser,
        order_seed: &QueuedTradeOrderCreatePayload,
        queued_created_at_ms: i64,
        priority_fee: Option<u64>,
    ) -> Option<QueuedTradePreBroadcastObserver> {
        self.pending_trade_payload_from_create_payload(
            user,
            order_seed,
            queued_created_at_ms,
            priority_fee,
        )
        .ok()
        .map(|mut payload| {
            payload.status = "pending".to_string();
            payload.pending_published_at_ms = None;
            QueuedTradePreBroadcastObserver {
                trading_cache: self.context.trading_cache.clone(),
                confirmation_source: self.context.confirmation_source.clone(),
                payload_template: payload,
            }
        })
    }

    async fn refresh_prepared_swap_if_near_expiry(
        &self,
        mut prepared: PreparedQueuedSwapExecution,
    ) -> Result<PreparedQueuedSwapExecution, AppError> {
        let Some(last_valid_block_height) = prepared.prepared_swap.last_valid_block_height else {
            return Ok(prepared);
        };

        let current_block_height = self
            .context
            .trading_service
            .stream_fun_block_height()
            .await
            .map_err(map_trading_error)?;
        if current_block_height.saturating_add(PRE_BROADCAST_BLOCKHASH_EXPIRY_BUFFER_BLOCKS)
            < last_valid_block_height
        {
            return Ok(prepared);
        }

        tracing::info!(
            order_id = %prepared.order_seed.order_id,
            current_block_height = current_block_height,
            last_valid_block_height = last_valid_block_height,
            "Queued staged swap is near blockhash expiry; rebuilding and re-signing before broadcast"
        );
        crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
            "v2",
            "queued_blockhash_refresh_rebuild",
            1,
        );

        let observer = self.queued_pre_broadcast_observer(
            &prepared.user,
            &prepared.order_seed,
            prepared.queued_created_at_ms,
            prepared.priority_fee,
        );
        let refreshed = prepared
            .adapter
            .prepare_swap(
                &prepared.user,
                &prepared.swap_request,
                observer
                    .as_ref()
                    .map(|observer| observer as &dyn TradePreBroadcastObserver),
            )
            .await
            .map_err(|error| error.error)?;
        prepared.prepared_swap = refreshed;
        Ok(prepared)
    }

    async fn resolve_policy_and_adapter(
        &self,
        token_mint: &str,
    ) -> Result<(db::TokenPolicy, Arc<dyn TradeExecutionAdapter>), AppError> {
        let majors_allowlist = majors_allowlist_from_env();
        let pool_queries = VirtualPoolQueries::new(self.context.db_manager.read_pool().clone());
        let pool_exists = pool_queries
            .get_pool_by_token(token_mint)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to read virtual pool: {e}")))?
            .is_some();

        let policy = match self
            .trade_v2_queries
            .get_token_policy(token_mint)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to fetch token policy: {e}")))?
        {
            Some(policy) => policy,
            None => {
                if let Some(policy) = self.try_bootstrap_policy_inline(token_mint).await? {
                    policy
                } else {
                    self.trade_v2_queries
                        .enqueue_token_policy_bootstrap_request(token_mint)
                        .await
                        .map_err(|e| {
                            AppError::Internal(format!(
                                "Failed to enqueue token policy bootstrap for {token_mint}: {e}"
                            ))
                        })?;
                    return Err(AppError::TokenPolicyBootstrapping {
                        mint: token_mint.to_string(),
                    });
                }
            }
        };

        let market_profile = build_market_profile(
            Some(&policy),
            pool_exists,
            &majors_allowlist,
            &owned_read_majors_allowlist_from_env(),
            token_mint,
        );

        if !profile_supported_on_current_cluster(
            &market_profile,
            self.context.trading_service.is_devnet(),
        ) {
            return Err(AppError::UnsupportedToken {
                reason: db::TradeV2Queries::unsupported_reason(&policy)
                    .unwrap_or_else(|| "provider_not_supported".to_string()),
            });
        }

        if market_profile.market_mode == "stream_native"
            && market_profile.execution_provider == "stream_fun"
        {
            return Ok((policy, self.pump_adapter.clone()));
        }

        if market_profile.market_mode == "external_spl"
            && market_profile.execution_provider == "jupiter"
        {
            if jupiter_ultra_enabled() {
                return Ok((policy, self.jupiter_ultra_adapter.clone()));
            }
            return Err(AppError::UnsupportedToken {
                reason: "jupiter_ultra_required".to_string(),
            });
        }

        Err(AppError::UnsupportedToken {
            reason: db::TradeV2Queries::unsupported_reason(&policy)
                .unwrap_or_else(|| "provider_not_supported".to_string()),
        })
    }

    async fn try_bootstrap_policy_inline(
        &self,
        token_mint: &str,
    ) -> Result<Option<db::TokenPolicy>, AppError> {
        let timeout_ms = std::env::var("TOKEN_POLICY_SYNC_BOOTSTRAP_TIMEOUT_MS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(DEFAULT_SYNC_TOKEN_POLICY_BOOTSTRAP_TIMEOUT_MS)
            .max(100);
        let bootstrap_context = TokenPolicyBootstrapContext::from_parts(
            self.context.db_manager.clone(),
            Some(self.context.trading_service.clone()),
            db::TokenIndexingQueries::new(self.context.db_manager.clone()),
        );

        match tokio::time::timeout(
            std::time::Duration::from_millis(timeout_ms),
            bootstrap_token_policy_once(&bootstrap_context, token_mint),
        )
        .await
        {
            Ok(Ok(policy)) => {
                tracing::info!(
                    token_mint = %token_mint,
                    timeout_ms,
                    "Resolved token policy inline on first request"
                );
                Ok(Some(policy))
            }
            Ok(Err(error)) => {
                tracing::warn!(
                    token_mint = %token_mint,
                    timeout_ms,
                    error = %error,
                    "Inline token policy bootstrap failed; falling back to async bootstrap"
                );
                Ok(None)
            }
            Err(_) => {
                tracing::warn!(
                    token_mint = %token_mint,
                    timeout_ms,
                    "Inline token policy bootstrap timed out; falling back to async bootstrap"
                );
                Ok(None)
            }
        }
    }

    fn adapter_for_adapter_name(
        &self,
        adapter: &str,
    ) -> Result<Arc<dyn TradeExecutionAdapter>, AppError> {
        match adapter {
            "pump_stm" => Ok(self.pump_adapter.clone()),
            "jupiter" => Ok(self.jupiter_adapter.clone()),
            "jupiter_ultra" => Ok(self.jupiter_ultra_adapter.clone()),
            "composite_atomic" => Ok(self.composite_atomic_adapter.clone()),
            other => Err(AppError::Internal(format!(
                "Unknown trade adapter for queued execution: {other}"
            ))),
        }
    }

    fn queued_create_payload_from_order(order: &TradeOrderV2) -> QueuedTradeOrderCreatePayload {
        QueuedTradeOrderCreatePayload {
            order_id: order.order_id,
            user_id: order.user_id,
            idempotency_key: order.idempotency_key.clone(),
            token_mint: order.token_mint.clone(),
            side: order.side.clone(),
            amount_in: order.amount_in,
            minimum_out: order.minimum_out,
            expected_out: order.expected_out,
            status: order.status.clone(),
            adapter: order.adapter.clone(),
            provider: order.provider.clone(),
            quote_id: order.quote_id.clone(),
            route_fingerprint: order.route_fingerprint.clone(),
            valid_until_ms: order.valid_until_ms,
            token_decimals: order.token_decimals,
            quote_asset_decimals: order.quote_asset_decimals,
            fee_breakdown: order.fee_breakdown.clone(),
            execution_constraints: order.execution_constraints.clone(),
            policy_snapshot: order.policy_snapshot.clone(),
        }
    }

    fn pending_trade_payload_from_execution_seed(
        &self,
        user: &TradingUser,
        order_seed: &QueuedTradeOrderCreatePayload,
        priority_fee: Option<u64>,
        created_at_ms: i64,
        signature: &str,
        amount_out: &str,
        price: &str,
        price_impact_bps: i32,
        effective_signer_mode: Option<TradeSignerMode>,
        fallback_to_privy: Option<bool>,
        fallback_reason: Option<String>,
        requested_rail: Option<String>,
        accepted_rail: Option<String>,
        fee_policy_label: Option<String>,
        compute_priority_fee_micro_lamports: Option<u64>,
        jito_tip_lamports: Option<u64>,
        optimistic_state: Option<String>,
        jito_bundle_id: Option<String>,
        jito_accepted_at_ms: Option<i64>,
        jito_retry_count: Option<u32>,
        jito_retry_reasons: Option<Vec<String>>,
    ) -> Result<PendingTradePayload, AppError> {
        let wallet_address = user
            .server_wallet_address
            .clone()
            .ok_or_else(|| AppError::Forbidden("Server wallet address not configured".into()))?;
        let optimistic_applied_at_ms = optimistic_state
            .as_ref()
            .map(|_| jito_accepted_at_ms.unwrap_or_else(|| Utc::now().timestamp_millis()));
        Ok(PendingTradePayload {
            order_id: order_seed.order_id.to_string(),
            user_id: user.user_id,
            wallet_address,
            token_mint: order_seed.token_mint.clone(),
            pool_address: String::new(),
            trade_type: order_seed.side.clone(),
            amount_in: order_seed.amount_in.to_string(),
            amount_out: amount_out.to_string(),
            minimum_out: order_seed.minimum_out.to_string(),
            expected_out: amount_out.to_string(),
            actual_out: None,
            token_decimals: order_seed.token_decimals.unwrap_or(6) as u8,
            quote_asset_decimals: order_seed.quote_asset_decimals as u8,
            price: price.to_string(),
            price_impact_bps,
            priority_fee: priority_fee.map(|fee| fee as i64),
            recipient_address: None,
            created_at_ms,
            status: "pending".to_string(),
            signature: Some(signature.to_string()),
            error_message: None,
            adapter: Some(order_seed.adapter.clone()),
            provider: Some(order_seed.provider.clone()),
            quote_id: order_seed.quote_id.clone(),
            route_fingerprint: order_seed.route_fingerprint.clone(),
            error_class: None,
            retryable: None,
            unsupported_reason: None,
            effective_signer_mode: effective_signer_mode.map(|mode| mode.as_str().to_string()),
            fallback_to_privy,
            fallback_reason,
            confirmation_registered_at_ms: None,
            pending_published_at_ms: None,
            requested_rail,
            accepted_rail,
            fee_policy_label,
            compute_priority_fee_micro_lamports,
            jito_tip_lamports,
            optimistic_state,
            jito_bundle_id,
            jito_accepted_at_ms,
            jito_retry_count,
            jito_retry_reasons,
            optimistic_applied_at_ms,
            optimistic_reverted_at_ms: None,
            final_truth_source: None,
            final_truth_at_ms: None,
            execution_constraints: Some(order_seed.execution_constraints.clone()),
        })
    }

    async fn store_pending_confirmation_payload(&self, payload: &PendingTradePayload) {
        let Some(trading_cache) = self.context.trading_cache.as_ref() else {
            return;
        };
        Self::publish_pending_confirmation_payload(
            trading_cache,
            self.context.confirmation_source.clone(),
            payload,
        )
        .await;
    }

    async fn execute_post_swap_fee_transfer(
        &self,
        user: &TradingUser,
        execution_constraints: &Value,
    ) -> Option<JupiterSwapFeeTransferResult> {
        let fee_plan = jupiter_swap_fee::parse_fee_plan(Some(execution_constraints))?;
        let transferred_amount = fee_plan.fee_amount.clone();
        let fee_amount = fee_plan.fee_amount.parse::<u64>().ok()?;

        if fee_amount == 0 {
            return Some(JupiterSwapFeeTransferResult {
                status: "skipped".to_string(),
                attempts: 0,
                signature: None,
                error: None,
                transferred_amount,
                fee_wallet: fee_plan.fee_wallet,
                fee_mint: fee_plan.fee_mint,
            });
        }

        let server_wallet_id = match user.server_wallet_id.as_deref() {
            Some(value) => value,
            None => {
                return Some(JupiterSwapFeeTransferResult {
                    status: "failed".to_string(),
                    attempts: 0,
                    signature: None,
                    error: Some("Server wallet not configured".to_string()),
                    transferred_amount,
                    fee_wallet: fee_plan.fee_wallet,
                    fee_mint: fee_plan.fee_mint,
                });
            }
        };
        let server_wallet_address = match user.server_wallet_address.as_deref() {
            Some(value) => value,
            None => {
                return Some(JupiterSwapFeeTransferResult {
                    status: "failed".to_string(),
                    attempts: 0,
                    signature: None,
                    error: Some("Server wallet address not configured".to_string()),
                    transferred_amount,
                    fee_wallet: fee_plan.fee_wallet,
                    fee_mint: fee_plan.fee_mint,
                });
            }
        };
        let wallet_pubkey = match Pubkey::from_str(server_wallet_address) {
            Ok(value) => value,
            Err(error) => {
                return Some(JupiterSwapFeeTransferResult {
                    status: "failed".to_string(),
                    attempts: 0,
                    signature: None,
                    error: Some(format!("Invalid server wallet address: {error}")),
                    transferred_amount,
                    fee_wallet: fee_plan.fee_wallet,
                    fee_mint: fee_plan.fee_mint,
                });
            }
        };
        let signer = match self.context.signer.as_ref() {
            Some(signer) => signer,
            None => {
                return Some(JupiterSwapFeeTransferResult {
                    status: "failed".to_string(),
                    attempts: 0,
                    signature: None,
                    error: Some("Signer unavailable".to_string()),
                    transferred_amount,
                    fee_wallet: fee_plan.fee_wallet,
                    fee_mint: fee_plan.fee_mint,
                });
            }
        };

        let signer_mode = parse_execution_constraint_signer_mode(execution_constraints);
        let use_mainnet = self.context.trading_service.stream_fun_use_mainnet();
        let mut last_error = None;
        let fee_wallet = fee_plan.fee_wallet.clone();
        let fee_mint = fee_plan.fee_mint.clone();
        let fee_amount_raw = fee_plan.fee_amount.clone();

        for attempt in 1..=2u8 {
            let transfer_started_at = std::time::Instant::now();
            let unsigned_tx = if is_sol_mint(&fee_plan.fee_mint) {
                self.context
                    .trading_service
                    .build_send_sol_transaction(
                        &wallet_pubkey,
                        &fee_plan.fee_wallet,
                        fee_amount,
                        None,
                    )
                    .await
                    .map_err(map_trading_error)
            } else {
                self.context
                    .trading_service
                    .build_send_transaction(
                        &wallet_pubkey,
                        &SendTokenRequest {
                            token_mint: fee_plan.fee_mint.clone(),
                            amount: fee_plan.fee_amount.clone(),
                            recipient: fee_plan.fee_wallet.clone(),
                            priority_fee: None,
                        },
                    )
                    .await
                    .map(|(tx, _)| tx)
                    .map_err(map_trading_error)
            };

            let signature = match unsigned_tx {
                Ok(unsigned_tx) => {
                    let sign_outcome = signer
                        .sign_transaction(TransactionSignRequest {
                            wallet_id: server_wallet_id,
                            wallet_address: Some(server_wallet_address),
                            transaction_base64: &unsigned_tx,
                            use_mainnet,
                            signer_mode,
                            delegated_session_id: None,
                        })
                        .await
                        .map_err(|error| {
                            AppError::Internal(format!(
                                "Jupiter fee transfer signing failed: {error}"
                            ))
                        });

                    match sign_outcome {
                        Ok(sign_outcome) => self
                            .context
                            .trading_service
                            .send_signed_transaction_for_cluster(
                                &sign_outcome.signed_transaction_base64,
                                use_mainnet,
                            )
                            .await
                            .map_err(|error| {
                                AppError::Internal(format!(
                                    "Jupiter fee transfer submission failed: {error}"
                                ))
                            }),
                        Err(error) => Err(error),
                    }
                }
                Err(error) => Err(error),
            };

            match signature {
                Ok(signature) => {
                    crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
                        "v2",
                        "jupiter_fee_transfer_success",
                        transfer_started_at.elapsed().as_millis() as u64,
                    );
                    return Some(JupiterSwapFeeTransferResult {
                        status: "succeeded".to_string(),
                        attempts: attempt,
                        signature: Some(signature),
                        error: None,
                        transferred_amount: fee_amount_raw.clone(),
                        fee_wallet: fee_wallet.clone(),
                        fee_mint: fee_mint.clone(),
                    });
                }
                Err(error) => {
                    last_error = Some(error.to_string());
                    tracing::warn!(
                        attempt,
                        fee_wallet = %fee_wallet,
                        fee_mint = %fee_mint,
                        error = %error,
                        "Jupiter post-swap fee transfer attempt failed"
                    );
                    if attempt < 2 {
                        tokio::time::sleep(std::time::Duration::from_millis(75)).await;
                    }
                }
            }
        }

        crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
            "v2",
            "jupiter_fee_transfer_failed",
            1,
        );
        Some(JupiterSwapFeeTransferResult {
            status: "failed".to_string(),
            attempts: 2,
            signature: None,
            error: last_error,
            transferred_amount,
            fee_wallet,
            fee_mint,
        })
    }

    async fn maybe_publish_optimistic_acceptance(&self, payload: &PendingTradePayload) {
        if payload.optimistic_state.as_deref() != Some("jito_accepted") {
            return;
        }
        let Some(trading_cache) = self.context.trading_cache.as_deref() else {
            return;
        };

        let applied_at_ms = payload
            .optimistic_applied_at_ms
            .unwrap_or_else(|| Utc::now().timestamp_millis());
        trade_latency::update_v2_order_trace(Some(trading_cache), &payload.order_id, |trace| {
            trace.optimistic_state = payload.optimistic_state.clone();
            trace.optimistic_applied_at_ms = Some(applied_at_ms);
        })
        .await;
        if let Some(signature) = payload.signature.as_deref() {
            trade_latency::mirror_v2_order_trace_to_signature(
                Some(trading_cache),
                &payload.order_id,
                signature,
            )
            .await;
        }

        let is_external = payload.adapter.as_deref() != Some("pump_stm");
        if let Err(error) =
            crate::services::private_optimistic_graph::publish_pending_payload_overlay(
                trading_cache,
                payload,
                is_external,
            )
            .await
        {
            tracing::warn!(
                error = %error,
                order_id = %payload.order_id,
                "Failed to publish optimistic acceptance overlay"
            );
        }
    }

    fn cached_failed_response_for_projection(
        &self,
        user: &TradingUser,
        order_seed: &QueuedTradeOrderCreatePayload,
        priority_fee: Option<u64>,
        created_at_ms: i64,
        error_class: String,
        retryable: bool,
        error_message: String,
    ) -> Result<CanonicalSwapSubmitResponse, AppError> {
        let side =
            CanonicalTradeSide::from_str(&order_seed.side).unwrap_or(CanonicalTradeSide::Buy);
        let token_decimals = order_seed.token_decimals.unwrap_or(6) as u8;
        let route = response_route_context(
            &order_seed.token_mint,
            side,
            token_decimals,
            Some(&order_seed.execution_constraints),
            Some(&order_seed.adapter),
            Some(&order_seed.provider),
        );
        let mut payload = self.pending_trade_payload_from_create_payload(
            user,
            order_seed,
            created_at_ms,
            priority_fee,
        )?;
        payload.status = "failed".to_string();
        payload.error_class = Some(error_class.clone());
        payload.retryable = Some(retryable);
        payload.error_message = Some(error_message.clone());

        if let Some(trading_cache) = self.context.trading_cache.clone() {
            tokio::spawn(async move {
                if let Ok(payload_json) = serde_json::to_value(&payload) {
                    let _ = trading_cache
                        .store_pending_trade_payload_by_id(
                            &payload.order_id,
                            &payload_json,
                            pending_payload_ttl_secs(),
                        )
                        .await;
                }
                let _ = trading_cache.remove_queued_order(&payload.order_id).await;
                let _ = trading_cache
                    .remove_user_inflight(payload.user_id, &payload.order_id)
                    .await;
            });
        }

        Ok(CanonicalSwapSubmitResponse {
            order_id: order_seed.order_id.to_string(),
            status: "failed".to_string(),
            signature: None,
            adapter: order_seed.adapter.clone(),
            provider: order_seed.provider.clone(),
            quote_id: order_seed.quote_id.clone(),
            route_fingerprint: order_seed.route_fingerprint.clone(),
            token_mint: order_seed.token_mint.clone(),
            side: order_seed.side.clone(),
            input_mint: route.input_mint,
            output_mint: route.output_mint,
            input_decimals: route.input_decimals,
            output_decimals: route.output_decimals,
            route_type: route.route_type,
            execution_strategy: route.execution_strategy,
            legs: route.legs,
            amount_in: order_seed.amount_in.to_string(),
            amount_out: order_seed.minimum_out.to_string(),
            minimum_out: order_seed.minimum_out.to_string(),
            expected_out: order_seed
                .expected_out
                .unwrap_or(order_seed.minimum_out)
                .to_string(),
            actual_out: None,
            input_amount_ui: format_amount_ui(
                &order_seed.amount_in.to_string(),
                input_decimals_for_side(side, token_decimals),
            ),
            minimum_output_ui: format_amount_ui(
                &order_seed.minimum_out.to_string(),
                output_decimals_for_side(side, token_decimals),
            ),
            expected_output_ui: format_amount_ui(
                &order_seed
                    .expected_out
                    .unwrap_or(order_seed.minimum_out)
                    .to_string(),
                output_decimals_for_side(side, token_decimals),
            ),
            actual_output_ui: None,
            token_decimals,
            quote_asset_decimals: order_seed.quote_asset_decimals as u8,
            price: "0".to_string(),
            price_impact_bps: 0,
            effective_signer_mode: None,
            fallback_to_privy: None,
            fallback_reason: None,
            error_class: Some(error_class),
            error_message: Some(error_message),
            retryable: Some(retryable),
            unsupported_reason: None,
            requested_rail: None,
            accepted_rail: None,
            flow_family: flow_family_from_execution_constraints(&order_seed.execution_constraints),
            submit_shard: submit_shard_from_execution_constraints(
                &order_seed.execution_constraints,
            ),
            confirmation_shard: confirmation_shard_from_execution_constraints(
                &order_seed.execution_constraints,
            ),
            fee_policy_label: None,
            compute_priority_fee_micro_lamports: None,
            jito_tip_lamports: None,
            optimistic_state: None,
            jito_bundle_id: None,
            jito_accepted_at_ms: None,
            jito_retry_count: None,
            jito_retry_reasons: None,
            partial_status: route.partial_status,
            intermediate_asset_mint: route.intermediate_asset_mint,
            sponsored_gas_eligible: route.sponsored_gas_eligible,
            sponsored_gas_used: route.sponsored_gas_used,
            fee_payer_mode: route.fee_payer_mode,
            inventory_requested: route.inventory_requested,
            inventory_eligible: route.inventory_eligible,
            inventory_used: route.inventory_used,
            inventory_reason: route.inventory_reason,
        })
    }

    async fn cached_trade_payload_from_cache(
        &self,
        user_id: Uuid,
        order_id: Uuid,
    ) -> Result<Option<PendingTradePayload>, AppError> {
        let Some(trading_cache) = self.context.trading_cache.as_deref() else {
            return Ok(None);
        };
        let payload = trading_cache
            .get_pending_trade_payload_by_id(&order_id.to_string())
            .await
            .map_err(|e| {
                AppError::Internal(format!("Failed to load pending trade payload: {e}"))
            })?;
        let Some(payload) = payload else {
            return Ok(None);
        };
        let pending_payload: PendingTradePayload =
            serde_json::from_value(payload).map_err(|e| {
                AppError::Internal(format!("Failed to decode pending trade payload: {e}"))
            })?;
        if pending_payload.user_id != user_id {
            return Ok(None);
        }
        Ok(Some(pending_payload))
    }

    async fn cached_trade_payload_from_latency_trace(
        &self,
        user_id: Uuid,
        order_id: Uuid,
    ) -> Result<Option<PendingTradePayload>, AppError> {
        let Some(trading_cache) = self.context.trading_cache.as_deref() else {
            return Ok(None);
        };
        let trace_key = trade_latency::v2_order_trace_key(&order_id.to_string());
        let trace = trading_cache
            .get_trade_latency_trace(&trace_key)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to load trade latency trace: {e}")))?;
        let Some(trace) = trace else {
            return Ok(None);
        };
        let Some(signature) = trace.signature.as_deref() else {
            return Ok(None);
        };
        let payload = trading_cache
            .get_pending_trade_payload(signature)
            .await
            .map_err(|e| {
                AppError::Internal(format!(
                    "Failed to load signature-backed pending trade payload: {e}"
                ))
            })?;
        let Some(payload) = payload else {
            return Ok(None);
        };
        let pending_payload: PendingTradePayload =
            serde_json::from_value(payload).map_err(|e| {
                AppError::Internal(format!(
                    "Failed to decode signature-backed pending trade payload: {e}"
                ))
            })?;
        if pending_payload.user_id != user_id {
            return Ok(None);
        }
        tracing::warn!(
            user_id = %user_id,
            order_id = %order_id,
            signature = %signature,
            payload_status = %pending_payload.status,
            "Projected trade row missing; serving status from signature-backed pending payload"
        );
        Ok(Some(pending_payload))
    }

    fn payload_is_terminal(payload: &PendingTradePayload) -> bool {
        matches!(payload.status.as_str(), "confirmed" | "failed")
    }

    fn status_response_from_cached_payload(
        payload: &PendingTradePayload,
    ) -> CanonicalStatusResponse {
        Self::status_response_from_pending_payload(payload)
    }

    async fn enrich_status_response_from_latency_trace(
        &self,
        response: &mut CanonicalStatusResponse,
    ) {
        let Some(trading_cache) = self.context.trading_cache.as_deref() else {
            return;
        };
        let Ok(Some(trace)) = trading_cache
            .get_trade_latency_trace(&trade_latency::v2_order_trace_key(&response.order_id))
            .await
        else {
            return;
        };
        if response.effective_signer_mode.is_none() {
            response.effective_signer_mode = trace.effective_signer_mode;
        }
        if response.fallback_to_privy.is_none() {
            response.fallback_to_privy = trace.signer_fallback_to_privy;
        }
        if response.fallback_reason.is_none() {
            response.fallback_reason = trace.signer_fallback_reason;
        }
        if response.error_message.is_none() {
            response.error_message = trace.error_message;
        }
        if response.requested_rail.is_none() {
            response.requested_rail = trace.requested_rail;
        }
        if response.accepted_rail.is_none() {
            response.accepted_rail = trace.broadcast_accepted_rail;
        }
        if response.fee_policy_label.is_none() {
            response.fee_policy_label = trace.fee_policy_label;
        }
        if response.compute_priority_fee_micro_lamports.is_none() {
            response.compute_priority_fee_micro_lamports =
                trace.compute_priority_fee_micro_lamports;
        }
        if response.jito_tip_lamports.is_none() {
            response.jito_tip_lamports = trace.jito_tip_lamports;
        }
        if response.optimistic_state.is_none() {
            response.optimistic_state = trace.optimistic_state;
        }
        if response.jito_bundle_id.is_none() {
            response.jito_bundle_id = trace.jito_bundle_id;
        }
        if response.jito_accepted_at_ms.is_none() {
            response.jito_accepted_at_ms = trace.jito_accepted_at_ms;
        }
        if response.jito_retry_count.is_none() {
            response.jito_retry_count = trace.jito_retry_count;
        }
        if response.jito_retry_reasons.is_none() && !trace.jito_retry_reasons.is_empty() {
            response.jito_retry_reasons = Some(trace.jito_retry_reasons);
        }
        if response.final_truth_source.is_none() {
            response.final_truth_source =
                trace.final_truth_source.or(trace.confirmation_source_used);
        }
        if response.final_truth_at_ms.is_none() {
            response.final_truth_at_ms = trace
                .final_truth_at_ms
                .or(trace.confirmation_detected_at_ms);
        }
    }

    async fn track_pending_payload_for_async_submit(
        &self,
        payload: &PendingTradePayload,
    ) -> Result<(), AppError> {
        let Some(trading_cache) = self.context.trading_cache.as_ref() else {
            return Err(AppError::ServiceUnavailable(
                "Trading cache unavailable".into(),
            ));
        };

        let payload_json = serde_json::to_value(payload)
            .map_err(|e| AppError::Internal(format!("Failed to serialize pending payload: {e}")))?;
        trading_cache
            .store_pending_trade_payload_by_id(
                &payload.order_id,
                &payload_json,
                pending_payload_ttl_secs(),
            )
            .await
            .map_err(|e| {
                AppError::TradingProtectionUnavailable(format!(
                    "Failed to store queued payload: {e}"
                ))
            })?;
        trading_cache
            .add_queued_order_with_retention(
                &payload.order_id,
                payload.created_at_ms,
                queued_order_retention_secs(),
            )
            .await
            .map_err(|e| {
                AppError::TradingProtectionUnavailable(format!("Failed to track queued order: {e}"))
            })?;
        if let Err(error) = trading_cache
            .add_user_inflight_for_family(
                payload.user_id,
                &payload.order_id,
                trading_user_inflight_ttl_secs(),
                payload
                    .execution_constraints
                    .as_ref()
                    .and_then(flow_family_from_execution_constraints)
                    .as_deref(),
            )
            .await
        {
            let _ = trading_cache
                .remove_pending_trade_payload_by_id(&payload.order_id)
                .await;
            let _ = trading_cache.remove_queued_order(&payload.order_id).await;
            return Err(AppError::TradingProtectionUnavailable(format!(
                "Trading inflight protection unavailable: {error}"
            )));
        }
        Ok(())
    }

    async fn enqueue_submit_requested(
        &self,
        market_profile: &TokenMarketProfile,
        adapter: &str,
        submit_requested: TradeSubmitRequestedEvent,
    ) -> Result<(), AppError> {
        if self.hot_execution_gateway.can_dispatch_fast_lane(
            &market_profile.market_mode,
            &market_profile.execution_tier,
            adapter,
        ) && local_prebroker_fast_lane_enabled()
        {
            self.hot_execution_gateway
                .dispatch_hot_submit(submit_requested);
            return Ok(());
        }

        let producer = self.context.submit_producer.as_ref().ok_or_else(|| {
            AppError::ServiceUnavailable("Trade submit producer unavailable".into())
        })?;
        producer
            .send(&submit_requested)
            .await
            .map_err(|e| AppError::ServiceUnavailable(format!("Trade queue unavailable: {e}")))?;
        let published_at_ms = Utc::now().timestamp_millis();
        trade_latency::update_v2_order_trace(
            self.context.trading_cache.as_deref(),
            &submit_requested.order_id.to_string(),
            |trace| {
                trace.order_id = Some(submit_requested.order_id.to_string());
                trace.token_mint = Some(submit_requested.token_mint.clone());
                trace.submit_relayed_at_ms = Some(published_at_ms);
                if trace.submit_source.is_none() {
                    trace.submit_source = Some(submit_requested.submit_source.clone());
                }
            },
        )
        .await;
        crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
            "v2",
            "ack_to_submit_relayed",
            published_at_ms
                .saturating_sub(submit_requested.created_at_ms)
                .max(0) as u64,
        );
        Ok(())
    }

    fn release_async_submit_idempotency_lock(&self, acquired: bool, lock_key: Option<&str>) {
        if !acquired {
            return;
        }
        let Some(trading_cache) = self.context.trading_cache.clone() else {
            return;
        };
        let Some(lock_key) = lock_key.map(ToString::to_string) else {
            return;
        };
        tokio::spawn(async move {
            let _ = trading_cache.release_idempotency_lock(&lock_key).await;
        });
    }

    async fn track_queued_trade_for_submit(
        &self,
        user: &TradingUser,
        order: &TradeOrderV2,
        priority_fee: Option<u64>,
    ) -> Result<(), AppError> {
        let Some(trading_cache) = self.context.trading_cache.as_ref() else {
            return Ok(());
        };
        let wallet_address = user
            .server_wallet_address
            .clone()
            .ok_or_else(|| AppError::Forbidden("Server wallet address not configured".into()))?;

        let payload = PendingTradePayload {
            order_id: order.order_id.to_string(),
            user_id: user.user_id,
            wallet_address,
            token_mint: order.token_mint.clone(),
            pool_address: String::new(),
            trade_type: order.side.clone(),
            amount_in: order.amount_in.to_string(),
            amount_out: order.expected_out.unwrap_or(order.minimum_out).to_string(),
            minimum_out: order.minimum_out.to_string(),
            expected_out: order.expected_out.unwrap_or(order.minimum_out).to_string(),
            actual_out: None,
            token_decimals: token_decimals_from_order(order),
            quote_asset_decimals: order.quote_asset_decimals as u8,
            price: "0".to_string(),
            price_impact_bps: 0,
            priority_fee: priority_fee.map(|fee| fee as i64),
            recipient_address: None,
            created_at_ms: order.created_at.timestamp_millis(),
            status: "queued".to_string(),
            signature: None,
            error_message: None,
            adapter: Some(order.adapter.clone()),
            provider: Some(order.provider.clone()),
            quote_id: order.quote_id.clone(),
            route_fingerprint: order.route_fingerprint.clone(),
            error_class: order.error_class.clone(),
            retryable: order.retryable,
            unsupported_reason: order.unsupported_reason.clone(),
            effective_signer_mode: None,
            fallback_to_privy: None,
            fallback_reason: None,
            confirmation_registered_at_ms: None,
            pending_published_at_ms: None,
            requested_rail: None,
            accepted_rail: None,
            fee_policy_label: None,
            compute_priority_fee_micro_lamports: None,
            jito_tip_lamports: None,
            optimistic_state: None,
            jito_bundle_id: None,
            jito_accepted_at_ms: None,
            jito_retry_count: None,
            jito_retry_reasons: None,
            optimistic_applied_at_ms: None,
            optimistic_reverted_at_ms: None,
            final_truth_source: None,
            final_truth_at_ms: None,
            execution_constraints: Some(order.execution_constraints.clone()),
        };

        if let Ok(payload_json) = serde_json::to_value(&payload) {
            let _ = trading_cache
                .store_pending_trade_payload_by_id(
                    &payload.order_id,
                    &payload_json,
                    pending_payload_ttl_secs(),
                )
                .await;
        }
        let _ = trading_cache
            .add_queued_order_with_retention(
                &payload.order_id,
                payload.created_at_ms,
                queued_order_retention_secs(),
            )
            .await;
        if let Err(e) = trading_cache
            .add_user_inflight_for_family(
                user.user_id,
                &payload.order_id,
                trading_user_inflight_ttl_secs(),
                flow_family_from_execution_constraints(&order.execution_constraints).as_deref(),
            )
            .await
        {
            let _ = trading_cache
                .remove_pending_trade_payload_by_id(&payload.order_id)
                .await;
            let _ = trading_cache.remove_queued_order(&payload.order_id).await;
            return Err(AppError::TradingProtectionUnavailable(format!(
                "Trading inflight protection unavailable: {e}"
            )));
        }
        Ok(())
    }

    fn cleanup_queued_trade_tracking(&self, user_id: Uuid, order_id: Uuid) {
        let Some(trading_cache) = self.context.trading_cache.clone() else {
            return;
        };
        let order_id_str = order_id.to_string();
        tokio::spawn(async move {
            let _ = trading_cache
                .remove_pending_trade_payload_by_id(&order_id_str)
                .await;
            let _ = trading_cache.remove_queued_order(&order_id_str).await;
            let _ = trading_cache
                .remove_user_inflight(user_id, &order_id_str)
                .await;
        });
    }

    fn cleanup_terminal_trade_tracking(
        &self,
        user_id: Uuid,
        order_id: Uuid,
        signature: Option<&str>,
    ) {
        let Some(trading_cache) = self.context.trading_cache.clone() else {
            return;
        };
        let order_id_str = order_id.to_string();
        let signature = signature.map(ToString::to_string);
        tokio::spawn(async move {
            crate::services::trade_lifecycle::delete_terminal_trade_payloads(
                &trading_cache,
                &order_id_str,
                signature.as_deref(),
            )
            .await;
            let signature_to_remove = signature.as_deref().unwrap_or(&order_id_str);
            let _ = trading_cache
                .remove_pending_signature(signature_to_remove)
                .await;
            let _ = trading_cache.remove_queued_order(&order_id_str).await;
            let _ = trading_cache
                .remove_user_inflight(user_id, &order_id_str)
                .await;
        });
    }

    async fn maybe_reconcile_pending_status_from_chain(
        &self,
        order: &TradeOrderV2,
        signature: &str,
    ) -> Result<(), AppError> {
        let statuses = self
            .context
            .trading_service
            .get_signature_statuses(&[signature.to_string()])
            .await
            .map_err(|e| AppError::Internal(format!("Failed to fetch signature status: {e}")))?;
        let maybe_status = statuses.into_iter().next().flatten();
        let status_error_message = if let Some(status) = maybe_status {
            status.err.map(|err| format!("{err:?}"))
        } else {
            match self
                .context
                .trading_service
                .get_transaction_with_config(signature)
                .await
            {
                Ok(transaction) => transaction
                    .transaction
                    .meta
                    .as_ref()
                    .and_then(|meta| meta.err.clone())
                    .map(|err| format!("{err:?}")),
                Err(_) => return Ok(()),
            }
        };

        if status_error_message.is_none() {
            return Ok(());
        }

        let actual_out = None;
        let error_message = Some(format!(
            "Transaction failed: {}",
            status_error_message.unwrap_or_else(|| "unknown".to_string())
        ));
        let mut updated_execution_constraints = None;
        let mut error_class = Some("confirmation_failed".to_string());
        if let Some(mut plan) = parse_composite_plan(Some(&order.execution_constraints)) {
            if matches!(plan.route_type, TradeRouteType::Composite)
                && plan.legs.get(1).and_then(|leg| leg.signature.as_deref()) == Some(signature)
            {
                set_composite_leg_state(&mut plan, 1, "failed", Some(signature));
                plan.partial_status = Some("partial_complete".to_string());
                plan.intermediate_asset_mint = Some(SOL_MINT_STR.to_string());
                updated_execution_constraints =
                    Some(persist_composite_plan(&order.execution_constraints, &plan)?);
                error_class = Some("partial_complete".to_string());
            }
        }

        match self
            .trade_v2_queries
            .transition_order_with_event_and_outbox(
                TransitionTradeOrderV2Params {
                    order_id: order.order_id,
                    expected_status: Some("pending".to_string()),
                    to_status: "failed".to_string(),
                    event_type: "trade.failed".to_string(),
                    signature: Some(signature.to_string()),
                    expected_out: order.expected_out,
                    actual_out,
                    error_class: error_class.clone(),
                    retryable: Some(false),
                    unsupported_reason: None,
                    error_message: error_message.clone(),
                    execution_constraints: updated_execution_constraints,
                    payload: json!({
                        "state": "failed",
                        "signature": signature,
                        "expected_out": order.expected_out.map(|value| value.to_string()),
                        "actual_out": actual_out.map(|value| value.to_string()),
                        "error_class": error_class.clone(),
                        "error_message": error_message,
                    }),
                },
                "trade.order.lifecycle",
                lifecycle_outbox_payload(
                    order,
                    "failed",
                    order.lifecycle_seq as u64 + 1,
                    Some(signature),
                    None,
                    None,
                    None,
                    error_class.as_deref(),
                    Some(false),
                    None,
                    error_message.as_deref(),
                ),
            )
            .await
        {
            Ok(_) => {
                self.cleanup_terminal_trade_tracking(
                    order.user_id,
                    order.order_id,
                    Some(signature),
                );
                Ok(())
            }
            Err(db::TradeV2Error::InvalidStateTransition { .. }) => Ok(()),
            Err(error) => Err(AppError::Internal(format!(
                "Failed to reconcile pending order from chain: {error}"
            ))),
        }
    }

    async fn actual_output_from_chain_for_order(
        &self,
        order: &TradeOrderV2,
        signature: &str,
    ) -> Option<Decimal> {
        let wallet_address = self.resolve_server_wallet_address_for_order(order).await?;

        if let Some(plan) = parse_composite_plan(Some(&order.execution_constraints)) {
            let output_mint = canonicalize_trade_mint(&plan.output_mint);
            let trade_type = if is_sol_mint(&output_mint) {
                "sell"
            } else {
                "buy"
            };

            return self
                .context
                .trading_service
                .get_actual_amount_out(signature, &wallet_address, &output_mint, trade_type)
                .await
                .ok()
                .flatten()
                .map(Decimal::from);
        }

        if !matches!(order.side.as_str(), "buy" | "sell") {
            return None;
        }

        self.context
            .trading_service
            .get_actual_amount_out(signature, &wallet_address, &order.token_mint, &order.side)
            .await
            .ok()
            .flatten()
            .map(Decimal::from)
    }

    async fn resolve_server_wallet_address_for_order(
        &self,
        order: &TradeOrderV2,
    ) -> Option<String> {
        if let Some(wallet_address) = order
            .execution_constraints
            .get("server_wallet_address")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
        {
            return Some(wallet_address.to_string());
        }

        let user_queries = UserQueries::new(self.context.db_manager.write_pool().clone());
        user_queries
            .get_user_by_id(order.user_id)
            .await
            .ok()
            .flatten()
            .and_then(|user| user.server_wallet_address)
            .filter(|value| !value.is_empty())
    }

    async fn transition_failed_order(
        &self,
        order: &TradeOrderV2,
        error_class: String,
        retryable: bool,
        error_message: String,
    ) -> Result<CanonicalSwapSubmitResponse, AppError> {
        let failed_side =
            CanonicalTradeSide::from_str(&order.side).unwrap_or(CanonicalTradeSide::Buy);
        let failed_order = self
            .trade_v2_queries
            .transition_order_with_event_and_outbox(
                TransitionTradeOrderV2Params {
                    order_id: order.order_id,
                    expected_status: Some("queued".to_string()),
                    to_status: "failed".to_string(),
                    event_type: "trade.failed".to_string(),
                    signature: None,
                    expected_out: order.expected_out,
                    actual_out: None,
                    error_class: Some(error_class.clone()),
                    retryable: Some(retryable),
                    unsupported_reason: None,
                    error_message: Some(error_message.clone()),
                    execution_constraints: None,
                    payload: json!({"state": "failed", "error": error_message}),
                },
                "trade.order.lifecycle",
                lifecycle_outbox_payload(
                    order,
                    "failed",
                    2,
                    None,
                    None,
                    None,
                    None,
                    Some(&error_class),
                    Some(retryable),
                    None,
                    Some(&error_message),
                ),
            )
            .await
            .map_err(|e| AppError::Internal(format!("Failed to mark order failed: {e}")))?;
        let failed_token_decimals = token_decimals_from_order(&failed_order);
        let route = response_route_context(
            &failed_order.token_mint,
            failed_side,
            failed_token_decimals,
            Some(&failed_order.execution_constraints),
            Some(&failed_order.adapter),
            Some(&failed_order.provider),
        );

        self.cleanup_queued_trade_tracking(order.user_id, order.order_id);

        Ok(CanonicalSwapSubmitResponse {
            order_id: failed_order.order_id.to_string(),
            status: failed_order.status,
            signature: None,
            adapter: failed_order.adapter,
            provider: failed_order.provider,
            quote_id: failed_order.quote_id,
            route_fingerprint: failed_order.route_fingerprint,
            token_mint: failed_order.token_mint,
            side: failed_order.side,
            input_mint: route.input_mint,
            output_mint: route.output_mint,
            input_decimals: route.input_decimals,
            output_decimals: route.output_decimals,
            route_type: route.route_type,
            execution_strategy: route.execution_strategy,
            legs: route.legs,
            amount_in: failed_order.amount_in.to_string(),
            amount_out: failed_order.minimum_out.to_string(),
            minimum_out: failed_order.minimum_out.to_string(),
            expected_out: failed_order
                .expected_out
                .unwrap_or(failed_order.minimum_out)
                .to_string(),
            actual_out: failed_order.actual_out.map(|value| value.to_string()),
            input_amount_ui: format_amount_ui(
                &failed_order.amount_in.to_string(),
                input_decimals_for_side(failed_side, failed_token_decimals),
            ),
            minimum_output_ui: format_amount_ui(
                &failed_order.minimum_out.to_string(),
                output_decimals_for_side(failed_side, failed_token_decimals),
            ),
            expected_output_ui: format_amount_ui(
                &failed_order
                    .expected_out
                    .unwrap_or(failed_order.minimum_out)
                    .to_string(),
                output_decimals_for_side(failed_side, failed_token_decimals),
            ),
            actual_output_ui: failed_order.actual_out.map(|value| {
                format_amount_ui(
                    &value.to_string(),
                    output_decimals_for_side(failed_side, failed_token_decimals),
                )
            }),
            token_decimals: failed_token_decimals,
            quote_asset_decimals: failed_order.quote_asset_decimals as u8,
            price: "0".to_string(),
            price_impact_bps: 0,
            effective_signer_mode: None,
            fallback_to_privy: None,
            fallback_reason: None,
            error_class: failed_order.error_class,
            error_message: failed_order.error_message,
            retryable: failed_order.retryable,
            unsupported_reason: failed_order.unsupported_reason,
            requested_rail: None,
            accepted_rail: None,
            flow_family: flow_family_from_execution_constraints(
                &failed_order.execution_constraints,
            ),
            submit_shard: submit_shard_from_execution_constraints(
                &failed_order.execution_constraints,
            ),
            confirmation_shard: confirmation_shard_from_execution_constraints(
                &failed_order.execution_constraints,
            ),
            fee_policy_label: None,
            compute_priority_fee_micro_lamports: None,
            jito_tip_lamports: None,
            optimistic_state: None,
            jito_bundle_id: None,
            jito_accepted_at_ms: None,
            jito_retry_count: None,
            jito_retry_reasons: None,
            partial_status: route.partial_status,
            intermediate_asset_mint: route.intermediate_asset_mint,
            sponsored_gas_eligible: route.sponsored_gas_eligible,
            sponsored_gas_used: route.sponsored_gas_used,
            fee_payer_mode: route.fee_payer_mode,
            inventory_requested: route.inventory_requested,
            inventory_eligible: route.inventory_eligible,
            inventory_used: route.inventory_used,
            inventory_reason: route.inventory_reason,
        })
    }

    pub async fn fail_queued_order(
        &self,
        order_id: Uuid,
        create_order: Option<&QueuedTradeOrderCreatePayload>,
        error_class: String,
        retryable: bool,
        error_message: String,
    ) -> Result<CanonicalSwapSubmitResponse, AppError> {
        if broker_projection_enabled() {
            if let Some(create_order) = create_order {
                let user = TradingUser(crate::middleware::AuthenticatedUser {
                    user_id: create_order.user_id,
                    privy_user_id: String::new(),
                    wallet_address: create_order
                        .execution_constraints
                        .get("server_wallet_address")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string(),
                    delegation_status: "active".to_string(),
                    username: String::new(),
                    server_wallet_id: None,
                    server_wallet_address: create_order
                        .execution_constraints
                        .get("server_wallet_address")
                        .and_then(Value::as_str)
                        .map(ToString::to_string),
                });
                return self.cached_failed_response_for_projection(
                    &user,
                    create_order,
                    None,
                    Utc::now().timestamp_millis(),
                    error_class,
                    retryable,
                    error_message,
                );
            }
        }
        let order = self
            .trade_v2_queries
            .get_order(order_id)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to load queued order: {e}")))?
            .ok_or_else(|| AppError::NotFound("Queued trade order not found".into()))?;
        self.transition_failed_order(&order, error_class, retryable, error_message)
            .await
    }

    async fn track_pending_trade_for_confirmation(
        &self,
        user: &TradingUser,
        order: &TradeOrderV2,
        signature: &str,
        amount_out: &str,
        price: &str,
        price_impact_bps: i32,
        effective_signer_mode: Option<TradeSignerMode>,
        fallback_to_privy: Option<bool>,
        fallback_reason: Option<String>,
        requested_rail: Option<String>,
        accepted_rail: Option<String>,
        fee_policy_label: Option<String>,
        compute_priority_fee_micro_lamports: Option<u64>,
        jito_tip_lamports: Option<u64>,
        optimistic_state: Option<String>,
        jito_bundle_id: Option<String>,
        jito_accepted_at_ms: Option<i64>,
        jito_retry_count: Option<u32>,
        jito_retry_reasons: Option<Vec<String>>,
    ) {
        let Some(wallet_address) = user.server_wallet_address.as_ref() else {
            return;
        };

        let Some(trading_cache) = self.context.trading_cache.as_ref() else {
            return;
        };

        let pool_address = if order.adapter == TradeAdapterKind::PumpStm.as_str() {
            self.context
                .trading_service
                .validated_pool_state_for_token(&order.token_mint)
                .await
                .ok()
                .map(|(_, pool_address, _)| pool_address.to_string())
                .unwrap_or_default()
        } else {
            String::new()
        };
        let optimistic_applied_at_ms = optimistic_state
            .as_ref()
            .map(|_| jito_accepted_at_ms.unwrap_or_else(|| Utc::now().timestamp_millis()));

        let payload = PendingTradePayload {
            order_id: order.order_id.to_string(),
            user_id: user.user_id,
            wallet_address: wallet_address.clone(),
            token_mint: order.token_mint.clone(),
            pool_address,
            trade_type: order.side.clone(),
            amount_in: order.amount_in.to_string(),
            amount_out: amount_out.to_string(),
            minimum_out: order.minimum_out.to_string(),
            expected_out: amount_out.to_string(),
            actual_out: None,
            token_decimals: token_decimals_from_order(order),
            quote_asset_decimals: order.quote_asset_decimals as u8,
            price: price.to_string(),
            price_impact_bps,
            priority_fee: None,
            recipient_address: None,
            created_at_ms: order.created_at.timestamp_millis(),
            status: "pending".to_string(),
            signature: Some(signature.to_string()),
            error_message: None,
            adapter: Some(order.adapter.clone()),
            provider: Some(order.provider.clone()),
            quote_id: order.quote_id.clone(),
            route_fingerprint: order.route_fingerprint.clone(),
            error_class: order.error_class.clone(),
            retryable: order.retryable,
            unsupported_reason: order.unsupported_reason.clone(),
            effective_signer_mode: effective_signer_mode.map(|mode| mode.as_str().to_string()),
            fallback_to_privy,
            fallback_reason,
            confirmation_registered_at_ms: None,
            pending_published_at_ms: None,
            requested_rail,
            accepted_rail,
            fee_policy_label,
            compute_priority_fee_micro_lamports,
            jito_tip_lamports,
            optimistic_state,
            jito_bundle_id,
            jito_accepted_at_ms,
            jito_retry_count,
            jito_retry_reasons,
            optimistic_applied_at_ms,
            optimistic_reverted_at_ms: None,
            final_truth_source: None,
            final_truth_at_ms: None,
            execution_constraints: Some(order.execution_constraints.clone()),
        };

        Self::publish_pending_confirmation_payload(
            trading_cache,
            self.context.confirmation_source.clone(),
            &payload,
        )
        .await;
        trade_latency::update_v2_order_trace(Some(trading_cache), &payload.order_id, |trace| {
            trace.signature = Some(signature.to_string());
            trace.requested_rail = payload.requested_rail.clone();
            trace.broadcast_accepted_rail = payload.accepted_rail.clone();
            trace.fee_policy_label = payload.fee_policy_label.clone();
            trace.compute_priority_fee_micro_lamports = payload.compute_priority_fee_micro_lamports;
            trace.jito_tip_lamports = payload.jito_tip_lamports;
            trace.optimistic_state = payload.optimistic_state.clone();
            trace.jito_bundle_id = payload.jito_bundle_id.clone();
            trace.jito_accepted_at_ms = payload.jito_accepted_at_ms;
            trace.jito_retry_count = payload.jito_retry_count;
            trace.jito_retry_reasons = payload.jito_retry_reasons.clone().unwrap_or_default();
        })
        .await;
        trade_latency::mirror_v2_order_trace_to_signature(
            Some(trading_cache),
            &payload.order_id,
            signature,
        )
        .await;
    }

    pub fn submit_response_from_order(order: TradeOrderV2) -> CanonicalSwapSubmitResponse {
        let side = CanonicalTradeSide::from_str(&order.side).unwrap_or(CanonicalTradeSide::Buy);
        let token_decimals = token_decimals_from_order(&order);
        let expected_out = order.expected_out.unwrap_or(order.minimum_out).to_string();
        let route = response_route_context(
            &order.token_mint,
            side,
            token_decimals,
            Some(&order.execution_constraints),
            Some(order.adapter.as_str()),
            Some(order.provider.as_str()),
        );
        let public_status = public_status_for_route(&order.status, route.partial_status.as_deref());
        CanonicalSwapSubmitResponse {
            order_id: order.order_id.to_string(),
            status: public_status,
            signature: order.signature,
            adapter: route.adapter,
            provider: route.provider,
            quote_id: order.quote_id,
            route_fingerprint: order.route_fingerprint,
            token_mint: order.token_mint,
            side: order.side,
            input_mint: route.input_mint,
            output_mint: route.output_mint,
            input_decimals: route.input_decimals,
            output_decimals: route.output_decimals,
            route_type: route.route_type,
            execution_strategy: route.execution_strategy,
            legs: route.legs,
            amount_in: order.amount_in.to_string(),
            amount_out: expected_out.clone(),
            minimum_out: order.minimum_out.to_string(),
            expected_out: expected_out.clone(),
            actual_out: order.actual_out.map(|value| value.to_string()),
            input_amount_ui: format_amount_ui(&order.amount_in.to_string(), route.input_decimals),
            minimum_output_ui: format_amount_ui(
                &order.minimum_out.to_string(),
                route.output_decimals,
            ),
            expected_output_ui: format_amount_ui(&expected_out, route.output_decimals),
            actual_output_ui: order
                .actual_out
                .map(|value| format_amount_ui(&value.to_string(), route.output_decimals)),
            token_decimals,
            quote_asset_decimals: quote_asset_decimals_for_route(
                side,
                route.input_decimals,
                route.output_decimals,
            ),
            price: "0".to_string(),
            price_impact_bps: 0,
            effective_signer_mode: None,
            fallback_to_privy: None,
            fallback_reason: None,
            error_class: order.error_class,
            error_message: order.error_message,
            retryable: order.retryable,
            unsupported_reason: order.unsupported_reason,
            requested_rail: None,
            accepted_rail: None,
            flow_family: flow_family_from_execution_constraints(&order.execution_constraints),
            submit_shard: submit_shard_from_execution_constraints(&order.execution_constraints),
            confirmation_shard: confirmation_shard_from_execution_constraints(
                &order.execution_constraints,
            ),
            fee_policy_label: None,
            compute_priority_fee_micro_lamports: None,
            jito_tip_lamports: None,
            optimistic_state: None,
            jito_bundle_id: None,
            jito_accepted_at_ms: None,
            jito_retry_count: None,
            jito_retry_reasons: None,
            partial_status: route.partial_status,
            intermediate_asset_mint: route.intermediate_asset_mint,
            sponsored_gas_eligible: route.sponsored_gas_eligible,
            sponsored_gas_used: route.sponsored_gas_used,
            fee_payer_mode: route.fee_payer_mode,
            inventory_requested: route.inventory_requested,
            inventory_eligible: route.inventory_eligible,
            inventory_used: route.inventory_used,
            inventory_reason: route.inventory_reason,
        }
    }

    pub fn status_response_from_order(order: TradeOrderV2) -> CanonicalStatusResponse {
        let side = CanonicalTradeSide::from_str(&order.side).unwrap_or(CanonicalTradeSide::Buy);
        let token_decimals = token_decimals_from_order(&order);
        let expected_out = order.expected_out.unwrap_or(order.minimum_out).to_string();
        let actual_out = order.actual_out.map(|value| value.to_string());
        let amount_out = if order.status == "confirmed" {
            actual_out.clone().unwrap_or_else(|| expected_out.clone())
        } else {
            expected_out.clone()
        };
        let route = response_route_context(
            &order.token_mint,
            side,
            token_decimals,
            Some(&order.execution_constraints),
            Some(order.adapter.as_str()),
            Some(order.provider.as_str()),
        );
        let public_status = public_status_for_route(&order.status, route.partial_status.as_deref());
        CanonicalStatusResponse {
            order_id: order.order_id.to_string(),
            signature: order.signature,
            status: public_status,
            token_mint: order.token_mint,
            side: order.side,
            input_mint: route.input_mint,
            output_mint: route.output_mint,
            input_decimals: route.input_decimals,
            output_decimals: route.output_decimals,
            route_type: route.route_type,
            execution_strategy: route.execution_strategy,
            legs: route.legs,
            amount_in: order.amount_in.to_string(),
            amount_out,
            minimum_out: order.minimum_out.to_string(),
            expected_out: expected_out.clone(),
            actual_out: actual_out.clone(),
            input_amount_ui: format_amount_ui(&order.amount_in.to_string(), route.input_decimals),
            minimum_output_ui: format_amount_ui(
                &order.minimum_out.to_string(),
                route.output_decimals,
            ),
            expected_output_ui: format_amount_ui(&expected_out, route.output_decimals),
            actual_output_ui: actual_out
                .as_ref()
                .map(|value| format_amount_ui(value, route.output_decimals)),
            token_decimals,
            quote_asset_decimals: quote_asset_decimals_for_route(
                side,
                route.input_decimals,
                route.output_decimals,
            ),
            adapter: route.adapter,
            provider: route.provider,
            quote_id: order.quote_id,
            route_fingerprint: order.route_fingerprint,
            lifecycle_seq: order.lifecycle_seq as u64,
            effective_signer_mode: None,
            fallback_to_privy: None,
            fallback_reason: None,
            error_class: order.error_class,
            retryable: order.retryable,
            unsupported_reason: order.unsupported_reason,
            error_message: order.error_message,
            created_at: order.created_at.timestamp_millis(),
            confirmed_at: order.confirmed_at.map(|dt| dt.timestamp_millis()),
            requested_rail: None,
            accepted_rail: None,
            flow_family: flow_family_from_execution_constraints(&order.execution_constraints),
            submit_shard: submit_shard_from_execution_constraints(&order.execution_constraints),
            confirmation_shard: confirmation_shard_from_execution_constraints(
                &order.execution_constraints,
            ),
            fee_policy_label: None,
            compute_priority_fee_micro_lamports: None,
            jito_tip_lamports: None,
            optimistic_state: None,
            jito_bundle_id: None,
            jito_accepted_at_ms: None,
            jito_retry_count: None,
            jito_retry_reasons: None,
            final_truth_source: None,
            final_truth_at_ms: None,
            partial_status: route.partial_status,
            intermediate_asset_mint: route.intermediate_asset_mint,
            sponsored_gas_eligible: route.sponsored_gas_eligible,
            sponsored_gas_used: route.sponsored_gas_used,
            fee_payer_mode: route.fee_payer_mode,
            inventory_requested: route.inventory_requested,
            inventory_eligible: route.inventory_eligible,
            inventory_used: route.inventory_used,
            inventory_reason: route.inventory_reason,
        }
    }

    fn submit_response_from_create_params(
        params: &CreateTradeOrderV2Params,
    ) -> CanonicalSwapSubmitResponse {
        let side = CanonicalTradeSide::from_str(&params.side).unwrap_or(CanonicalTradeSide::Buy);
        let token_decimals = params.token_decimals.unwrap_or(6) as u8;
        let expected_out = params
            .expected_out
            .unwrap_or(params.minimum_out)
            .to_string();
        let route = response_route_context(
            &params.token_mint,
            side,
            token_decimals,
            Some(&params.execution_constraints),
            Some(&params.adapter),
            Some(&params.provider),
        );
        CanonicalSwapSubmitResponse {
            order_id: params.order_id.to_string(),
            status: public_status_for_route(&params.status, route.partial_status.as_deref()),
            signature: None,
            adapter: route.adapter.clone(),
            provider: route.provider.clone(),
            quote_id: params.quote_id.clone(),
            route_fingerprint: params.route_fingerprint.clone(),
            token_mint: params.token_mint.clone(),
            side: params.side.clone(),
            input_mint: route.input_mint,
            output_mint: route.output_mint,
            input_decimals: route.input_decimals,
            output_decimals: route.output_decimals,
            route_type: route.route_type,
            execution_strategy: route.execution_strategy,
            legs: route.legs,
            amount_in: params.amount_in.to_string(),
            amount_out: expected_out.clone(),
            minimum_out: params.minimum_out.to_string(),
            expected_out: expected_out.clone(),
            actual_out: None,
            input_amount_ui: format_amount_ui(&params.amount_in.to_string(), route.input_decimals),
            minimum_output_ui: format_amount_ui(
                &params.minimum_out.to_string(),
                route.output_decimals,
            ),
            expected_output_ui: format_amount_ui(&expected_out, route.output_decimals),
            actual_output_ui: None,
            token_decimals,
            quote_asset_decimals: quote_asset_decimals_for_route(
                side,
                route.input_decimals,
                route.output_decimals,
            ),
            price: "0".to_string(),
            price_impact_bps: 0,
            effective_signer_mode: None,
            fallback_to_privy: None,
            fallback_reason: None,
            error_class: None,
            error_message: None,
            retryable: None,
            unsupported_reason: None,
            requested_rail: None,
            accepted_rail: None,
            flow_family: flow_family_from_execution_constraints(&params.execution_constraints),
            submit_shard: submit_shard_from_execution_constraints(&params.execution_constraints),
            confirmation_shard: confirmation_shard_from_execution_constraints(
                &params.execution_constraints,
            ),
            fee_policy_label: None,
            compute_priority_fee_micro_lamports: None,
            jito_tip_lamports: None,
            optimistic_state: None,
            jito_bundle_id: None,
            jito_accepted_at_ms: None,
            jito_retry_count: None,
            jito_retry_reasons: None,
            partial_status: route.partial_status,
            intermediate_asset_mint: route.intermediate_asset_mint,
            sponsored_gas_eligible: route.sponsored_gas_eligible,
            sponsored_gas_used: route.sponsored_gas_used,
            fee_payer_mode: route.fee_payer_mode,
            inventory_requested: route.inventory_requested,
            inventory_eligible: route.inventory_eligible,
            inventory_used: route.inventory_used,
            inventory_reason: route.inventory_reason,
        }
    }

    fn status_response_from_pending_payload(
        payload: &PendingTradePayload,
    ) -> CanonicalStatusResponse {
        let side =
            CanonicalTradeSide::from_str(&payload.trade_type).unwrap_or(CanonicalTradeSide::Buy);
        let route = response_route_context(
            &payload.token_mint,
            side,
            payload.token_decimals,
            payload.execution_constraints.as_ref(),
            payload.adapter.as_deref(),
            payload.provider.as_deref(),
        );
        let amount_out = if payload.status == "confirmed" {
            payload
                .actual_out
                .clone()
                .unwrap_or_else(|| payload.expected_out.clone())
        } else {
            payload.expected_out.clone()
        };
        CanonicalStatusResponse {
            order_id: payload.order_id.clone(),
            signature: payload.signature.clone(),
            status: public_status_for_route(&payload.status, route.partial_status.as_deref()),
            token_mint: payload.token_mint.clone(),
            side: payload.trade_type.clone(),
            input_mint: route.input_mint,
            output_mint: route.output_mint,
            input_decimals: route.input_decimals,
            output_decimals: route.output_decimals,
            route_type: route.route_type,
            execution_strategy: route.execution_strategy,
            legs: route.legs,
            amount_in: payload.amount_in.clone(),
            amount_out,
            minimum_out: payload.minimum_out.clone(),
            expected_out: payload.expected_out.clone(),
            actual_out: payload.actual_out.clone(),
            input_amount_ui: format_amount_ui(&payload.amount_in, route.input_decimals),
            minimum_output_ui: format_amount_ui(&payload.minimum_out, route.output_decimals),
            expected_output_ui: format_amount_ui(&payload.expected_out, route.output_decimals),
            actual_output_ui: payload
                .actual_out
                .as_ref()
                .map(|value| format_amount_ui(value, route.output_decimals)),
            token_decimals: payload.token_decimals,
            quote_asset_decimals: quote_asset_decimals_for_route(
                side,
                route.input_decimals,
                route.output_decimals,
            ),
            adapter: payload
                .adapter
                .clone()
                .unwrap_or_else(|| route.adapter.clone()),
            provider: payload
                .provider
                .clone()
                .unwrap_or_else(|| route.provider.clone()),
            quote_id: payload.quote_id.clone(),
            route_fingerprint: payload.route_fingerprint.clone(),
            lifecycle_seq: crate::services::trade_lifecycle::lifecycle_seq_for_payload(payload),
            effective_signer_mode: payload.effective_signer_mode.clone(),
            fallback_to_privy: payload.fallback_to_privy,
            fallback_reason: payload.fallback_reason.clone(),
            error_class: payload.error_class.clone(),
            retryable: payload.retryable,
            unsupported_reason: payload.unsupported_reason.clone(),
            error_message: payload.error_message.clone(),
            created_at: payload.created_at_ms,
            confirmed_at: if payload.status == "confirmed" {
                payload.final_truth_at_ms
            } else {
                None
            },
            requested_rail: payload.requested_rail.clone(),
            accepted_rail: payload.accepted_rail.clone(),
            flow_family: payload
                .execution_constraints
                .as_ref()
                .and_then(flow_family_from_execution_constraints),
            submit_shard: payload
                .execution_constraints
                .as_ref()
                .and_then(submit_shard_from_execution_constraints),
            confirmation_shard: payload
                .execution_constraints
                .as_ref()
                .and_then(confirmation_shard_from_execution_constraints),
            fee_policy_label: payload.fee_policy_label.clone(),
            compute_priority_fee_micro_lamports: payload.compute_priority_fee_micro_lamports,
            jito_tip_lamports: payload.jito_tip_lamports,
            optimistic_state: payload.optimistic_state.clone(),
            jito_bundle_id: payload.jito_bundle_id.clone(),
            jito_accepted_at_ms: payload.jito_accepted_at_ms,
            jito_retry_count: payload.jito_retry_count,
            jito_retry_reasons: payload.jito_retry_reasons.clone(),
            final_truth_source: payload.final_truth_source.clone(),
            final_truth_at_ms: payload.final_truth_at_ms,
            partial_status: route.partial_status,
            intermediate_asset_mint: route.intermediate_asset_mint,
            sponsored_gas_eligible: route.sponsored_gas_eligible,
            sponsored_gas_used: route.sponsored_gas_used,
            fee_payer_mode: route.fee_payer_mode,
            inventory_requested: route.inventory_requested,
            inventory_eligible: route.inventory_eligible,
            inventory_used: route.inventory_used,
            inventory_reason: route.inventory_reason,
        }
    }

    fn queued_create_payload_from_params(
        params: &CreateTradeOrderV2Params,
    ) -> QueuedTradeOrderCreatePayload {
        QueuedTradeOrderCreatePayload {
            order_id: params.order_id,
            user_id: params.user_id,
            idempotency_key: params.idempotency_key.clone(),
            token_mint: params.token_mint.clone(),
            side: params.side.clone(),
            amount_in: params.amount_in,
            minimum_out: params.minimum_out,
            expected_out: params.expected_out,
            status: params.status.clone(),
            adapter: params.adapter.clone(),
            provider: params.provider.clone(),
            quote_id: params.quote_id.clone(),
            route_fingerprint: params.route_fingerprint.clone(),
            valid_until_ms: params.valid_until_ms,
            token_decimals: params.token_decimals,
            quote_asset_decimals: params.quote_asset_decimals,
            fee_breakdown: params.fee_breakdown.clone(),
            execution_constraints: params.execution_constraints.clone(),
            policy_snapshot: params.policy_snapshot.clone(),
        }
    }

    fn create_params_from_payload(
        payload: &QueuedTradeOrderCreatePayload,
    ) -> CreateTradeOrderV2Params {
        CreateTradeOrderV2Params {
            order_id: payload.order_id,
            user_id: payload.user_id,
            idempotency_key: payload.idempotency_key.clone(),
            token_mint: payload.token_mint.clone(),
            side: payload.side.clone(),
            amount_in: payload.amount_in,
            minimum_out: payload.minimum_out,
            expected_out: payload.expected_out,
            status: payload.status.clone(),
            adapter: payload.adapter.clone(),
            provider: payload.provider.clone(),
            quote_id: payload.quote_id.clone(),
            route_fingerprint: payload.route_fingerprint.clone(),
            valid_until_ms: payload.valid_until_ms,
            token_decimals: payload.token_decimals,
            quote_asset_decimals: payload.quote_asset_decimals,
            fee_breakdown: payload.fee_breakdown.clone(),
            execution_constraints: payload.execution_constraints.clone(),
            policy_snapshot: payload.policy_snapshot.clone(),
        }
    }

    fn pending_trade_payload_from_create_params(
        user: &TradingUser,
        params: &CreateTradeOrderV2Params,
        created_at_ms: i64,
        priority_fee: Option<u64>,
    ) -> Result<PendingTradePayload, AppError> {
        let wallet_address = user
            .server_wallet_address
            .clone()
            .ok_or_else(|| AppError::Forbidden("Server wallet address not configured".into()))?;
        Ok(PendingTradePayload {
            order_id: params.order_id.to_string(),
            user_id: user.user_id,
            wallet_address,
            token_mint: params.token_mint.clone(),
            pool_address: String::new(),
            trade_type: params.side.clone(),
            amount_in: params.amount_in.to_string(),
            amount_out: params
                .expected_out
                .unwrap_or(params.minimum_out)
                .to_string(),
            minimum_out: params.minimum_out.to_string(),
            expected_out: params
                .expected_out
                .unwrap_or(params.minimum_out)
                .to_string(),
            actual_out: None,
            token_decimals: params.token_decimals.unwrap_or(6) as u8,
            quote_asset_decimals: params.quote_asset_decimals as u8,
            price: "0".to_string(),
            price_impact_bps: 0,
            priority_fee: priority_fee.map(|fee| fee as i64),
            recipient_address: None,
            created_at_ms,
            status: params.status.clone(),
            signature: None,
            error_message: None,
            adapter: Some(params.adapter.clone()),
            provider: Some(params.provider.clone()),
            quote_id: params.quote_id.clone(),
            route_fingerprint: params.route_fingerprint.clone(),
            error_class: None,
            retryable: None,
            unsupported_reason: None,
            effective_signer_mode: None,
            fallback_to_privy: None,
            fallback_reason: None,
            confirmation_registered_at_ms: None,
            pending_published_at_ms: None,
            requested_rail: None,
            accepted_rail: None,
            fee_policy_label: None,
            compute_priority_fee_micro_lamports: None,
            jito_tip_lamports: None,
            optimistic_state: None,
            jito_bundle_id: None,
            jito_accepted_at_ms: None,
            jito_retry_count: None,
            jito_retry_reasons: None,
            optimistic_applied_at_ms: None,
            optimistic_reverted_at_ms: None,
            final_truth_source: None,
            final_truth_at_ms: None,
            execution_constraints: Some(params.execution_constraints.clone()),
        })
    }

    fn pending_trade_payload_from_create_payload(
        &self,
        user: &TradingUser,
        payload: &QueuedTradeOrderCreatePayload,
        created_at_ms: i64,
        priority_fee: Option<u64>,
    ) -> Result<PendingTradePayload, AppError> {
        Self::pending_trade_payload_from_create_params(
            user,
            &Self::create_params_from_payload(payload),
            created_at_ms,
            priority_fee,
        )
    }
}

fn compute_route_fingerprint(
    adapter: TradeAdapterKind,
    token_mint: &str,
    side: &str,
    amount_in: &str,
    output_amount: &str,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(adapter.as_str());
    hasher.update(":");
    hasher.update(token_mint);
    hasher.update(":");
    hasher.update(side);
    hasher.update(":");
    hasher.update(amount_in);
    hasher.update(":");
    hasher.update(output_amount);
    format!("{:x}", hasher.finalize())
}

fn compute_asset_pair_route_fingerprint(
    input_mint: &str,
    output_mint: &str,
    legs: &[CanonicalQuoteResponse],
) -> String {
    let mut hasher = Sha256::new();
    hasher.update("asset_pair:");
    hasher.update(input_mint);
    hasher.update(":");
    hasher.update(output_mint);
    for leg in legs {
        hasher.update(":");
        hasher.update(&leg.route_fingerprint);
    }
    format!("{:x}", hasher.finalize())
}

fn canonicalize_trade_mint(mint: &str) -> String {
    let trimmed = mint.trim();
    if trimmed.eq_ignore_ascii_case("sol") || trimmed.eq_ignore_ascii_case("wsol") {
        SOL_MINT_STR.to_string()
    } else if trimmed.eq_ignore_ascii_case("usdc") {
        current_cluster_usdc_mint_str().to_string()
    } else {
        trimmed.to_string()
    }
}

fn is_sol_mint(mint: &str) -> bool {
    mint == SOL_MINT_STR
}

fn is_usdc_mint(mint: &str) -> bool {
    is_current_cluster_usdc_mint(mint)
}

fn trade_decimals_for_mint(mint: &str, token_decimals: u8) -> u8 {
    if is_sol_mint(mint) {
        9
    } else if is_usdc_mint(mint) {
        6
    } else {
        token_decimals
    }
}

fn quote_asset_decimals_for_route(
    side: CanonicalTradeSide,
    input_decimals: u8,
    output_decimals: u8,
) -> u8 {
    match side {
        CanonicalTradeSide::Buy => input_decimals,
        CanonicalTradeSide::Sell => output_decimals,
    }
}

fn public_status_for_route(status: &str, partial_status: Option<&str>) -> String {
    partial_status.unwrap_or(status).to_string()
}

fn update_composite_leg_from_quote(
    plan: &mut CompositeExecutionPlan,
    leg_index: usize,
    quote: &CanonicalQuoteResponse,
) {
    if let Some(leg) = plan.legs.get_mut(leg_index) {
        let source_leg = quote.legs.first();
        leg.input_amount = quote.input_amount.clone();
        leg.output_amount = quote.output_amount.clone();
        leg.minimum_out = quote.minimum_out.clone();
        leg.input_amount_ui = quote.input_amount_ui.clone();
        leg.expected_output_ui = quote.expected_output_ui.clone();
        leg.minimum_output_ui = quote.minimum_output_ui.clone();
        leg.input_decimals = quote.input_decimals;
        leg.output_decimals = quote.output_decimals;
        leg.quote_id = Some(quote.quote_id.clone());
        leg.route_fingerprint = Some(quote.route_fingerprint.clone());
        leg.price = Some(quote.price.clone());
        leg.price_impact_bps = Some(quote.price_impact_bps);
        if let Some(source_leg) = source_leg {
            leg.adapter = source_leg.adapter.clone();
            leg.provider = source_leg.provider.clone();
            leg.input_mint = source_leg.input_mint.clone();
            leg.output_mint = source_leg.output_mint.clone();
        }
    }
}

fn set_composite_leg_state(
    plan: &mut CompositeExecutionPlan,
    leg_index: usize,
    status: &str,
    signature: Option<&str>,
) {
    if let Some(leg) = plan.legs.get_mut(leg_index) {
        leg.status = Some(status.to_string());
        leg.signature = signature.map(ToString::to_string);
    }
}

fn parse_composite_plan(execution_constraints: Option<&Value>) -> Option<CompositeExecutionPlan> {
    execution_constraints
        .and_then(|value| value.get("composite_plan"))
        .cloned()
        .and_then(|value| serde_json::from_value::<CompositeExecutionPlan>(value).ok())
}

fn persist_composite_plan(
    execution_constraints: &Value,
    plan: &CompositeExecutionPlan,
) -> Result<Value, AppError> {
    let mut object = execution_constraints
        .as_object()
        .cloned()
        .unwrap_or_default();
    object.insert(
        "composite_plan".to_string(),
        serde_json::to_value(plan)
            .map_err(|e| AppError::Internal(format!("Invalid composite plan: {e}")))?,
    );
    Ok(Value::Object(object))
}

fn provider_for_adapter_name(adapter: &str) -> Option<&'static str> {
    match adapter {
        "pump_stm" => Some(TradeAdapterKind::PumpStm.provider()),
        "jupiter" => Some(TradeAdapterKind::Jupiter.provider()),
        "jupiter_ultra" => Some(TradeAdapterKind::JupiterUltra.provider()),
        "composite_hybrid" => Some(TradeAdapterKind::CompositeSequential.provider()),
        "composite_atomic" => Some(TradeAdapterKind::CompositeAtomic.provider()),
        _ => None,
    }
}

fn resolved_route_identity(
    default_adapter: &str,
    default_provider: &str,
    adapter_override: Option<&str>,
    provider_override: Option<&str>,
) -> (String, String) {
    let adapter = adapter_override
        .map(ToString::to_string)
        .unwrap_or_else(|| default_adapter.to_string());
    let provider = provider_override
        .map(ToString::to_string)
        .or_else(|| provider_for_adapter_name(&adapter).map(ToString::to_string))
        .unwrap_or_else(|| default_provider.to_string());
    (adapter, provider)
}

fn response_route_context(
    token_mint: &str,
    side: CanonicalTradeSide,
    token_decimals: u8,
    execution_constraints: Option<&Value>,
    adapter_override: Option<&str>,
    provider_override: Option<&str>,
) -> ResponseRouteContext {
    if let Some(plan) = parse_composite_plan(execution_constraints) {
        let output_decimals = trade_decimals_for_mint(&plan.output_mint, token_decimals);
        let route_type = plan.route_type.clone();
        let execution_strategy = plan.execution_strategy.clone();
        let adapter_kind = match route_type {
            TradeRouteType::CompositeAtomic => TradeAdapterKind::CompositeAtomic,
            TradeRouteType::Composite => TradeAdapterKind::CompositeSequential,
            TradeRouteType::Direct => TradeAdapterKind::PumpStm,
        };
        let (adapter, provider) = resolved_route_identity(
            adapter_kind.as_str(),
            adapter_kind.provider(),
            adapter_override,
            provider_override,
        );
        return ResponseRouteContext {
            adapter,
            provider,
            input_mint: plan.input_mint,
            output_mint: plan.output_mint,
            input_decimals: trade_decimals_for_mint(
                plan.legs
                    .first()
                    .map(|leg| leg.input_mint.as_str())
                    .unwrap_or(SOL_MINT_STR),
                token_decimals,
            ),
            output_decimals,
            route_type,
            execution_strategy,
            legs: plan.legs,
            partial_status: plan.partial_status,
            intermediate_asset_mint: plan.intermediate_asset_mint,
            sponsored_gas_eligible: Some(plan.sponsored_gas_eligible),
            sponsored_gas_used: Some(plan.sponsored_gas_used),
            fee_payer_mode: plan.fee_payer_mode,
            inventory_requested: Some(plan.inventory_requested),
            inventory_eligible: Some(plan.inventory_eligible),
            inventory_used: Some(false),
            inventory_reason: plan.inventory_reason,
        };
    }

    let (input_mint, output_mint) = direct_input_output_mints(side, token_mint);
    let (adapter, provider) = resolved_route_identity(
        TradeAdapterKind::PumpStm.as_str(),
        TradeAdapterKind::PumpStm.provider(),
        adapter_override,
        provider_override,
    );
    ResponseRouteContext {
        adapter,
        provider,
        input_mint: input_mint.clone(),
        output_mint: output_mint.clone(),
        input_decimals: trade_decimals_for_mint(&input_mint, token_decimals),
        output_decimals: trade_decimals_for_mint(&output_mint, token_decimals),
        route_type: TradeRouteType::Direct,
        execution_strategy: TradeExecutionStrategy::Direct,
        legs: Vec::new(),
        partial_status: None,
        intermediate_asset_mint: None,
        sponsored_gas_eligible: None,
        sponsored_gas_used: None,
        fee_payer_mode: None,
        inventory_requested: None,
        inventory_eligible: None,
        inventory_used: None,
        inventory_reason: None,
    }
}

fn effective_slippage_bps(value: Option<u32>) -> u32 {
    value.unwrap_or(DEFAULT_SLIPPAGE_BPS)
}

fn calculate_minimum_out(output_amount: &str, slippage_bps: u32) -> Result<String, AppError> {
    let output_amount = output_amount
        .parse::<u128>()
        .map_err(|_| AppError::BadRequest("Invalid output amount format".into()))?;
    let minimum_out = output_amount
        .checked_mul((10_000u32.saturating_sub(slippage_bps)) as u128)
        .and_then(|value| value.checked_div(10_000))
        .ok_or_else(|| AppError::Internal("Failed to derive minimum_out".into()))?;
    Ok(minimum_out.to_string())
}

fn effective_priority_fee_for_adapter(
    adapter: TradeAdapterKind,
    requested_priority_fee: Option<u64>,
) -> Option<u64> {
    match adapter {
        TradeAdapterKind::PumpStm => {
            Some(requested_priority_fee.unwrap_or(DEFAULT_STM_PRIORITY_FEE))
        }
        TradeAdapterKind::Jupiter => {
            Some(requested_priority_fee.unwrap_or(DEFAULT_JUPITER_PRIORITY_FEE))
        }
        TradeAdapterKind::CompositeSequential => {
            Some(requested_priority_fee.unwrap_or(DEFAULT_STM_PRIORITY_FEE))
        }
        TradeAdapterKind::CompositeAtomic => {
            Some(requested_priority_fee.unwrap_or(DEFAULT_STM_PRIORITY_FEE))
        }
        TradeAdapterKind::JupiterUltra => requested_priority_fee,
    }
}

fn adapter_swap_result_from_broadcast(
    prepared: PreparedAdapterSwap,
    broadcast: BroadcastResult,
    submit_latency_ms: u64,
) -> AdapterSwapResult {
    let optimistic_state =
        if broadcast.accepted_rail.starts_with("jito") || broadcast.jito_accepted_at_ms.is_some() {
            Some("jito_accepted".to_string())
        } else {
            None
        };
    AdapterSwapResult {
        signature: broadcast.signature,
        amount_out: prepared.amount_out,
        price: prepared.price,
        price_impact_bps: prepared.price_impact_bps,
        requested_rail: prepared.requested_rail,
        accepted_rail: Some(broadcast.accepted_rail),
        fee_policy_label: prepared.fee_policy_label,
        compute_priority_fee_micro_lamports: prepared.compute_priority_fee_micro_lamports,
        jito_tip_lamports: prepared.jito_tip_lamports,
        optimistic_state,
        jito_bundle_id: broadcast.jito_bundle_id,
        jito_accepted_at_ms: broadcast.jito_accepted_at_ms,
        jito_retry_count: broadcast.jito_retry_count,
        jito_retry_reasons: broadcast.jito_retry_reasons,
        effective_signer_mode: Some(prepared.effective_signer_mode),
        fallback_to_privy: Some(prepared.fallback_to_privy),
        fallback_reason: prepared.fallback_reason,
        jupiter_execute_attempt_count: None,
        jupiter_execute_final_outcome: None,
        writable_account_set_hash: None,
        stage_latencies: SwapStageLatencies {
            submit_latency_ms: Some(submit_latency_ms),
            ..prepared.stage_latencies
        },
    }
}

fn priority_fee_policy_for_adapter(adapter: TradeAdapterKind) -> &'static str {
    match adapter {
        TradeAdapterKind::PumpStm => "execution_budget_split",
        TradeAdapterKind::Jupiter => "accepted_not_enforced",
        TradeAdapterKind::CompositeSequential => "execution_budget_split",
        TradeAdapterKind::CompositeAtomic => "execution_budget_split",
        TradeAdapterKind::JupiterUltra => "provider_managed",
    }
}

fn priority_fee_supported_for_adapter(adapter: TradeAdapterKind) -> bool {
    matches!(
        adapter,
        TradeAdapterKind::PumpStm
            | TradeAdapterKind::CompositeSequential
            | TradeAdapterKind::CompositeAtomic
    )
}

fn priority_fee_warnings_for_adapter(adapter: TradeAdapterKind) -> Vec<String> {
    match adapter {
        TradeAdapterKind::PumpStm => Vec::new(),
        TradeAdapterKind::Jupiter => vec!["priority_fee_not_enforced".to_string()],
        TradeAdapterKind::CompositeSequential => Vec::new(),
        TradeAdapterKind::CompositeAtomic => Vec::new(),
        TradeAdapterKind::JupiterUltra => {
            vec!["priority_fee_ignored_provider_managed".to_string()]
        }
    }
}

fn enrich_execution_constraints(
    adapter: TradeAdapterKind,
    mut execution_constraints: Value,
    applied_slippage_bps: u32,
    requested_priority_fee: Option<u64>,
) -> Value {
    let mut object = execution_constraints
        .as_object_mut()
        .cloned()
        .unwrap_or_default();
    object.insert(
        "applied_slippage_bps".to_string(),
        Value::Number(applied_slippage_bps.into()),
    );
    object.insert(
        "priority_fee_policy".to_string(),
        Value::String(priority_fee_policy_for_adapter(adapter).to_string()),
    );
    object.insert(
        "priority_fee_supported".to_string(),
        Value::Bool(priority_fee_supported_for_adapter(adapter)),
    );
    if let Some(priority_fee) = effective_priority_fee_for_adapter(adapter, requested_priority_fee)
    {
        object.insert(
            "effective_priority_fee".to_string(),
            Value::Number(priority_fee.into()),
        );
    }
    Value::Object(object)
}

fn parse_execution_constraint_slippage_bps(execution_constraints: &Value) -> Option<u32> {
    execution_constraints
        .get("applied_slippage_bps")
        .or_else(|| execution_constraints.get("slippage_bps"))
        .and_then(Value::as_u64)
        .and_then(|value| u32::try_from(value).ok())
}

fn parse_execution_constraint_signer_mode(
    execution_constraints: &Value,
) -> Option<TradeSignerMode> {
    match execution_constraints
        .get("requested_signer_mode")
        .and_then(Value::as_str)
    {
        Some("local_delegated_key") => Some(TradeSignerMode::LocalDelegatedKey),
        Some("delegated_session") => Some(TradeSignerMode::DelegatedSession),
        Some("privy_server_wallet") => Some(TradeSignerMode::PrivyServerWallet),
        _ => None,
    }
}

fn validate_strict_quote(
    allow_server_reroute: bool,
    route_fingerprint: Option<&str>,
    quote_valid_until: Option<i64>,
    fresh_route_fingerprint: &str,
) -> Result<(), AppError> {
    if allow_server_reroute {
        return Ok(());
    }

    let quote_valid_until = quote_valid_until.ok_or_else(|| {
        AppError::BadRequest(
            "strict swap requires quote_valid_until or allow_server_reroute=true".into(),
        )
    })?;

    if quote_valid_until <= Utc::now().timestamp_millis() {
        return Err(AppError::QuoteExpired);
    }

    if let Some(expected_fingerprint) = route_fingerprint {
        if expected_fingerprint != fresh_route_fingerprint {
            return Err(AppError::Conflict(
                "Quote route fingerprint mismatch; reroute not allowed".into(),
            ));
        }
    }

    Ok(())
}

fn persist_execution_constraints(
    mut execution_constraints: Value,
    provider_quote: Option<Value>,
) -> Value {
    if let Some(provider_quote) = provider_quote {
        let object = execution_constraints
            .as_object_mut()
            .cloned()
            .unwrap_or_default();
        let mut merged = serde_json::Map::from_iter(object);
        merged.insert("provider_quote".to_string(), provider_quote);
        Value::Object(merged)
    } else {
        execution_constraints
    }
}

fn persist_prepared_execution_cache(
    mut execution_constraints: Value,
    prepared_execution_cache: Option<Value>,
) -> Value {
    if let Some(prepared_execution_cache) = prepared_execution_cache {
        let object = execution_constraints
            .as_object_mut()
            .cloned()
            .unwrap_or_default();
        let mut merged = serde_json::Map::from_iter(object);
        merged.insert(
            "prepared_execution_cache".to_string(),
            prepared_execution_cache,
        );
        Value::Object(merged)
    } else {
        execution_constraints
    }
}

fn parse_prepared_stm_build_cache(value: &Value) -> Option<PreparedStmBuildCache> {
    serde_json::from_value::<PreparedExecutionCacheEnvelope>(value.clone())
        .ok()
        .and_then(|cache| cache.stm)
}

fn parse_prepared_freshness_marker(value: &Value) -> Option<PreparedIntentFreshnessMarker> {
    serde_json::from_value::<PreparedExecutionCacheEnvelope>(value.clone())
        .ok()
        .and_then(|cache| cache.freshness_marker)
}

async fn validate_queued_strict_quote(
    adapter_kind: TradeAdapterKind,
    req: &CanonicalSwapRequest,
    user: Option<&TradingUser>,
    adapter: &dyn TradeExecutionAdapter,
) -> Result<(), AppError> {
    if strict_provider_quote_validation_supported(adapter_kind)
        && !req.allow_server_reroute
        && req.provider_quote.is_some()
    {
        validate_strict_quote(
            false,
            req.route_fingerprint.as_deref(),
            req.quote_valid_until,
            req.route_fingerprint.as_deref().unwrap_or_default(),
        )
    } else {
        let quote_req = CanonicalQuoteRequest {
            token_mint: req.token_mint.clone(),
            side: req.side,
            amount_in: req.amount_in.clone(),
            slippage_bps: effective_slippage_bps(req.slippage_bps),
            slippage_explicit: req.slippage_explicit,
        };
        let fresh_quote = adapter.quote(user, &quote_req).await?;
        validate_strict_quote(
            req.allow_server_reroute,
            req.route_fingerprint.as_deref(),
            req.quote_valid_until,
            &fresh_quote.route_fingerprint,
        )
    }
}

pub(crate) fn token_decimals_from_policy(decimals: Option<i16>) -> u8 {
    decimals
        .and_then(|value| u8::try_from(value).ok())
        .unwrap_or(6)
}

pub(crate) fn token_decimals_from_order(order: &TradeOrderV2) -> u8 {
    token_decimals_from_policy(order.token_decimals)
}

pub(crate) fn input_decimals_for_side(side: CanonicalTradeSide, token_decimals: u8) -> u8 {
    match side {
        CanonicalTradeSide::Buy => 9,
        CanonicalTradeSide::Sell => token_decimals,
    }
}

pub(crate) fn output_decimals_for_side(side: CanonicalTradeSide, token_decimals: u8) -> u8 {
    match side {
        CanonicalTradeSide::Buy => token_decimals,
        CanonicalTradeSide::Sell => 9,
    }
}

pub(crate) fn format_amount_ui(raw: &str, decimals: u8) -> String {
    let raw = raw.trim();
    if raw.is_empty() {
        return "0".to_string();
    }

    let negative = raw.starts_with('-');
    let digits = raw.trim_start_matches('-').trim_start_matches('0');
    let digits = if digits.is_empty() { "0" } else { digits };
    if decimals == 0 {
        return if negative {
            format!("-{digits}")
        } else {
            digits.to_string()
        };
    }

    let decimals = decimals as usize;
    let formatted = if digits.len() <= decimals {
        let mut fractional = "0".repeat(decimals - digits.len());
        fractional.push_str(digits);
        let fractional = fractional.trim_end_matches('0');
        if fractional.is_empty() {
            "0".to_string()
        } else {
            format!("0.{fractional}")
        }
    } else {
        let split_at = digits.len() - decimals;
        let integer = &digits[..split_at];
        let fractional = digits[split_at..].trim_end_matches('0');
        if fractional.is_empty() {
            integer.to_string()
        } else {
            format!("{integer}.{fractional}")
        }
    };

    if negative && formatted != "0" {
        format!("-{formatted}")
    } else {
        formatted
    }
}

fn parse_raw_decimal(raw: &str) -> Result<Decimal, AppError> {
    raw.parse::<u128>()
        .ok()
        .map(|value| value.to_decimal())
        .ok_or_else(|| AppError::BadRequest(format!("Invalid raw amount format: {raw}")))
}

fn parse_provider_expected_out(
    provider_quote: Option<&Value>,
) -> Result<Option<Decimal>, AppError> {
    provider_quote
        .and_then(|quote| quote.get("outAmount").and_then(Value::as_str))
        .map(parse_raw_decimal)
        .transpose()
}

fn parse_provider_expected_out_string(provider_quote: Option<&Value>) -> Option<String> {
    provider_quote
        .and_then(|quote| quote.get("outAmount").and_then(Value::as_str))
        .map(ToString::to_string)
}

fn parse_execution_constraint_expected_out_string(execution_constraints: &Value) -> Option<String> {
    execution_constraints
        .get("expected_out")
        .and_then(Value::as_str)
        .map(ToString::to_string)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StrictExpectedOutSource {
    FreshQuote,
    ExecutionConstraints,
    CachedTrace,
    ProviderQuote,
}

impl StrictExpectedOutSource {
    fn as_str(&self) -> &'static str {
        match self {
            Self::FreshQuote => "fresh_quote",
            Self::ExecutionConstraints => "execution_constraints",
            Self::CachedTrace => "cached_trace",
            Self::ProviderQuote => "provider_quote",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct StrictExpectedOutResolution {
    value: String,
    source: StrictExpectedOutSource,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MinimumOutValidation {
    effective_minimum_out: String,
    reconciled: bool,
}

fn resolve_strict_expected_out(
    fresh_quote: Option<&CanonicalQuoteResponse>,
    execution_constraints: &Value,
    traced_expected_out: Option<&str>,
    provider_quote: Option<&Value>,
) -> Option<StrictExpectedOutResolution> {
    fresh_quote
        .map(|quote| StrictExpectedOutResolution {
            value: quote.output_amount.clone(),
            source: StrictExpectedOutSource::FreshQuote,
        })
        .or_else(|| {
            parse_execution_constraint_expected_out_string(execution_constraints).map(|value| {
                StrictExpectedOutResolution {
                    value,
                    source: StrictExpectedOutSource::ExecutionConstraints,
                }
            })
        })
        .or_else(|| {
            traced_expected_out.map(|value| StrictExpectedOutResolution {
                value: value.to_string(),
                source: StrictExpectedOutSource::CachedTrace,
            })
        })
        .or_else(|| {
            parse_provider_expected_out_string(provider_quote).map(|value| {
                StrictExpectedOutResolution {
                    value,
                    source: StrictExpectedOutSource::ProviderQuote,
                }
            })
        })
}

fn reconcile_requested_minimum_out(
    requested_slippage_bps: Option<u32>,
    allow_server_reroute: bool,
    requested_minimum_out: &str,
    expected_out: Option<&str>,
) -> Result<MinimumOutValidation, AppError> {
    let Some(slippage_bps) = requested_slippage_bps else {
        return Ok(MinimumOutValidation {
            effective_minimum_out: requested_minimum_out.to_string(),
            reconciled: false,
        });
    };
    if allow_server_reroute {
        return Ok(MinimumOutValidation {
            effective_minimum_out: requested_minimum_out.to_string(),
            reconciled: false,
        });
    }
    let expected_out = expected_out.ok_or_else(|| {
        AppError::BadRequest(
            "strict swap with slippage_bps requires an expected_out to validate minimum_out".into(),
        )
    })?;
    let expected_minimum_out = calculate_minimum_out(expected_out, slippage_bps)?;
    Ok(MinimumOutValidation {
        reconciled: expected_minimum_out != requested_minimum_out,
        effective_minimum_out: if expected_minimum_out != requested_minimum_out {
            expected_minimum_out
        } else {
            requested_minimum_out.to_string()
        },
    })
}

fn lifecycle_outbox_payload(
    order: &TradeOrderV2,
    status: &str,
    lifecycle_seq: u64,
    signature: Option<&str>,
    accepted_rail: Option<&str>,
    optimistic_state: Option<&str>,
    jito_accepted_at_ms: Option<i64>,
    error_class: Option<&str>,
    retryable: Option<bool>,
    unsupported_reason: Option<&str>,
    error_message: Option<&str>,
) -> Value {
    json!({
        "order_id": order.order_id,
        "user_id": order.user_id,
        "status": status,
        "token_mint": order.token_mint.clone(),
        "side": order.side.clone(),
        "amount_in": order.amount_in.to_string(),
        "minimum_out": order.minimum_out.to_string(),
        "expected_out": order.expected_out.map(|value| value.to_string()),
        "actual_out": order.actual_out.map(|value| value.to_string()),
        "token_decimals": order.token_decimals,
        "quote_asset_decimals": order.quote_asset_decimals,
        "adapter": order.adapter.clone(),
        "provider": order.provider.clone(),
        "lifecycle_seq": lifecycle_seq,
        "signature": signature,
        "accepted_rail": accepted_rail,
        "optimistic_state": optimistic_state,
        "jito_accepted_at_ms": jito_accepted_at_ms,
        "error_class": error_class,
        "retryable": retryable,
        "unsupported_reason": unsupported_reason,
        "error_message": error_message,
        "created_at": order.created_at.timestamp_millis(),
        "confirmed_at": if status == "confirmed" {
            Some(Utc::now().timestamp_millis())
        } else {
            None::<i64>
        },
    })
}

fn redpanda_submit_enabled() -> bool {
    std::env::var("TRADING_REDPANDA_ENABLED")
        .map(|value| value.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

fn broker_first_submit_required() -> bool {
    !Environment::from_env().is_local()
}

fn async_submit_enabled() -> bool {
    runtime_config().trading_queue.async_submit_enabled
}

fn broker_projection_enabled() -> bool {
    std::env::var("TRADING_BROKER_PROJECTION_ENABLED")
        .map(|value| !value.eq_ignore_ascii_case("false"))
        .unwrap_or(true)
}

fn local_prebroker_fast_lane_enabled() -> bool {
    std::env::var("TRADING_LOCAL_PREBROKER_FAST_LANE")
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(Environment::from_env().is_local())
}

fn jupiter_ultra_enabled() -> bool {
    if std::env::var("TRADING_JUPITER_ULTRA_FORCE")
        .map(|value| value.eq_ignore_ascii_case("true"))
        .unwrap_or(true)
    {
        return true;
    }

    std::env::var("TRADING_JUPITER_ULTRA_ENABLED")
        .map(|value| value.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

fn composite_execution_enabled() -> bool {
    std::env::var("TRADING_STM_COMPOSITE_EXECUTION_ENABLED")
        .map(|value| value.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

fn sequential_composite_confirmation_timeout_secs() -> u64 {
    std::env::var("TRADING_STM_COMPOSITE_CONFIRM_TIMEOUT_SECS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(20)
}

fn enforce_server_wallet(user: &TradingUser) -> Result<(), AppError> {
    if user.server_wallet_id.is_none() {
        return Err(AppError::Forbidden("Server wallet not configured".into()));
    }
    if user.server_wallet_address.is_none() {
        return Err(AppError::Forbidden(
            "Server wallet address not configured".into(),
        ));
    }
    Ok(())
}

fn map_trading_error(err: TradingError) -> AppError {
    match err {
        TradingError::InvalidRequest(msg)
        | TradingError::InvalidAmount(msg)
        | TradingError::SlippageExceeded(msg)
        | TradingError::InsufficientBalance(msg) => AppError::BadRequest(msg),
        TradingError::PoolNotFound(msg) | TradingError::TokenNotFound(msg) => {
            AppError::NotFound(msg)
        }
        TradingError::PoolUnavailable(class) => AppError::PoolUnavailable { class },
        TradingError::RateLimited(msg) => AppError::TooManyRequests(msg),
        TradingError::RateLimitedRetry {
            retry_after_seconds,
        } => AppError::TooManyRequests(format!("Rate limited, retry after {retry_after_seconds}s")),
        TradingError::ServiceUnavailable(msg) => AppError::ServiceUnavailable(msg),
        _ => AppError::Internal(err.to_string()),
    }
}

fn classify_app_error(err: &AppError) -> (String, bool) {
    match err {
        AppError::BadRequest(_) => ("validation_error".to_string(), false),
        AppError::UnsupportedToken { .. } => ("unsupported_token".to_string(), false),
        AppError::PoolUnavailable { .. } => ("pool_unavailable".to_string(), true),
        AppError::ServiceUnavailable(_) => ("provider_unavailable".to_string(), true),
        AppError::TooManyRequests(_) | AppError::TradeQueueOverloaded { .. } => {
            ("rate_limited".to_string(), true)
        }
        AppError::Conflict(_) => ("conflict".to_string(), false),
        _ => ("internal_error".to_string(), true),
    }
}

trait DecimalFromU128 {
    fn to_decimal(self) -> rust_decimal::Decimal;
}

impl DecimalFromU128 for u128 {
    fn to_decimal(self) -> rust_decimal::Decimal {
        rust_decimal::Decimal::from_i128_with_scale(self as i128, 0)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
    use chrono::Utc;
    use db::TradeOrderV2;
    use reqwest::StatusCode;
    use rust_decimal::Decimal;
    use solana_sdk::hash::Hash;
    use solana_sdk::instruction::{AccountMeta, Instruction};
    use solana_sdk::pubkey::Pubkey;
    use solana_sdk::signature::Keypair;
    use solana_sdk::signer::Signer;
    use solana_sdk::transaction::Transaction;
    use uuid::Uuid;

    use super::{
        classify_jupiter_execute_failure, compute_jupiter_route_fingerprint,
        extract_signature_from_signed_transaction_base64, format_amount_ui,
        input_decimals_for_side, is_jupiter_execute_ambiguous_status,
        is_jupiter_execute_retryable_error, local_signer_available_for_wallet,
        map_upstream_http_error, reconcile_requested_minimum_out, resolve_strict_expected_out,
        strict_provider_quote_validation_supported,
        writable_account_set_hash_from_signed_transaction_base64, CanonicalQuoteRequest,
        CanonicalQuoteResponse, CanonicalTradeSide, JupiterUltraAdapter,
        LocalDelegatedSignerAvailabilityRegistry, LocalDelegatedSignerRegistry,
        PendingTradePayload, StrictExpectedOutSource, TradeAdapterKind, TradingV2Orchestrator,
        SOL_MINT_STR,
    };
    use shared::{
        types::{TradeExecutionStrategy, TradeRouteType},
        AppError,
    };

    #[test]
    fn sell_side_input_ui_uses_token_decimals() {
        assert_eq!(input_decimals_for_side(CanonicalTradeSide::Sell, 9), 9);
        assert_eq!(input_decimals_for_side(CanonicalTradeSide::Sell, 5), 5);
    }

    #[test]
    fn format_amount_ui_preserves_non_six_decimal_precision() {
        assert_eq!(format_amount_ui("123456789", 9), "0.123456789");
        assert_eq!(format_amount_ui("123456789", 5), "1234.56789");
    }

    #[test]
    fn local_signer_registry_matches_wallet_id_and_address() {
        let keypair = Arc::new(Keypair::new());
        let wallet_address = keypair.pubkey().to_string();
        let registry = LocalDelegatedSignerRegistry {
            keys_by_handle: Arc::new(HashMap::from([
                ("wallet-id-1".to_string(), keypair.clone()),
                (wallet_address.clone(), keypair.clone()),
            ])),
        };

        assert!(registry
            .find_keypair(Some("wallet-id-1"), Some(wallet_address.as_str()))
            .is_some());
        assert!(registry
            .find_keypair(None, Some(wallet_address.as_str()))
            .is_some());
        assert!(registry.find_keypair(Some("wallet-id-1"), None).is_some());
        assert!(registry.find_keypair(Some("wallet-id-2"), None).is_none());
    }

    #[test]
    fn local_signer_available_works_with_address_only_mapping() {
        let env_key = "TRADING_SESSION_SIGNER_KEYS_JSON";
        let original = std::env::var(env_key).ok();
        let keypair = Keypair::new();
        let wallet_address = keypair.pubkey().to_string();
        let payload = serde_json::json!({
            wallet_address.clone(): keypair.to_base58_string(),
        });
        std::env::set_var(env_key, payload.to_string());

        let available = local_signer_available_for_wallet(None, Some(wallet_address.as_str()));

        if let Some(original) = original {
            std::env::set_var(env_key, original);
        } else {
            std::env::remove_var(env_key);
        }

        assert!(available);
    }

    #[test]
    fn local_signer_availability_registry_supports_non_secret_handle_map() {
        let env_key = "TRADING_SESSION_SIGNER_AVAILABILITY_JSON";
        let original = std::env::var(env_key).ok();
        std::env::set_var(
            env_key,
            serde_json::json!({
                "wallet-id-1": true,
                "wallet-address-1": "enabled",
                "wallet-id-2": false,
            })
            .to_string(),
        );

        let registry =
            LocalDelegatedSignerAvailabilityRegistry::from_env().expect("availability registry");

        if let Some(original) = original {
            std::env::set_var(env_key, original);
        } else {
            std::env::remove_var(env_key);
        }

        assert!(registry.is_available(Some("wallet-id-1"), None));
        assert!(registry.is_available(None, Some("wallet-address-1")));
        assert!(!registry.is_available(Some("wallet-id-2"), None));
    }

    #[test]
    fn extract_signature_from_signed_transaction_base64_reads_legacy_signature() {
        let payer = Keypair::new();
        let recent_blockhash = Hash::new_unique();
        let transaction = Transaction::new_signed_with_payer(
            &[Instruction::new_with_bytes(
                Pubkey::new_unique(),
                &[],
                vec![],
            )],
            Some(&payer.pubkey()),
            &[&payer],
            recent_blockhash,
        );
        let expected_signature = transaction.signatures[0].to_string();
        let encoded = BASE64
            .encode(bincode::serialize(&transaction).expect("serialize signed legacy transaction"));

        let extracted = extract_signature_from_signed_transaction_base64(&encoded)
            .expect("extract signature from signed transaction");

        assert_eq!(extracted, expected_signature);
    }

    #[test]
    fn merge_confirmation_tracking_metadata_preserves_preregistration() {
        let mut payload = PendingTradePayload {
            order_id: "order-1".to_string(),
            user_id: Uuid::new_v4(),
            wallet_address: "wallet-1".to_string(),
            token_mint: "mint-1".to_string(),
            pool_address: String::new(),
            trade_type: "buy".to_string(),
            amount_in: "100".to_string(),
            amount_out: "250".to_string(),
            minimum_out: "250".to_string(),
            expected_out: "250".to_string(),
            actual_out: None,
            token_decimals: 6,
            quote_asset_decimals: 9,
            price: "0".to_string(),
            price_impact_bps: 0,
            priority_fee: None,
            recipient_address: None,
            created_at_ms: 1_700_000_000_000,
            status: "pending".to_string(),
            signature: Some("sig-new".to_string()),
            error_message: None,
            adapter: Some("pump_stm".to_string()),
            provider: Some("streamfun".to_string()),
            quote_id: None,
            route_fingerprint: None,
            error_class: None,
            retryable: None,
            unsupported_reason: None,
            effective_signer_mode: None,
            fallback_to_privy: None,
            fallback_reason: None,
            confirmation_registered_at_ms: None,
            pending_published_at_ms: None,
            requested_rail: None,
            accepted_rail: None,
            fee_policy_label: None,
            compute_priority_fee_micro_lamports: None,
            jito_tip_lamports: None,
            optimistic_state: None,
            jito_bundle_id: None,
            jito_accepted_at_ms: None,
            jito_retry_count: None,
            jito_retry_reasons: None,
            optimistic_applied_at_ms: None,
            optimistic_reverted_at_ms: None,
            final_truth_source: None,
            final_truth_at_ms: None,
            execution_constraints: None,
        };
        let existing = PendingTradePayload {
            confirmation_registered_at_ms: Some(1_700_000_000_100),
            pending_published_at_ms: None,
            ..payload.clone()
        };

        TradingV2Orchestrator::merge_confirmation_tracking_metadata(&mut payload, Some(&existing));

        assert_eq!(
            payload.confirmation_registered_at_ms,
            existing.confirmation_registered_at_ms
        );
        assert_eq!(payload.pending_published_at_ms, None);
    }

    #[test]
    fn queued_submit_response_keeps_internal_placeholder_pricing() {
        let order = TradeOrderV2 {
            order_id: Uuid::new_v4(),
            user_id: Uuid::new_v4(),
            idempotency_key: Some("idem-1".to_string()),
            token_mint: "mint-1".to_string(),
            side: "buy".to_string(),
            amount_in: Decimal::from(100_u64),
            minimum_out: Decimal::from(250_u64),
            expected_out: Some(Decimal::from(250_u64)),
            actual_out: None,
            status: "queued".to_string(),
            lifecycle_seq: 1,
            signature: None,
            adapter: "pump_stm".to_string(),
            provider: "streamfun".to_string(),
            quote_id: Some("quote-1".to_string()),
            route_fingerprint: Some("route-1".to_string()),
            valid_until_ms: Some(1_700_000_000_000),
            token_decimals: Some(6),
            quote_asset_decimals: 9,
            fee_breakdown: serde_json::json!({}),
            execution_constraints: serde_json::json!({}),
            policy_snapshot: serde_json::json!({}),
            error_class: None,
            retryable: None,
            unsupported_reason: None,
            error_message: None,
            created_at: Utc::now(),
            updated_at: Utc::now(),
            confirmed_at: None,
        };

        let response = TradingV2Orchestrator::submit_response_from_order(order);

        assert_eq!(response.status, "queued");
        assert_eq!(response.price, "0");
        assert_eq!(response.price_impact_bps, 0);
    }

    #[test]
    fn queued_status_response_from_placeholder_payload_stays_queued() {
        let payload = PendingTradePayload {
            order_id: "order-1".to_string(),
            user_id: Uuid::new_v4(),
            wallet_address: "wallet-1".to_string(),
            token_mint: "mint-1".to_string(),
            pool_address: "pool-1".to_string(),
            trade_type: "buy".to_string(),
            amount_in: "100".to_string(),
            amount_out: "250".to_string(),
            minimum_out: "250".to_string(),
            expected_out: "250".to_string(),
            actual_out: None,
            token_decimals: 6,
            quote_asset_decimals: 9,
            price: "0".to_string(),
            price_impact_bps: 0,
            priority_fee: None,
            recipient_address: None,
            created_at_ms: 1_700_000_000_000,
            status: "queued".to_string(),
            signature: None,
            error_message: None,
            adapter: Some("pump_stm".to_string()),
            provider: Some("streamfun".to_string()),
            quote_id: Some("quote-1".to_string()),
            route_fingerprint: Some("route-1".to_string()),
            error_class: None,
            retryable: None,
            unsupported_reason: None,
            effective_signer_mode: None,
            fallback_to_privy: None,
            fallback_reason: None,
            confirmation_registered_at_ms: None,
            pending_published_at_ms: None,
            requested_rail: None,
            accepted_rail: None,
            fee_policy_label: None,
            compute_priority_fee_micro_lamports: None,
            jito_tip_lamports: None,
            optimistic_state: None,
            jito_bundle_id: None,
            jito_accepted_at_ms: None,
            jito_retry_count: None,
            jito_retry_reasons: None,
            optimistic_applied_at_ms: None,
            optimistic_reverted_at_ms: None,
            final_truth_source: None,
            final_truth_at_ms: None,
            execution_constraints: None,
        };

        let response = TradingV2Orchestrator::status_response_from_pending_payload(&payload);

        assert_eq!(response.status, "queued");
        assert_eq!(response.amount_out, "250");
        assert_eq!(response.expected_out, "250");
    }

    #[test]
    fn terminal_status_response_uses_final_truth_timestamp_for_confirmed_payload() {
        let payload = PendingTradePayload {
            order_id: "order-1".to_string(),
            user_id: Uuid::new_v4(),
            wallet_address: "wallet-1".to_string(),
            token_mint: "mint-1".to_string(),
            pool_address: "pool-1".to_string(),
            trade_type: "buy".to_string(),
            amount_in: "100".to_string(),
            amount_out: "250".to_string(),
            minimum_out: "250".to_string(),
            expected_out: "250".to_string(),
            actual_out: Some("260".to_string()),
            token_decimals: 6,
            quote_asset_decimals: 9,
            price: "0".to_string(),
            price_impact_bps: 0,
            priority_fee: None,
            recipient_address: None,
            created_at_ms: 1_700_000_000_000,
            status: "confirmed".to_string(),
            signature: Some("sig-1".to_string()),
            error_message: None,
            adapter: Some("pump_stm".to_string()),
            provider: Some("streamfun".to_string()),
            quote_id: Some("quote-1".to_string()),
            route_fingerprint: Some("route-1".to_string()),
            error_class: None,
            retryable: None,
            unsupported_reason: None,
            effective_signer_mode: None,
            fallback_to_privy: None,
            fallback_reason: None,
            confirmation_registered_at_ms: None,
            pending_published_at_ms: None,
            requested_rail: None,
            accepted_rail: Some("jito".to_string()),
            fee_policy_label: None,
            compute_priority_fee_micro_lamports: None,
            jito_tip_lamports: None,
            optimistic_state: Some("chain_observed".to_string()),
            jito_bundle_id: None,
            jito_accepted_at_ms: Some(1_700_000_000_050),
            jito_retry_count: None,
            jito_retry_reasons: None,
            optimistic_applied_at_ms: None,
            optimistic_reverted_at_ms: None,
            final_truth_source: Some("yellowstone".to_string()),
            final_truth_at_ms: Some(1_700_000_000_500),
            execution_constraints: None,
        };

        let response = TradingV2Orchestrator::status_response_from_pending_payload(&payload);

        assert_eq!(response.status, "confirmed");
        assert_eq!(response.confirmed_at, Some(1_700_000_000_500));
        assert_eq!(response.actual_out.as_deref(), Some("260"));
    }

    #[test]
    fn upstream_400_errors_become_bad_request_with_provider_detail() {
        let error = map_upstream_http_error(
            StatusCode::BAD_REQUEST,
            r#"{"error":"No routes found","errorCode":"NO_ROUTES_FOUND"}"#,
            "Jupiter",
            "quote",
        );

        match error {
            AppError::BadRequest(message) => {
                assert_eq!(
                    message,
                    "Jupiter quote rejected request: No routes found (NO_ROUTES_FOUND)"
                );
            }
            other => panic!("expected bad request, got {other:?}"),
        }
    }

    #[test]
    fn upstream_5xx_errors_remain_service_unavailable() {
        let error = map_upstream_http_error(
            StatusCode::BAD_GATEWAY,
            r#"{"error":"upstream overloaded"}"#,
            "Jupiter",
            "quote",
        );

        match error {
            AppError::ServiceUnavailable(message) => {
                assert!(message.contains("Jupiter quote failed with status 502 Bad Gateway"));
                assert!(message.contains("upstream overloaded"));
            }
            other => panic!("expected service unavailable, got {other:?}"),
        }
    }

    #[test]
    fn jupiter_route_fingerprint_ignores_dynamic_quote_fields() {
        let req = CanonicalQuoteRequest {
            token_mint: "mint-1".to_string(),
            side: CanonicalTradeSide::Buy,
            amount_in: "1200000".to_string(),
            slippage_bps: 100,
            slippage_explicit: false,
        };
        let quote_a = serde_json::json!({
            "inputMint": SOL_MINT_STR,
            "outputMint": "mint-1",
            "router": "iris",
            "mode": "ultra",
            "requestId": "req-1",
            "routePlan": [{
                "percent": 100,
                "swapInfo": {
                    "ammKey": "amm-1",
                    "label": "Raydium CLMM",
                    "inputMint": SOL_MINT_STR,
                    "outputMint": "mint-1",
                    "inAmount": "1200000",
                    "outAmount": "135",
                    "feeAmount": "1",
                    "feeMint": SOL_MINT_STR
                }
            }]
        });
        let quote_b = serde_json::json!({
            "inputMint": SOL_MINT_STR,
            "outputMint": "mint-1",
            "router": "iris",
            "mode": "ultra",
            "requestId": "req-2",
            "routePlan": [{
                "percent": 100,
                "swapInfo": {
                    "ammKey": "amm-1",
                    "label": "Raydium CLMM",
                    "inputMint": SOL_MINT_STR,
                    "outputMint": "mint-1",
                    "inAmount": "1200001",
                    "outAmount": "134",
                    "feeAmount": "2",
                    "feeMint": SOL_MINT_STR
                }
            }]
        });

        assert_eq!(
            compute_jupiter_route_fingerprint(&req, &quote_a),
            compute_jupiter_route_fingerprint(&req, &quote_b)
        );
    }

    #[test]
    fn jupiter_route_fingerprint_changes_when_route_shape_changes() {
        let req = CanonicalQuoteRequest {
            token_mint: "mint-1".to_string(),
            side: CanonicalTradeSide::Buy,
            amount_in: "1200000".to_string(),
            slippage_bps: 100,
            slippage_explicit: false,
        };
        let quote_a = serde_json::json!({
            "inputMint": SOL_MINT_STR,
            "outputMint": "mint-1",
            "router": "iris",
            "mode": "ultra",
            "routePlan": [{
                "percent": 100,
                "swapInfo": {
                    "ammKey": "amm-1",
                    "label": "Raydium CLMM",
                    "inputMint": SOL_MINT_STR,
                    "outputMint": "mint-1",
                    "feeMint": SOL_MINT_STR
                }
            }]
        });
        let quote_b = serde_json::json!({
            "inputMint": SOL_MINT_STR,
            "outputMint": "mint-1",
            "router": "iris",
            "mode": "ultra",
            "routePlan": [{
                "percent": 100,
                "swapInfo": {
                    "ammKey": "amm-2",
                    "label": "Raydium CLMM",
                    "inputMint": SOL_MINT_STR,
                    "outputMint": "mint-1",
                    "feeMint": SOL_MINT_STR
                }
            }]
        });

        assert_ne!(
            compute_jupiter_route_fingerprint(&req, &quote_a),
            compute_jupiter_route_fingerprint(&req, &quote_b)
        );
    }

    #[test]
    fn strict_provider_quote_validation_supports_jupiter_ultra() {
        assert!(strict_provider_quote_validation_supported(
            TradeAdapterKind::JupiterUltra
        ));
        assert!(strict_provider_quote_validation_supported(
            TradeAdapterKind::Jupiter
        ));
        assert!(!strict_provider_quote_validation_supported(
            TradeAdapterKind::CompositeAtomic
        ));
    }

    #[test]
    fn strict_swap_reconciles_stale_minimum_out_instead_of_erroring() {
        let validation =
            reconcile_requested_minimum_out(Some(100), false, "518", Some("523")).unwrap();

        assert_eq!(validation.effective_minimum_out, "517");
        assert!(validation.reconciled);
    }

    #[test]
    fn strict_swap_keeps_matching_minimum_out_unchanged() {
        let validation =
            reconcile_requested_minimum_out(Some(100), false, "517", Some("523")).unwrap();

        assert_eq!(validation.effective_minimum_out, "517");
        assert!(!validation.reconciled);
    }

    #[test]
    fn strict_swap_still_requires_expected_out_when_slippage_is_supplied() {
        let error = reconcile_requested_minimum_out(Some(100), false, "517", None)
            .expect_err("missing expected_out should fail");

        match error {
            AppError::BadRequest(message) => {
                assert_eq!(
                    message,
                    "strict swap with slippage_bps requires an expected_out to validate minimum_out"
                );
            }
            other => panic!("expected bad request, got {other:?}"),
        }
    }

    #[test]
    fn allow_server_reroute_skips_strict_minimum_out_reconciliation() {
        let validation =
            reconcile_requested_minimum_out(Some(100), true, "518", Some("523")).unwrap();

        assert_eq!(validation.effective_minimum_out, "518");
        assert!(!validation.reconciled);
    }

    #[test]
    fn strict_expected_out_resolution_prefers_fresh_quote_then_other_sources() {
        let fresh_quote = CanonicalQuoteResponse {
            quote_id: "quote-1".to_string(),
            route_fingerprint: "route-1".to_string(),
            adapter: "jupiter".to_string(),
            provider: "jupiter".to_string(),
            token_mint: "mint-1".to_string(),
            input_mint: SOL_MINT_STR.to_string(),
            output_mint: "mint-1".to_string(),
            input_amount: "1000000".to_string(),
            output_amount: "523".to_string(),
            minimum_out: "517".to_string(),
            input_decimals: 9,
            output_decimals: 6,
            route_type: TradeRouteType::Direct,
            execution_strategy: TradeExecutionStrategy::Direct,
            legs: Vec::new(),
            input_amount_ui: "0.001".to_string(),
            expected_output_ui: "0.000523".to_string(),
            minimum_output_ui: "0.000517".to_string(),
            token_decimals: 6,
            quote_asset_decimals: 9,
            valid_until: 1_700_000_000_000,
            fee_breakdown: serde_json::json!({}),
            execution_constraints: serde_json::json!({"expected_out": "522"}),
            warnings: Vec::new(),
            price: "1".to_string(),
            price_impact_bps: 1,
            provider_quote: Some(serde_json::json!({"outAmount": "521"})),
        };

        let resolved = resolve_strict_expected_out(
            Some(&fresh_quote),
            &serde_json::json!({"expected_out": "520"}),
            Some("519"),
            Some(&serde_json::json!({"outAmount": "518"})),
        )
        .expect("expected_out should resolve");

        assert_eq!(resolved.value, "523");
        assert_eq!(resolved.source, StrictExpectedOutSource::FreshQuote);
    }

    #[test]
    fn jupiter_execute_failure_classifies_slippage_as_bad_request() {
        match classify_jupiter_execute_failure("Slippage tolerance exceeded") {
            AppError::BadRequest(message) => {
                assert_eq!(message, "Slippage tolerance exceeded");
            }
            other => panic!("expected bad request, got {other:?}"),
        }

        assert!(matches!(
            classify_jupiter_execute_failure("order expired"),
            AppError::QuoteExpired
        ));
    }

    #[test]
    fn jupiter_execute_retryability_only_retries_transient_errors() {
        assert!(is_jupiter_execute_retryable_error(
            &AppError::ServiceUnavailable("upstream unavailable".to_string())
        ));
        assert!(is_jupiter_execute_retryable_error(
            &AppError::TooManyRequests("slow down".to_string())
        ));
        assert!(!is_jupiter_execute_retryable_error(&AppError::BadRequest(
            "slippage".to_string()
        )));
    }

    #[test]
    fn jupiter_execute_ambiguous_status_recognizes_pending_like_states() {
        assert!(is_jupiter_execute_ambiguous_status("pending"));
        assert!(is_jupiter_execute_ambiguous_status("processing"));
        assert!(!is_jupiter_execute_ambiguous_status("success"));
        assert!(!is_jupiter_execute_ambiguous_status("failed"));
    }

    #[test]
    fn jupiter_ultra_order_params_omit_slippage_bps_for_managed_default_mode() {
        let params = JupiterUltraAdapter::build_order_params_for_test(
            "mint-1",
            CanonicalTradeSide::Buy,
            "1000000",
            Some("wallet-1"),
            Some(125),
            false,
        );

        assert!(!params.iter().any(|(key, _value)| key == "slippageBps"));
        assert!(params
            .iter()
            .any(|(key, value)| key == "taker" && value == "wallet-1"));
    }

    #[test]
    fn jupiter_ultra_order_params_include_requested_slippage_bps_when_explicit() {
        let params = JupiterUltraAdapter::build_order_params_for_test(
            "mint-1",
            CanonicalTradeSide::Buy,
            "1000000",
            Some("wallet-1"),
            Some(125),
            true,
        );

        assert!(params
            .iter()
            .any(|(key, value)| key == "slippageBps" && value == "125"));
        assert!(params
            .iter()
            .any(|(key, value)| key == "taker" && value == "wallet-1"));
    }

    #[test]
    fn jupiter_ultra_minimum_out_prefers_provider_threshold() {
        let order_json = serde_json::json!({
            "outAmount": "111",
            "otherAmountThreshold": "109"
        });

        let minimum_out = JupiterUltraAdapter::parse_minimum_out(&order_json, 500).unwrap();

        assert_eq!(minimum_out, "109");
    }

    #[test]
    fn writable_account_set_hash_is_stable_for_signed_legacy_transactions() {
        let payer = Keypair::new();
        let recipient = Pubkey::new_unique();
        let instruction = Instruction {
            program_id: Pubkey::new_unique(),
            accounts: vec![
                AccountMeta::new(payer.pubkey(), true),
                AccountMeta::new(recipient, false),
            ],
            data: vec![1, 2, 3],
        };
        let transaction = Transaction::new_signed_with_payer(
            &[instruction],
            Some(&payer.pubkey()),
            &[&payer],
            Hash::new_unique(),
        );
        let encoded = BASE64.encode(bincode::serialize(&transaction).unwrap());

        let hash_a = writable_account_set_hash_from_signed_transaction_base64(&encoded)
            .expect("writable hash should exist");
        let hash_b = writable_account_set_hash_from_signed_transaction_base64(&encoded)
            .expect("writable hash should exist");

        assert_eq!(hash_a, hash_b);
        assert!(!hash_a.is_empty());
    }

    fn sample_direct_external_order() -> TradeOrderV2 {
        TradeOrderV2 {
            order_id: Uuid::new_v4(),
            user_id: Uuid::new_v4(),
            idempotency_key: Some("idem-external".to_string()),
            token_mint: "3NZ9JMVBmGAqocybic2c7LQCJScmgsAZ6vQqTDzcqmJh".to_string(),
            side: "buy".to_string(),
            amount_in: Decimal::from(1_000_000u64),
            minimum_out: Decimal::from(123u64),
            expected_out: Some(Decimal::from(125u64)),
            actual_out: None,
            status: "confirmed".to_string(),
            lifecycle_seq: 3,
            signature: Some("sig-external".to_string()),
            adapter: "jupiter_ultra".to_string(),
            provider: "jupiter".to_string(),
            quote_id: Some("quote-external".to_string()),
            route_fingerprint: Some("route-external".to_string()),
            valid_until_ms: Some(1_700_000_000_000),
            token_decimals: Some(8),
            quote_asset_decimals: 9,
            fee_breakdown: serde_json::json!({}),
            execution_constraints: serde_json::json!({
                "flow_family": "jupiter_managed",
                "input_mint": SOL_MINT_STR,
                "output_mint": "3NZ9JMVBmGAqocybic2c7LQCJScmgsAZ6vQqTDzcqmJh"
            }),
            policy_snapshot: serde_json::json!({}),
            error_class: None,
            retryable: None,
            unsupported_reason: None,
            error_message: None,
            created_at: Utc::now(),
            updated_at: Utc::now(),
            confirmed_at: Some(Utc::now()),
        }
    }

    #[test]
    fn submit_response_from_order_preserves_direct_external_route_identity() {
        let response =
            TradingV2Orchestrator::submit_response_from_order(sample_direct_external_order());

        assert_eq!(response.adapter, "jupiter_ultra");
        assert_eq!(response.provider, "jupiter");
        assert_eq!(response.route_type, TradeRouteType::Direct);
        assert_eq!(response.flow_family.as_deref(), Some("jupiter_managed"));
    }

    #[test]
    fn status_response_from_order_preserves_direct_external_route_identity() {
        let response =
            TradingV2Orchestrator::status_response_from_order(sample_direct_external_order());

        assert_eq!(response.adapter, "jupiter_ultra");
        assert_eq!(response.provider, "jupiter");
        assert_eq!(response.route_type, TradeRouteType::Direct);
        assert_eq!(response.flow_family.as_deref(), Some("jupiter_managed"));
    }
}
