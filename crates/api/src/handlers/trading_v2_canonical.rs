use std::str::FromStr;

use axum::{
    extract::{Extension, State},
    response::Json,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use shared::{
    types::{TradeExecutionStrategy, TradeRouteLegData, TradeRouteType},
    AppError, CorrelationId, Result,
};
use tracing::instrument;
use utoipa::ToSchema;
use uuid::Uuid;

use crate::handlers::trading_protection::enforce_trade_admission;
use crate::metrics::trading_lifecycle_metrics;
use crate::middleware::TradingUser;
use crate::services::trade_latency;
use crate::services::trading_hot_path::{PrepareTradeCommitRequest, TradingHotPathService};
use crate::services::trading_v2_core::{
    AssetPairQuoteRequest, AssetPairSwapRequest, CanonicalStatusResponse,
    CanonicalSwapSubmitResponse, TradingV2Orchestrator,
};
use crate::state::AppState;

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct TradeQuoteRequestV2 {
    /// Input asset mint. Accepts canonical mint addresses; `SOL` aliases are normalized server-side.
    pub input_mint: String,
    /// Output asset mint. Supported STM pairs are `SOL <-> STM` and `USDC <-> STM`.
    pub output_mint: String,
    /// Raw input amount in base units for `input_mint`.
    pub amount_in: String,
    /// Optional slippage tolerance in basis points.
    #[serde(default)]
    pub slippage_bps: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TradeQuoteResponseV2 {
    /// Server-generated quote identifier for the aggregate route.
    pub quote_id: String,
    /// Stable fingerprint describing the selected route.
    pub route_fingerprint: String,
    pub adapter: String,
    pub provider: String,
    pub input_mint: String,
    pub output_mint: String,
    pub input_decimals: u8,
    pub output_decimals: u8,
    pub route_type: TradeRouteType,
    pub execution_strategy: TradeExecutionStrategy,
    /// Ordered execution legs for direct or composite routes.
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
    pub fee_breakdown: serde_json::Value,
    pub execution_constraints: serde_json::Value,
    pub warnings: Vec<String>,
    pub price: String,
    pub price_impact_bps: i32,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct TradeSwapRequestV2 {
    /// Input asset mint for the trade. Supported STM pairs are `SOL <-> STM` and `USDC <-> STM`.
    pub input_mint: String,
    /// Output asset mint for the trade. `USDC -> STM` executes atomically; `STM -> USDC` executes sequentially.
    pub output_mint: String,
    /// Raw input amount in base units for `input_mint`.
    pub amount_in: String,
    /// Aggregate minimum acceptable output in base units for `output_mint`.
    pub minimum_out: String,
    /// Optional slippage tolerance in basis points.
    #[serde(default)]
    pub slippage_bps: Option<u32>,
    /// User-facing priority fee budget. STM execution may split this into compute fee plus Jito tip.
    #[serde(default)]
    pub priority_fee: Option<u64>,
    #[serde(default)]
    pub idempotency_key: Option<String>,
    /// Optional quote identifier returned by `/api/v2/trade/quote`.
    #[serde(default)]
    pub quote_id: Option<String>,
    /// Optional route fingerprint returned by `/api/v2/trade/quote`.
    #[serde(default)]
    pub route_fingerprint: Option<String>,
    /// Optional quote expiry timestamp returned by `/api/v2/trade/quote`.
    #[serde(default)]
    pub quote_valid_until: Option<i64>,
    /// Whether the backend may refresh or reroute after quote staleness.
    #[serde(default)]
    pub allow_server_reroute: bool,
    /// Prepared intent identifier returned by the hot-path prepare flow.
    #[serde(default)]
    pub prepared_intent_id: Option<String>,
    /// Delegated signing session identifier for server-side signing.
    #[serde(default)]
    pub delegated_session_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TradeSubmitResponseV2 {
    pub order_id: String,
    pub status: String,
    pub signature: Option<String>,
    pub trade_type: String,
    pub token_mint: String,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actual_out: Option<String>,
    pub input_amount_ui: String,
    pub minimum_output_ui: String,
    pub expected_output_ui: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actual_output_ui: Option<String>,
    pub token_decimals: u8,
    pub quote_asset_decimals: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price_impact_bps: Option<i32>,
    pub recipient: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub adapter: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quote_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub route_fingerprint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_class: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unsupported_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effective_signer_mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fallback_to_privy: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fallback_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_rail: Option<String>,
    /// Execution rail that first accepted the signed transaction or bundle.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub accepted_rail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flow_family: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub submit_shard: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub confirmation_shard: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fee_policy_label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compute_priority_fee_micro_lamports: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jito_tip_lamports: Option<u64>,
    /// Provisional execution state such as `jito_accepted`; not canonical confirmation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub optimistic_state: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jito_bundle_id: Option<String>,
    /// Millisecond timestamp for the provisional Jito acceptance signal.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jito_accepted_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jito_retry_count: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jito_retry_reasons: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partial_status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub intermediate_asset_mint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sponsored_gas_eligible: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sponsored_gas_used: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fee_payer_mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inventory_requested: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inventory_eligible: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inventory_used: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inventory_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TradeStatusResponse {
    pub order_id: Option<String>,
    pub signature: Option<String>,
    pub status: String,
    pub trade_type: String,
    pub token_mint: String,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actual_out: Option<String>,
    pub input_amount_ui: String,
    pub minimum_output_ui: String,
    pub expected_output_ui: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actual_output_ui: Option<String>,
    pub token_decimals: u8,
    pub quote_asset_decimals: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price_impact_bps: Option<i32>,
    pub recipient: Option<String>,
    pub created_at: i64,
    pub confirmed_at: Option<i64>,
    pub error_message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lifecycle_seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub adapter: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quote_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub route_fingerprint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_class: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unsupported_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effective_signer_mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fallback_to_privy: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fallback_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_rail: Option<String>,
    /// Execution rail that first accepted the signed transaction or bundle.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub accepted_rail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flow_family: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub submit_shard: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub confirmation_shard: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fee_policy_label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compute_priority_fee_micro_lamports: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jito_tip_lamports: Option<u64>,
    /// Provisional execution state such as `jito_accepted`; not canonical confirmation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub optimistic_state: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jito_bundle_id: Option<String>,
    /// Millisecond timestamp for the provisional Jito acceptance signal.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jito_accepted_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jito_retry_count: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jito_retry_reasons: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub final_truth_source: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub final_truth_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partial_status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub intermediate_asset_mint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sponsored_gas_eligible: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sponsored_gas_used: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fee_payer_mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inventory_requested: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inventory_eligible: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inventory_used: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inventory_reason: Option<String>,
}

#[utoipa::path(
    post,
    path = "/api/v2/trade/quote",
    summary = "Quote a pair-based STM trade",
    description = "Pair-based quote endpoint for direct `SOL <-> STM` routes and composite `USDC <-> STM` routes. Responses include route type, execution strategy, and ordered legs.",
    request_body = TradeQuoteRequestV2,
    responses(
        (status = 200, description = "Quote generated", body = TradeQuoteResponseV2),
        (status = 400, description = "Invalid request")
    ),
    tag = "TradingV2"
)]
#[instrument(skip(state, correlation_id), fields(input_mint = %request.input_mint, output_mint = %request.output_mint))]
pub async fn post_trade_quote_v2(
    State(state): State<AppState>,
    Extension(correlation_id): Extension<CorrelationId>,
    Json(request): Json<TradeQuoteRequestV2>,
) -> Result<Json<TradeQuoteResponseV2>> {
    let _ = &correlation_id;
    let api_received_at_ms = chrono::Utc::now().timestamp_millis();
    let trading_cache = state.trading_cache.clone();

    let orchestrator = TradingV2Orchestrator::new(state.clone())?;
    let quote = orchestrator
        .quote_asset_pair(
            None,
            AssetPairQuoteRequest {
                input_mint: request.input_mint.clone(),
                output_mint: request.output_mint.clone(),
                amount_in: request.amount_in,
                slippage_bps: request.slippage_bps.unwrap_or(100),
                slippage_explicit: request.slippage_bps.is_some(),
            },
        )
        .await?;
    trade_latency::record_v2_quote_completed(
        trading_cache.as_deref(),
        &quote.quote_id,
        &quote.token_mint,
        &quote.route_fingerprint,
        &quote.output_amount,
        quote.provider_quote.clone(),
        api_received_at_ms,
        chrono::Utc::now().timestamp_millis(),
    )
    .await;

    Ok(Json(TradeQuoteResponseV2 {
        quote_id: quote.quote_id,
        route_fingerprint: quote.route_fingerprint,
        adapter: quote.adapter,
        provider: quote.provider,
        input_mint: quote.input_mint,
        output_mint: quote.output_mint,
        input_decimals: quote.input_decimals,
        output_decimals: quote.output_decimals,
        route_type: quote.route_type,
        execution_strategy: quote.execution_strategy,
        legs: quote.legs,
        input_amount: quote.input_amount,
        output_amount: quote.output_amount,
        minimum_out: quote.minimum_out,
        input_amount_ui: quote.input_amount_ui,
        expected_output_ui: quote.expected_output_ui,
        minimum_output_ui: quote.minimum_output_ui,
        token_decimals: quote.token_decimals,
        quote_asset_decimals: quote.quote_asset_decimals,
        valid_until: quote.valid_until,
        fee_breakdown: quote.fee_breakdown,
        execution_constraints: quote.execution_constraints,
        warnings: quote.warnings,
        price: quote.price,
        price_impact_bps: quote.price_impact_bps,
    }))
}

#[utoipa::path(
    post,
    path = "/api/v2/trade/swap",
    summary = "Submit a pair-based STM trade",
    description = "Canonical pair-based swap endpoint. `USDC -> STM` uses the atomic composite adapter, while `STM -> USDC` uses sequential STM-then-Ultra execution.",
    request_body = TradeSwapRequestV2,
    responses(
        (status = 200, description = "Trade submitted", body = TradeSubmitResponseV2),
        (status = 400, description = "Invalid request"),
        (status = 429, description = "Rate limited"),
        (status = 503, description = "Service unavailable")
    ),
    tag = "TradingV2",
    security(("bearer_auth" = []))
)]
#[instrument(skip(state, user, correlation_id), fields(input_mint = %request.input_mint, output_mint = %request.output_mint))]
pub async fn swap_handler_v2(
    user: TradingUser,
    State(state): State<AppState>,
    Extension(correlation_id): Extension<CorrelationId>,
    Json(request): Json<TradeSwapRequestV2>,
) -> Result<Json<TradeSubmitResponseV2>> {
    let _ = &correlation_id;
    let start = std::time::Instant::now();
    let api_received_at_ms = chrono::Utc::now().timestamp_millis();
    let trading_cache = state.trading_cache.clone();

    let orchestrator = TradingV2Orchestrator::new(state.clone())?;
    let flow_family = orchestrator
        .flow_family_for_asset_pair(&request.input_mint, &request.output_mint)
        .await?;
    enforce_trade_admission(&state, user.user_id, flow_family).await?;
    let input_mint = request.input_mint.clone();
    let quote_id = request.quote_id.clone();
    let submit = if let Some(prepared_intent_id) = request.prepared_intent_id.clone() {
        let hot_path = TradingHotPathService::new(state.clone());
        let (swap_request, _intent, validation) = hot_path
            .resolve_commit_swap_request(
                &user,
                PrepareTradeCommitRequest {
                    prepared_intent_id,
                    expected_client_sequence: None,
                    idempotency_key: request.idempotency_key.clone(),
                    delegated_session_id: request.delegated_session_id.clone(),
                },
            )
            .await?;
        trading_lifecycle_metrics().record_stage_latency_ms(
            "v2",
            match validation {
                crate::services::trading_hot_path::CommitValidationResult::Fresh => {
                    "prepare_commit_fresh"
                }
                crate::services::trading_hot_path::CommitValidationResult::Refreshed => {
                    "prepare_commit_refreshed"
                }
            },
            1,
        );
        orchestrator.swap(&user, swap_request).await?
    } else {
        orchestrator
            .swap_asset_pair(
                &user,
                AssetPairSwapRequest {
                    input_mint: request.input_mint,
                    output_mint: request.output_mint,
                    amount_in: request.amount_in,
                    minimum_out: request.minimum_out,
                    slippage_bps: request.slippage_bps,
                    slippage_explicit: request.slippage_bps.is_some(),
                    priority_fee: request.priority_fee,
                    idempotency_key: request.idempotency_key,
                    quote_id: request.quote_id,
                    route_fingerprint: request.route_fingerprint,
                    quote_valid_until: request.quote_valid_until,
                    allow_server_reroute: request.allow_server_reroute,
                    prepared_intent_id: None,
                    delegated_session_id: request.delegated_session_id,
                },
            )
            .await?
    };
    let ack_latency_ms = start.elapsed().as_millis() as u64;
    let ack_returned_at_ms = chrono::Utc::now().timestamp_millis();
    trading_lifecycle_metrics().record_submit_ack_latency_ms(ack_latency_ms);
    trading_lifecycle_metrics().record_stage_latency_ms("v2", "api_to_ack", ack_latency_ms);
    trade_latency::promote_v2_quote_trace_to_order(
        trading_cache.as_deref(),
        quote_id.as_deref(),
        &submit.order_id,
        &input_mint,
        api_received_at_ms,
        ack_returned_at_ms,
    )
    .await;

    Ok(Json(map_submit_response(submit)))
}

#[utoipa::path(
    get,
    path = "/api/v2/trade/{order_id}/status",
    params(("order_id" = String, Path, description = "Order ID")),
    responses(
        (status = 200, description = "Trade status", body = TradeStatusResponse),
        (status = 404, description = "Trade not found")
    ),
    tag = "TradingV2",
    security(("bearer_auth" = []))
)]
#[instrument(skip(state, user, correlation_id), fields(order_id = %order_id))]
pub async fn get_trade_status_v2(
    user: TradingUser,
    State(state): State<AppState>,
    Extension(correlation_id): Extension<CorrelationId>,
    axum::extract::Path(order_id): axum::extract::Path<String>,
) -> Result<Json<TradeStatusResponse>> {
    let _ = &correlation_id;
    let order_id = Uuid::parse_str(&order_id)
        .map_err(|_| AppError::BadRequest("order_id must be a valid UUID".into()))?;

    let orchestrator = TradingV2Orchestrator::new(state)?;
    let status = orchestrator.status(user.user_id, order_id).await?;
    Ok(Json(map_status_response(status)))
}

pub(crate) async fn ws_trade_quote(
    state: AppState,
    _correlation_id: CorrelationId,
    request: TradeQuoteRequestV2,
) -> Result<TradeQuoteResponseV2> {
    let orchestrator = TradingV2Orchestrator::new(state)?;
    let quote = orchestrator
        .quote_asset_pair(
            None,
            AssetPairQuoteRequest {
                input_mint: request.input_mint,
                output_mint: request.output_mint,
                amount_in: request.amount_in,
                slippage_bps: request.slippage_bps.unwrap_or(100),
                slippage_explicit: request.slippage_bps.is_some(),
            },
        )
        .await?;

    Ok(TradeQuoteResponseV2 {
        quote_id: quote.quote_id,
        route_fingerprint: quote.route_fingerprint,
        adapter: quote.adapter,
        provider: quote.provider,
        input_mint: quote.input_mint,
        output_mint: quote.output_mint,
        input_decimals: quote.input_decimals,
        output_decimals: quote.output_decimals,
        route_type: quote.route_type,
        execution_strategy: quote.execution_strategy,
        legs: quote.legs,
        input_amount: quote.input_amount,
        output_amount: quote.output_amount,
        minimum_out: quote.minimum_out,
        input_amount_ui: quote.input_amount_ui,
        expected_output_ui: quote.expected_output_ui,
        minimum_output_ui: quote.minimum_output_ui,
        token_decimals: quote.token_decimals,
        quote_asset_decimals: quote.quote_asset_decimals,
        valid_until: quote.valid_until,
        fee_breakdown: quote.fee_breakdown,
        execution_constraints: quote.execution_constraints,
        warnings: quote.warnings,
        price: quote.price,
        price_impact_bps: quote.price_impact_bps,
    })
}

pub(crate) async fn ws_trade_swap(
    user: TradingUser,
    state: AppState,
    _correlation_id: CorrelationId,
    request: TradeSwapRequestV2,
) -> Result<TradeSubmitResponseV2> {
    let orchestrator = TradingV2Orchestrator::new(state.clone())?;
    let submit = if let Some(prepared_intent_id) = request.prepared_intent_id.clone() {
        let hot_path = TradingHotPathService::new(state);
        let (swap_request, _intent, _validation) = hot_path
            .resolve_commit_swap_request(
                &user,
                PrepareTradeCommitRequest {
                    prepared_intent_id,
                    expected_client_sequence: None,
                    idempotency_key: request.idempotency_key.clone(),
                    delegated_session_id: request.delegated_session_id.clone(),
                },
            )
            .await?;
        let submit = orchestrator.swap(&user, swap_request).await?;
        submit
    } else {
        orchestrator
            .swap_asset_pair(
                &user,
                AssetPairSwapRequest {
                    input_mint: request.input_mint,
                    output_mint: request.output_mint,
                    amount_in: request.amount_in,
                    minimum_out: request.minimum_out,
                    slippage_bps: request.slippage_bps,
                    slippage_explicit: request.slippage_bps.is_some(),
                    priority_fee: request.priority_fee,
                    idempotency_key: request.idempotency_key,
                    quote_id: request.quote_id,
                    route_fingerprint: request.route_fingerprint,
                    quote_valid_until: request.quote_valid_until,
                    allow_server_reroute: request.allow_server_reroute,
                    prepared_intent_id: None,
                    delegated_session_id: request.delegated_session_id,
                },
            )
            .await?
    };

    Ok(map_submit_response(submit))
}

pub(crate) async fn ws_trade_status(
    user: TradingUser,
    state: AppState,
    _correlation_id: CorrelationId,
    order_id: String,
) -> Result<TradeStatusResponse> {
    let order_id = Uuid::parse_str(&order_id)
        .map_err(|_| AppError::BadRequest("trade.status now requires order_id (UUID)".into()))?;

    let orchestrator = TradingV2Orchestrator::new(state)?;
    let status = orchestrator.status(user.user_id, order_id).await?;
    Ok(map_status_response(status))
}

fn map_submit_response(data: CanonicalSwapSubmitResponse) -> TradeSubmitResponseV2 {
    let price = graphable_submit_price(&data.price);
    let price_impact_bps = price.as_ref().map(|_| data.price_impact_bps);

    TradeSubmitResponseV2 {
        order_id: data.order_id,
        status: data.status,
        signature: data.signature,
        trade_type: data.side,
        token_mint: data.token_mint,
        input_mint: data.input_mint,
        output_mint: data.output_mint,
        input_decimals: data.input_decimals,
        output_decimals: data.output_decimals,
        route_type: data.route_type,
        execution_strategy: data.execution_strategy,
        legs: data.legs,
        amount_in: data.amount_in,
        amount_out: data.amount_out,
        minimum_out: data.minimum_out,
        expected_out: data.expected_out,
        actual_out: data.actual_out,
        input_amount_ui: data.input_amount_ui,
        minimum_output_ui: data.minimum_output_ui,
        expected_output_ui: data.expected_output_ui,
        actual_output_ui: data.actual_output_ui,
        token_decimals: data.token_decimals,
        quote_asset_decimals: data.quote_asset_decimals,
        price,
        price_impact_bps,
        recipient: None,
        adapter: Some(data.adapter),
        provider: Some(data.provider),
        quote_id: data.quote_id,
        route_fingerprint: data.route_fingerprint,
        error_class: data.error_class,
        retryable: data.retryable,
        unsupported_reason: data.unsupported_reason,
        effective_signer_mode: data.effective_signer_mode,
        fallback_to_privy: data.fallback_to_privy,
        fallback_reason: data.fallback_reason,
        requested_rail: data.requested_rail,
        accepted_rail: data.accepted_rail,
        flow_family: data.flow_family,
        submit_shard: data.submit_shard,
        confirmation_shard: data.confirmation_shard,
        fee_policy_label: data.fee_policy_label,
        compute_priority_fee_micro_lamports: data.compute_priority_fee_micro_lamports,
        jito_tip_lamports: data.jito_tip_lamports,
        optimistic_state: data.optimistic_state,
        jito_bundle_id: data.jito_bundle_id,
        jito_accepted_at_ms: data.jito_accepted_at_ms,
        jito_retry_count: data.jito_retry_count,
        jito_retry_reasons: data.jito_retry_reasons,
        partial_status: data.partial_status,
        intermediate_asset_mint: data.intermediate_asset_mint,
        sponsored_gas_eligible: data.sponsored_gas_eligible,
        sponsored_gas_used: data.sponsored_gas_used,
        fee_payer_mode: data.fee_payer_mode,
        inventory_requested: data.inventory_requested,
        inventory_eligible: data.inventory_eligible,
        inventory_used: data.inventory_used,
        inventory_reason: data.inventory_reason,
    }
}

fn graphable_submit_price(raw: &str) -> Option<String> {
    Decimal::from_str(raw)
        .ok()
        .filter(|value| *value > Decimal::ZERO)
        .map(|_| raw.to_string())
}

fn map_status_response(data: CanonicalStatusResponse) -> TradeStatusResponse {
    TradeStatusResponse {
        order_id: Some(data.order_id),
        signature: data.signature,
        status: data.status,
        trade_type: data.side,
        token_mint: data.token_mint,
        input_mint: data.input_mint,
        output_mint: data.output_mint,
        input_decimals: data.input_decimals,
        output_decimals: data.output_decimals,
        route_type: data.route_type,
        execution_strategy: data.execution_strategy,
        legs: data.legs,
        amount_in: data.amount_in,
        amount_out: data.amount_out,
        minimum_out: data.minimum_out,
        expected_out: data.expected_out,
        actual_out: data.actual_out,
        input_amount_ui: data.input_amount_ui,
        minimum_output_ui: data.minimum_output_ui,
        expected_output_ui: data.expected_output_ui,
        actual_output_ui: data.actual_output_ui,
        token_decimals: data.token_decimals,
        quote_asset_decimals: data.quote_asset_decimals,
        price: None,
        price_impact_bps: None,
        recipient: None,
        created_at: data.created_at,
        confirmed_at: data.confirmed_at,
        error_message: data.error_message,
        lifecycle_seq: Some(data.lifecycle_seq),
        adapter: Some(data.adapter),
        provider: Some(data.provider),
        quote_id: data.quote_id,
        route_fingerprint: data.route_fingerprint,
        error_class: data.error_class,
        retryable: data.retryable,
        unsupported_reason: data.unsupported_reason,
        effective_signer_mode: data.effective_signer_mode,
        fallback_to_privy: data.fallback_to_privy,
        fallback_reason: data.fallback_reason,
        requested_rail: data.requested_rail,
        accepted_rail: data.accepted_rail,
        flow_family: data.flow_family,
        submit_shard: data.submit_shard,
        confirmation_shard: data.confirmation_shard,
        fee_policy_label: data.fee_policy_label,
        compute_priority_fee_micro_lamports: data.compute_priority_fee_micro_lamports,
        jito_tip_lamports: data.jito_tip_lamports,
        optimistic_state: data.optimistic_state,
        jito_bundle_id: data.jito_bundle_id,
        jito_accepted_at_ms: data.jito_accepted_at_ms,
        jito_retry_count: data.jito_retry_count,
        jito_retry_reasons: data.jito_retry_reasons,
        final_truth_source: data.final_truth_source,
        final_truth_at_ms: data.final_truth_at_ms,
        partial_status: data.partial_status,
        intermediate_asset_mint: data.intermediate_asset_mint,
        sponsored_gas_eligible: data.sponsored_gas_eligible,
        sponsored_gas_used: data.sponsored_gas_used,
        fee_payer_mode: data.fee_payer_mode,
        inventory_requested: data.inventory_requested,
        inventory_eligible: data.inventory_eligible,
        inventory_used: data.inventory_used,
        inventory_reason: data.inventory_reason,
    }
}

#[cfg(test)]
mod tests {
    use super::{graphable_submit_price, map_submit_response};
    use crate::services::trading_v2_core::CanonicalSwapSubmitResponse;
    use shared::types::{TradeExecutionStrategy, TradeRouteType};

    fn submit_response(
        price: &str,
        price_impact_bps: i32,
        status: &str,
    ) -> CanonicalSwapSubmitResponse {
        CanonicalSwapSubmitResponse {
            order_id: "order-1".to_string(),
            status: status.to_string(),
            signature: None,
            adapter: "pump_stm".to_string(),
            provider: "streamfun".to_string(),
            quote_id: Some("quote-1".to_string()),
            route_fingerprint: Some("route-1".to_string()),
            token_mint: "mint-1".to_string(),
            side: "buy".to_string(),
            input_mint: "So11111111111111111111111111111111111111112".to_string(),
            output_mint: "mint-1".to_string(),
            input_decimals: 9,
            output_decimals: 6,
            route_type: TradeRouteType::Direct,
            execution_strategy: TradeExecutionStrategy::Direct,
            legs: Vec::new(),
            amount_in: "100".to_string(),
            amount_out: "250".to_string(),
            minimum_out: "250".to_string(),
            expected_out: "250".to_string(),
            actual_out: None,
            input_amount_ui: "0.000000100".to_string(),
            minimum_output_ui: "0.000250".to_string(),
            expected_output_ui: "0.000250".to_string(),
            actual_output_ui: None,
            token_decimals: 6,
            quote_asset_decimals: 9,
            price: price.to_string(),
            price_impact_bps,
            flow_family: None,
            submit_shard: None,
            confirmation_shard: None,
            effective_signer_mode: None,
            fallback_to_privy: None,
            fallback_reason: None,
            error_class: None,
            error_message: None,
            retryable: None,
            unsupported_reason: None,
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

    #[test]
    fn queued_submit_omits_placeholder_pricing() {
        let mapped = map_submit_response(submit_response("0", 0, "queued"));

        assert_eq!(graphable_submit_price("0"), None);
        assert_eq!(mapped.price, None);
        assert_eq!(mapped.price_impact_bps, None);
    }

    #[test]
    fn pending_submit_preserves_execution_pricing() {
        let mapped = map_submit_response(submit_response("2.5", 42, "pending"));

        assert_eq!(mapped.price.as_deref(), Some("2.5"));
        assert_eq!(mapped.price_impact_bps, Some(42));
    }
}
