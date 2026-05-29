use std::str::FromStr;

use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use shared::types::{TradeExecutionStrategy, TradeRouteLegData, TradeRouteType};
use solana_sdk::pubkey::Pubkey;
use token_trading::{BuyRequest, PreparedStmBuildCache, SellRequest, ValidatedPoolSnapshot};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::middleware::TradingUser;
use crate::services::optimistic_trade_overlay::OPTIMISTIC_OHLC_INTERVALS;
use crate::services::trading_v2_core::{
    local_signer_available_for_wallet, AssetPairQuoteRequest, CanonicalQuoteResponse,
    CanonicalSwapRequest, CanonicalTradeSide, TradingV2Orchestrator,
};
use crate::state::AppState;
use shared::types::TradeGraphPreviewData;
use shared::AppError;

const DEFAULT_PREPARED_INTENT_TTL_SECS: u64 = 20;
const DEFAULT_PREPARED_INTENT_MAX_AGE_MS: u64 = 20_000;
const DEFAULT_SESSION_IDLE_TIMEOUT_SECS: u64 = 15 * 60;
const DEFAULT_SESSION_ABSOLUTE_TIMEOUT_SECS: u64 = 24 * 60 * 60;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum TradeSignerMode {
    PrivyServerWallet,
    DelegatedSession,
    LocalDelegatedKey,
}

impl TradeSignerMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::PrivyServerWallet => "privy_server_wallet",
            Self::DelegatedSession => "delegated_session",
            Self::LocalDelegatedKey => "local_delegated_key",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SubmitRail {
    Rpc,
    JitoBlockEngine,
    JupiterManaged,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CommitValidationResult {
    Fresh,
    Refreshed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteFreshnessPolicy {
    pub quote_valid_until: i64,
    pub commit_requires_route_match: bool,
    pub max_prepare_age_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct DelegatedTradingSession {
    pub session_id: String,
    pub user_id: Uuid,
    pub wallet_address: String,
    pub server_wallet_id: Option<String>,
    pub cluster: String,
    pub signer_mode: TradeSignerMode,
    pub fallback_to_privy: bool,
    pub created_at_ms: i64,
    pub last_used_at_ms: i64,
    pub idle_timeout_ms: u64,
    pub expires_at_ms: i64,
    pub revoked_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreparedTradingIntent {
    pub prepared_intent_id: String,
    pub overlay_id: String,
    pub user_id: Uuid,
    pub token_mint: String,
    pub side: String,
    pub input_mint: String,
    pub output_mint: String,
    pub raw_input: String,
    pub normalized_amount: String,
    pub slippage_bps: u32,
    #[serde(default)]
    pub slippage_explicit: bool,
    pub priority_fee: Option<u64>,
    pub client_sequence: u64,
    pub quote_mode: Option<String>,
    pub quote_id: String,
    pub route_fingerprint: String,
    pub adapter: String,
    pub provider: String,
    pub provider_quote: Option<Value>,
    pub minimum_out: String,
    pub output_amount: String,
    pub input_amount_ui: String,
    pub expected_output_ui: String,
    pub minimum_output_ui: String,
    pub token_decimals: u8,
    pub quote_asset_decimals: u8,
    pub input_decimals: u8,
    pub output_decimals: u8,
    pub route_type: TradeRouteType,
    pub execution_strategy: TradeExecutionStrategy,
    pub legs: Vec<TradeRouteLegData>,
    pub price: String,
    pub price_impact_bps: i32,
    pub fee_breakdown: Value,
    pub execution_constraints: Value,
    pub warnings: Vec<String>,
    pub account_readiness: Value,
    #[serde(default)]
    pub prepared_execution_cache: Option<PreparedExecutionCacheEnvelope>,
    pub signer_mode: TradeSignerMode,
    pub submit_rail: SubmitRail,
    pub route_freshness_policy: RouteFreshnessPolicy,
    pub graph_preview: TradeGraphPreviewData,
    pub created_at_ms: i64,
    pub expires_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreparedIntentFreshnessMarker {
    pub tracked_accounts: Vec<String>,
    pub observed_generation: u64,
    pub observed_slot: u64,
    pub observed_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreparedExecutionCacheEnvelope {
    pub kind: String,
    pub prepared_at_ms: i64,
    pub expires_at_ms: i64,
    #[serde(default)]
    pub stm: Option<PreparedStmBuildCache>,
    #[serde(default)]
    pub freshness_marker: Option<PreparedIntentFreshnessMarker>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
pub struct TradingSessionCreateRequest {}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TradingSessionRefreshRequest {
    #[serde(default)]
    pub session_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrepareTradeUpdateRequest {
    pub input_mint: String,
    pub output_mint: String,
    pub raw_input: String,
    #[serde(default)]
    pub slippage_bps: Option<u32>,
    #[serde(default)]
    pub priority_fee: Option<u64>,
    pub client_sequence: u64,
    #[serde(default)]
    pub quote_mode: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreparedTradeSnapshot {
    pub prepared_intent_id: String,
    pub overlay_id: String,
    pub normalized_amount: String,
    pub route_metadata: Value,
    pub readiness_flags: Value,
    pub expires_at_ms: i64,
    pub client_sequence: u64,
    pub signer_mode: TradeSignerMode,
    pub submit_rail: SubmitRail,
    pub quote: CanonicalQuoteResponse,
    pub graph_preview: TradeGraphPreviewData,
    pub route_type: TradeRouteType,
    pub execution_strategy: TradeExecutionStrategy,
    pub legs: Vec<TradeRouteLegData>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrepareTradeCommitRequest {
    pub prepared_intent_id: String,
    #[serde(default)]
    pub expected_client_sequence: Option<u64>,
    #[serde(default)]
    pub idempotency_key: Option<String>,
    #[serde(default)]
    pub delegated_session_id: Option<String>,
}

#[derive(Clone)]
pub struct TradingHotPathService {
    state: AppState,
}

impl TradingHotPathService {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }

    pub fn sessions_enabled() -> bool {
        parse_bool_env("TRADING_HOT_SESSIONS_ENABLED", true)
    }

    pub fn prepare_ws_enabled() -> bool {
        parse_bool_env("TRADING_PREPARE_WS_ENABLED", true)
    }

    fn prepared_intent_ttl_secs() -> u64 {
        parse_u64_env(
            "TRADING_PREPARED_INTENT_TTL_SECS",
            DEFAULT_PREPARED_INTENT_TTL_SECS,
        )
        .max(5)
    }

    fn prepared_intent_max_age_ms() -> u64 {
        parse_u64_env(
            "TRADING_PREPARED_INTENT_MAX_AGE_MS",
            DEFAULT_PREPARED_INTENT_MAX_AGE_MS,
        )
        .max(250)
    }

    fn session_idle_timeout_secs() -> u64 {
        parse_u64_env(
            "TRADING_SESSION_IDLE_TIMEOUT_SECS",
            DEFAULT_SESSION_IDLE_TIMEOUT_SECS,
        )
        .max(60)
    }

    fn session_absolute_timeout_secs() -> u64 {
        parse_u64_env(
            "TRADING_SESSION_ABSOLUTE_TIMEOUT_SECS",
            DEFAULT_SESSION_ABSOLUTE_TIMEOUT_SECS,
        )
        .max(300)
    }

    fn trading_cache(&self) -> Result<&cache::TradingCache, AppError> {
        self.state
            .trading_cache
            .as_deref()
            .ok_or_else(|| AppError::ServiceUnavailable("Trading cache unavailable".into()))
    }

    pub async fn create_session(
        &self,
        user: &TradingUser,
        _request: TradingSessionCreateRequest,
    ) -> Result<DelegatedTradingSession, AppError> {
        if !Self::sessions_enabled() {
            return Err(AppError::ServiceUnavailable(
                "Hot trading sessions are disabled".into(),
            ));
        }

        let now_ms = Utc::now().timestamp_millis();
        let idle_timeout_ms = Self::session_idle_timeout_secs().saturating_mul(1000);
        let expires_at_ms = now_ms
            .saturating_add((Self::session_absolute_timeout_secs() as i64).saturating_mul(1000));
        let signer_mode = if local_signer_available_for_wallet(
            user.server_wallet_id.as_deref(),
            user.server_wallet_address.as_deref(),
        ) {
            TradeSignerMode::LocalDelegatedKey
        } else {
            TradeSignerMode::PrivyServerWallet
        };
        let session = DelegatedTradingSession {
            session_id: Uuid::new_v4().to_string(),
            user_id: user.user_id,
            wallet_address: trade_session_wallet_address(user).to_string(),
            server_wallet_id: user.server_wallet_id.clone(),
            cluster: if self
                .state
                .trading_service
                .as_ref()
                .map(|svc| svc.is_devnet())
                .unwrap_or(false)
            {
                "devnet".to_string()
            } else {
                "mainnet".to_string()
            },
            signer_mode,
            fallback_to_privy: fallback_to_privy_for_signer_mode(signer_mode),
            created_at_ms: now_ms,
            last_used_at_ms: now_ms,
            idle_timeout_ms,
            expires_at_ms,
            revoked_at_ms: None,
        };
        let cache = self.trading_cache()?;
        let ttl_secs = session_ttl_seconds(now_ms, expires_at_ms, idle_timeout_ms);
        cache
            .store_hot_trading_session(
                &session.session_id,
                &serde_json::to_value(&session)
                    .map_err(|e| AppError::Internal(format!("Invalid session payload: {e}")))?,
                ttl_secs,
            )
            .await
            .map_err(|e| AppError::Internal(format!("Failed to store hot session: {e}")))?;
        cache
            .set_active_hot_trading_session(user.user_id, &session.session_id, ttl_secs)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to set active hot session: {e}")))?;
        Ok(session)
    }

    pub async fn get_active_session(
        &self,
        user: &TradingUser,
    ) -> Result<Option<DelegatedTradingSession>, AppError> {
        let cache = self.trading_cache()?;
        let Some(session_id) = cache
            .get_active_hot_trading_session(user.user_id)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to read active hot session: {e}")))?
        else {
            return Ok(None);
        };
        let Some(mut session) = self
            .load_session_owned_by_user(user.user_id, &session_id)
            .await?
        else {
            return Ok(None);
        };
        self.normalize_session_wallet_address(&mut session, user)
            .await?;
        Ok(Some(session))
    }

    pub async fn refresh_session(
        &self,
        user: &TradingUser,
        request: TradingSessionRefreshRequest,
    ) -> Result<DelegatedTradingSession, AppError> {
        let session_id = if let Some(session_id) = request.session_id {
            session_id
        } else {
            self.trading_cache()?
                .get_active_hot_trading_session(user.user_id)
                .await
                .map_err(|e| AppError::Internal(format!("Failed to read active hot session: {e}")))?
                .ok_or_else(|| AppError::NotFound("Active hot trading session not found".into()))?
        };
        let mut session = self
            .load_session_owned_by_user(user.user_id, &session_id)
            .await?
            .ok_or_else(|| AppError::NotFound("Hot trading session not found".into()))?;
        self.normalize_session_wallet_address(&mut session, user)
            .await?;
        let now_ms = Utc::now().timestamp_millis();
        session.last_used_at_ms = now_ms;
        session.expires_at_ms = now_ms
            .saturating_add((Self::session_absolute_timeout_secs() as i64).saturating_mul(1000));
        self.persist_session(&session).await?;
        Ok(session)
    }

    pub async fn revoke_session(
        &self,
        user: &TradingUser,
        session_id: Option<String>,
    ) -> Result<(), AppError> {
        let session_id = if let Some(session_id) = session_id {
            session_id
        } else {
            self.trading_cache()?
                .get_active_hot_trading_session(user.user_id)
                .await
                .map_err(|e| AppError::Internal(format!("Failed to read active hot session: {e}")))?
                .ok_or_else(|| AppError::NotFound("Active hot trading session not found".into()))?
        };
        let Some(mut session) = self
            .load_session_owned_by_user(user.user_id, &session_id)
            .await?
        else {
            return Ok(());
        };
        session.revoked_at_ms = Some(Utc::now().timestamp_millis());
        self.persist_session(&session).await?;
        let cache = self.trading_cache()?;
        cache
            .clear_active_hot_trading_session(user.user_id)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to clear active hot session: {e}")))?;
        Ok(())
    }

    pub async fn prepare_intent(
        &self,
        user: &TradingUser,
        request: PrepareTradeUpdateRequest,
    ) -> Result<PreparedTradeSnapshot, AppError> {
        if !Self::prepare_ws_enabled() {
            return Err(AppError::ServiceUnavailable(
                "Prepared-intent websocket flow is disabled".into(),
            ));
        }

        crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
            "v2",
            "prepare_update_received",
            0,
        );
        let started_at = std::time::Instant::now();
        let orchestrator = TradingV2Orchestrator::new(self.state.clone())?;
        let quote = orchestrator
            .quote_asset_pair(
                Some(user),
                AssetPairQuoteRequest {
                    input_mint: request.input_mint.clone(),
                    output_mint: request.output_mint.clone(),
                    amount_in: request.raw_input.clone(),
                    slippage_bps: request.slippage_bps.unwrap_or(100),
                    slippage_explicit: request.slippage_bps.is_some(),
                },
            )
            .await?;
        let build_ms = started_at.elapsed().as_millis() as u64;
        crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
            "v2",
            "prepare_build_completed",
            build_ms,
        );
        crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
            "v2",
            "prepare_cache_miss",
            1,
        );

        let signer_mode = self
            .get_active_session(user)
            .await?
            .map(|session| session.signer_mode)
            .unwrap_or_else(|| {
                if local_signer_available_for_wallet(
                    user.server_wallet_id.as_deref(),
                    user.server_wallet_address.as_deref(),
                ) {
                    TradeSignerMode::LocalDelegatedKey
                } else {
                    TradeSignerMode::PrivyServerWallet
                }
            });
        let submit_rail = submit_rail_for_adapter(&quote.adapter);
        let now_ms = Utc::now().timestamp_millis();
        let expires_at_ms =
            now_ms.saturating_add((Self::prepared_intent_ttl_secs() as i64).saturating_mul(1000));
        let overlay_id = Uuid::new_v4().to_string();
        let side = derive_canonical_side(&request.input_mint, &request.output_mint);
        let token_mint = derive_primary_token_mint(&request.input_mint, &request.output_mint);
        let graph_preview = build_graph_preview(
            &overlay_id,
            &token_mint,
            &request.input_mint,
            &request.output_mint,
            &quote,
            expires_at_ms,
        );
        let prepared_execution_cache = self
            .build_prepared_execution_cache(user, side, &token_mint, request.priority_fee, &quote)
            .await?;
        let intent = PreparedTradingIntent {
            prepared_intent_id: Uuid::new_v4().to_string(),
            overlay_id,
            user_id: user.user_id,
            token_mint: token_mint.clone(),
            side: side.as_str().to_string(),
            input_mint: request.input_mint.clone(),
            output_mint: request.output_mint.clone(),
            raw_input: request.raw_input,
            normalized_amount: quote.input_amount.clone(),
            slippage_bps: request.slippage_bps.unwrap_or(100),
            slippage_explicit: request.slippage_bps.is_some(),
            priority_fee: request.priority_fee,
            client_sequence: request.client_sequence,
            quote_mode: request.quote_mode,
            quote_id: quote.quote_id.clone(),
            route_fingerprint: quote.route_fingerprint.clone(),
            adapter: quote.adapter.clone(),
            provider: quote.provider.clone(),
            provider_quote: quote.provider_quote.clone(),
            minimum_out: quote.minimum_out.clone(),
            output_amount: quote.output_amount.clone(),
            input_amount_ui: quote.input_amount_ui.clone(),
            expected_output_ui: quote.expected_output_ui.clone(),
            minimum_output_ui: quote.minimum_output_ui.clone(),
            token_decimals: quote.token_decimals,
            quote_asset_decimals: quote.quote_asset_decimals,
            input_decimals: quote.input_decimals,
            output_decimals: quote.output_decimals,
            route_type: quote.route_type.clone(),
            execution_strategy: quote.execution_strategy.clone(),
            legs: quote.legs.clone(),
            price: quote.price.clone(),
            price_impact_bps: quote.price_impact_bps,
            fee_breakdown: quote.fee_breakdown.clone(),
            execution_constraints: quote.execution_constraints.clone(),
            warnings: quote.warnings.clone(),
            account_readiness: json!({
                "quote_ready": true,
                "provider_quote_cached": quote.provider_quote.is_some(),
                "server_wallet_ready": user.server_wallet_id.is_some() && user.server_wallet_address.is_some(),
                "prepared_execution_cache_ready": prepared_execution_cache.is_some(),
            }),
            prepared_execution_cache,
            signer_mode,
            submit_rail,
            route_freshness_policy: RouteFreshnessPolicy {
                quote_valid_until: quote.valid_until,
                commit_requires_route_match: true,
                max_prepare_age_ms: Self::prepared_intent_max_age_ms(),
            },
            graph_preview: graph_preview.clone(),
            created_at_ms: now_ms,
            expires_at_ms,
        };

        self.persist_prepared_intent(&intent).await?;

        Ok(PreparedTradeSnapshot {
            prepared_intent_id: intent.prepared_intent_id,
            overlay_id: intent.overlay_id.clone(),
            normalized_amount: intent.normalized_amount.clone(),
            route_metadata: json!({
                "quote_id": quote.quote_id,
                "route_fingerprint": quote.route_fingerprint,
                "adapter": quote.adapter,
                "provider": quote.provider,
                "route_type": quote.route_type,
                "execution_strategy": quote.execution_strategy,
            }),
            readiness_flags: intent.account_readiness.clone(),
            expires_at_ms,
            client_sequence: intent.client_sequence,
            signer_mode,
            submit_rail,
            quote,
            graph_preview,
            route_type: intent.route_type.clone(),
            execution_strategy: intent.execution_strategy.clone(),
            legs: intent.legs.clone(),
        })
    }

    pub async fn resolve_commit_swap_request(
        &self,
        user: &TradingUser,
        request: PrepareTradeCommitRequest,
    ) -> Result<
        (
            CanonicalSwapRequest,
            PreparedTradingIntent,
            CommitValidationResult,
        ),
        AppError,
    > {
        let mut intent = self
            .load_prepared_intent_owned_by_user(user.user_id, &request.prepared_intent_id)
            .await?
            .ok_or_else(|| AppError::NotFound("Prepared trading intent not found".into()))?;
        if let Some(expected_sequence) = request.expected_client_sequence {
            if expected_sequence != intent.client_sequence {
                return Err(AppError::Conflict(
                    "Prepared trading intent sequence mismatch".into(),
                ));
            }
        }

        let now_ms = Utc::now().timestamp_millis();
        let freshness_invalidated = self.prepared_execution_cache_invalidated(&intent).await;
        let validation = if !freshness_invalidated
            && intent.expires_at_ms > now_ms
            && intent
                .route_freshness_policy
                .quote_valid_until
                .saturating_sub(now_ms)
                > 0
        {
            CommitValidationResult::Fresh
        } else {
            if freshness_invalidated {
                crate::metrics::trading_lifecycle_metrics().record_stage_latency_ms(
                    "v2",
                    "prepare_invalidation_yellowstone",
                    1,
                );
            }
            self.refresh_prepared_intent(user, &mut intent).await?
        };

        let delegated_session_id = match request.delegated_session_id {
            Some(session_id) => Some(session_id),
            None => self
                .get_active_session(user)
                .await?
                .map(|session| session.session_id),
        };
        let swap_request = CanonicalSwapRequest {
            token_mint: intent.token_mint.clone(),
            side: CanonicalTradeSide::from_str(&intent.side)?,
            input_mint: intent.input_mint.clone(),
            output_mint: intent.output_mint.clone(),
            amount_in: intent.normalized_amount.clone(),
            minimum_out: intent.minimum_out.clone(),
            slippage_bps: Some(intent.slippage_bps),
            slippage_explicit: intent.slippage_explicit,
            priority_fee: intent.priority_fee,
            idempotency_key: request.idempotency_key,
            quote_id: Some(intent.quote_id.clone()),
            route_fingerprint: Some(intent.route_fingerprint.clone()),
            quote_valid_until: Some(intent.route_freshness_policy.quote_valid_until),
            allow_server_reroute: false,
            provider_quote: intent.provider_quote.clone(),
            prepared_intent_id: Some(intent.prepared_intent_id.clone()),
            delegated_session_id,
            signer_mode: Some(intent.signer_mode),
            execution_constraints: Some(intent.execution_constraints.clone()),
            prepared_execution_cache: intent
                .prepared_execution_cache
                .as_ref()
                .and_then(|cache| serde_json::to_value(cache).ok()),
            retry_attempt: 0,
        };
        Ok((swap_request, intent, validation))
    }

    pub async fn load_prepared_intent_owned_by_user(
        &self,
        user_id: Uuid,
        intent_id: &str,
    ) -> Result<Option<PreparedTradingIntent>, AppError> {
        let cache = self.trading_cache()?;
        let value = cache
            .get_prepared_trading_intent(intent_id)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to load prepared intent: {e}")))?;
        let Some(value) = value else {
            return Ok(None);
        };
        let intent: PreparedTradingIntent = serde_json::from_value(value)
            .map_err(|e| AppError::Internal(format!("Invalid prepared intent payload: {e}")))?;
        if intent.user_id != user_id {
            return Err(AppError::Forbidden(
                "Prepared trading intent belongs to another user".into(),
            ));
        }
        Ok(Some(intent))
    }

    async fn refresh_prepared_intent(
        &self,
        user: &TradingUser,
        intent: &mut PreparedTradingIntent,
    ) -> Result<CommitValidationResult, AppError> {
        let side = CanonicalTradeSide::from_str(&intent.side)?;
        let orchestrator = TradingV2Orchestrator::new(self.state.clone())?;
        let refreshed = orchestrator
            .quote_asset_pair(
                Some(user),
                AssetPairQuoteRequest {
                    input_mint: intent.input_mint.clone(),
                    output_mint: intent.output_mint.clone(),
                    amount_in: intent.normalized_amount.clone(),
                    slippage_bps: intent.slippage_bps,
                    slippage_explicit: intent.slippage_explicit,
                },
            )
            .await?;
        if intent.route_freshness_policy.commit_requires_route_match
            && refreshed.route_fingerprint != intent.route_fingerprint
        {
            return Err(AppError::Conflict(
                "Prepared trading intent became stale and route changed".into(),
            ));
        }
        let refreshed_graph_preview = build_graph_preview(
            &intent.overlay_id,
            &intent.token_mint,
            &intent.input_mint,
            &intent.output_mint,
            &refreshed,
            intent.expires_at_ms,
        );
        let refreshed_execution_cache = self
            .build_prepared_execution_cache(
                user,
                side,
                &intent.token_mint,
                intent.priority_fee,
                &refreshed,
            )
            .await?;
        intent.quote_id = refreshed.quote_id;
        intent.route_fingerprint = refreshed.route_fingerprint;
        intent.provider_quote = refreshed.provider_quote;
        intent.minimum_out = refreshed.minimum_out;
        intent.output_amount = refreshed.output_amount;
        intent.input_amount_ui = refreshed.input_amount_ui;
        intent.expected_output_ui = refreshed.expected_output_ui;
        intent.minimum_output_ui = refreshed.minimum_output_ui;
        intent.token_decimals = refreshed.token_decimals;
        intent.quote_asset_decimals = refreshed.quote_asset_decimals;
        intent.input_decimals = refreshed.input_decimals;
        intent.output_decimals = refreshed.output_decimals;
        intent.route_type = refreshed.route_type.clone();
        intent.execution_strategy = refreshed.execution_strategy.clone();
        intent.legs = refreshed.legs.clone();
        intent.price = refreshed.price;
        intent.price_impact_bps = refreshed.price_impact_bps;
        intent.fee_breakdown = refreshed.fee_breakdown;
        intent.execution_constraints = refreshed.execution_constraints;
        intent.warnings = refreshed.warnings.clone();
        intent.route_freshness_policy.quote_valid_until = refreshed.valid_until;
        let now_ms = Utc::now().timestamp_millis();
        intent.created_at_ms = now_ms;
        intent.expires_at_ms =
            now_ms.saturating_add((Self::prepared_intent_ttl_secs() as i64).saturating_mul(1000));
        intent.graph_preview = refreshed_graph_preview;
        intent.prepared_execution_cache = refreshed_execution_cache;
        self.persist_prepared_intent(intent).await?;
        Ok(CommitValidationResult::Refreshed)
    }

    async fn build_prepared_execution_cache(
        &self,
        user: &TradingUser,
        side: CanonicalTradeSide,
        token_mint: &str,
        priority_fee: Option<u64>,
        quote: &CanonicalQuoteResponse,
    ) -> Result<Option<PreparedExecutionCacheEnvelope>, AppError> {
        if quote.adapter != "pump_stm" {
            return Ok(None);
        }
        let server_wallet_address = match user.server_wallet_address.as_deref() {
            Some(address) if !address.is_empty() => address,
            _ => return Ok(None),
        };
        let trading_service = match self.state.trading_service.as_ref() {
            Some(service) => service,
            None => return Ok(None),
        };
        let snapshot: ValidatedPoolSnapshot = serde_json::from_value(
            quote
                .provider_quote
                .clone()
                .ok_or_else(|| AppError::Internal("STM quote missing provider snapshot".into()))?,
        )
        .map_err(|e| AppError::Internal(format!("Invalid STM pool snapshot: {e}")))?;
        let server_wallet = Pubkey::from_str(server_wallet_address)
            .map_err(|_| AppError::Internal("Invalid server wallet address".into()))?;
        let build_cache = match side {
            CanonicalTradeSide::Buy => trading_service
                .prepare_buy_execution_cache_with_snapshot(
                    &server_wallet,
                    &BuyRequest {
                        token_mint: token_mint.to_string(),
                        amount_sol: quote.input_amount.parse::<u64>().map_err(|_| {
                            AppError::BadRequest("Invalid prepared STM input amount".into())
                        })?,
                        minimum_tokens_out: quote.minimum_out.parse::<u64>().map_err(|_| {
                            AppError::BadRequest("Invalid prepared STM minimum_out".into())
                        })?,
                        priority_fee,
                    },
                    Some(&snapshot),
                    Self::prepared_intent_max_age_ms(),
                )
                .await
                .map_err(map_prepared_cache_error)?,
            CanonicalTradeSide::Sell => trading_service
                .prepare_sell_execution_cache_with_snapshot(
                    &server_wallet,
                    &SellRequest {
                        token_mint: token_mint.to_string(),
                        amount_tokens: quote.input_amount.parse::<u64>().map_err(|_| {
                            AppError::BadRequest("Invalid prepared STM input amount".into())
                        })?,
                        minimum_sol_out: quote.minimum_out.parse::<u64>().map_err(|_| {
                            AppError::BadRequest("Invalid prepared STM minimum_out".into())
                        })?,
                        priority_fee,
                    },
                    Some(&snapshot),
                    Self::prepared_intent_max_age_ms(),
                )
                .await
                .map_err(map_prepared_cache_error)?,
        };
        let freshness_marker =
            if let Some(tracker) = self.state.prepared_intent_freshness_tracker.as_ref() {
                Some(
                    tracker
                        .track_accounts(&[
                            snapshot.pool_address.clone(),
                            snapshot.config_address.clone(),
                        ])
                        .await,
                )
            } else {
                None
            };
        Ok(Some(PreparedExecutionCacheEnvelope {
            kind: "pump_stm".to_string(),
            prepared_at_ms: build_cache.prepared_at_ms,
            expires_at_ms: build_cache.expires_at_ms,
            stm: Some(build_cache),
            freshness_marker,
        }))
    }

    async fn prepared_execution_cache_invalidated(&self, intent: &PreparedTradingIntent) -> bool {
        let Some(cache) = intent.prepared_execution_cache.as_ref() else {
            return false;
        };
        let Some(marker) = cache.freshness_marker.as_ref() else {
            return false;
        };
        let Some(tracker) = self.state.prepared_intent_freshness_tracker.as_ref() else {
            return false;
        };
        tracker.has_material_update_since(marker).await
    }

    async fn persist_session(&self, session: &DelegatedTradingSession) -> Result<(), AppError> {
        let cache = self.trading_cache()?;
        let ttl_secs = session_ttl_seconds(
            Utc::now().timestamp_millis(),
            session.expires_at_ms,
            session.idle_timeout_ms,
        );
        let payload = serde_json::to_value(session)
            .map_err(|e| AppError::Internal(format!("Invalid session payload: {e}")))?;
        cache
            .store_hot_trading_session(&session.session_id, &payload, ttl_secs)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to store hot session: {e}")))?;
        if session.revoked_at_ms.is_none() {
            cache
                .set_active_hot_trading_session(session.user_id, &session.session_id, ttl_secs)
                .await
                .map_err(|e| {
                    AppError::Internal(format!("Failed to update active hot session: {e}"))
                })?;
        }
        Ok(())
    }

    async fn persist_prepared_intent(
        &self,
        intent: &PreparedTradingIntent,
    ) -> Result<(), AppError> {
        let cache = self.trading_cache()?;
        let payload = serde_json::to_value(intent)
            .map_err(|e| AppError::Internal(format!("Invalid prepared intent payload: {e}")))?;
        cache
            .store_prepared_trading_intent(
                &intent.prepared_intent_id,
                &payload,
                Self::prepared_intent_ttl_secs(),
            )
            .await
            .map_err(|e| AppError::Internal(format!("Failed to store prepared intent: {e}")))?;
        Ok(())
    }

    async fn load_session_owned_by_user(
        &self,
        user_id: Uuid,
        session_id: &str,
    ) -> Result<Option<DelegatedTradingSession>, AppError> {
        let cache = self.trading_cache()?;
        let value = cache
            .get_hot_trading_session(session_id)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to load hot session: {e}")))?;
        let Some(value) = value else {
            return Ok(None);
        };
        let session: DelegatedTradingSession = serde_json::from_value(value)
            .map_err(|e| AppError::Internal(format!("Invalid hot session payload: {e}")))?;
        if session.user_id != user_id {
            return Err(AppError::Forbidden(
                "Hot trading session belongs to another user".into(),
            ));
        }
        Ok(Some(session))
    }

    async fn normalize_session_wallet_address(
        &self,
        session: &mut DelegatedTradingSession,
        user: &TradingUser,
    ) -> Result<(), AppError> {
        let expected_wallet_address = trade_session_wallet_address(user);
        if session.wallet_address == expected_wallet_address {
            return Ok(());
        }

        session.wallet_address = expected_wallet_address.to_string();
        self.persist_session(session).await
    }
}

fn submit_rail_for_adapter(adapter: &str) -> SubmitRail {
    match adapter {
        "jupiter_ultra" => SubmitRail::JupiterManaged,
        "pump_stm" if parse_bool_env("TRADING_JITO_SUBMIT_ENABLED", false) => {
            SubmitRail::JitoBlockEngine
        }
        _ => SubmitRail::Rpc,
    }
}

fn parse_bool_env(name: &str, default: bool) -> bool {
    std::env::var(name)
        .ok()
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(default)
}

fn parse_u64_env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(default)
}

fn map_prepared_cache_error(error: token_trading::TradingError) -> AppError {
    match error {
        token_trading::TradingError::InvalidRequest(message)
        | token_trading::TradingError::InvalidAmount(message)
        | token_trading::TradingError::TokenNotFound(message)
        | token_trading::TradingError::InsufficientBalance(message)
        | token_trading::TradingError::SlippageExceeded(message)
        | token_trading::TradingError::PoolNotFound(message)
        | token_trading::TradingError::PoolUnavailable(message) => AppError::BadRequest(message),
        token_trading::TradingError::SlippageExceededDetail { expected, actual } => {
            AppError::BadRequest(format!(
                "Slippage exceeded: expected {expected}, got {actual}"
            ))
        }
        token_trading::TradingError::ServiceUnavailable(message)
        | token_trading::TradingError::RpcError(message)
        | token_trading::TradingError::TransactionFailed(message)
        | token_trading::TradingError::SimulationFailed(message)
        | token_trading::TradingError::SigningFailed(message)
        | token_trading::TradingError::RateLimited(message)
        | token_trading::TradingError::Internal(message) => AppError::Internal(message),
        token_trading::TradingError::TransactionExpired => {
            AppError::Conflict("Prepared STM transaction expired".into())
        }
        token_trading::TradingError::RateLimitedRetry {
            retry_after_seconds,
        } => AppError::TooManyRequests(format!(
            "Trading provider rate limited; retry after {retry_after_seconds}s"
        )),
    }
}

fn build_graph_preview(
    overlay_id: &str,
    token_mint: &str,
    input_mint: &str,
    output_mint: &str,
    quote: &CanonicalQuoteResponse,
    expires_at_ms: i64,
) -> TradeGraphPreviewData {
    let (amount_sol, amount_token, side) =
        if input_mint == crate::services::trading_v2_core::SOL_MINT_STR {
            (
                quote.input_amount_ui.clone(),
                quote.expected_output_ui.clone(),
                CanonicalTradeSide::Buy,
            )
        } else if output_mint == crate::services::trading_v2_core::SOL_MINT_STR {
            (
                quote.expected_output_ui.clone(),
                quote.input_amount_ui.clone(),
                CanonicalTradeSide::Sell,
            )
        } else if let Some(stm_leg) = quote
            .legs
            .iter()
            .find(|leg| leg.input_mint == crate::services::trading_v2_core::SOL_MINT_STR)
        {
            (
                stm_leg.input_amount_ui.clone(),
                stm_leg.expected_output_ui.clone(),
                CanonicalTradeSide::Buy,
            )
        } else {
            let stm_leg = quote
                .legs
                .iter()
                .find(|leg| leg.output_mint == crate::services::trading_v2_core::SOL_MINT_STR);
            match stm_leg {
                Some(leg) => (
                    leg.expected_output_ui.clone(),
                    leg.input_amount_ui.clone(),
                    CanonicalTradeSide::Sell,
                ),
                None => (
                    quote.input_amount_ui.clone(),
                    quote.expected_output_ui.clone(),
                    CanonicalTradeSide::Buy,
                ),
            }
        };

    TradeGraphPreviewData {
        overlay_id: overlay_id.to_string(),
        token_mint: token_mint.to_string(),
        side: side.as_str().to_string(),
        expected_out: quote.output_amount.clone(),
        minimum_out: quote.minimum_out.clone(),
        derived_price: quote.price.clone(),
        amount_sol,
        amount_token,
        supported_intervals: OPTIMISTIC_OHLC_INTERVALS.to_vec(),
        expires_at_ms,
    }
}

fn derive_primary_token_mint(input_mint: &str, output_mint: &str) -> String {
    let sol = crate::services::trading_v2_core::SOL_MINT_STR;
    let usdc = crate::services::trading_v2_core::MAINNET_USDC_MINT_STR;
    if input_mint != sol && input_mint != usdc {
        input_mint.to_string()
    } else {
        output_mint.to_string()
    }
}

fn derive_canonical_side(input_mint: &str, output_mint: &str) -> CanonicalTradeSide {
    if input_mint == crate::services::trading_v2_core::SOL_MINT_STR
        || input_mint == crate::services::trading_v2_core::MAINNET_USDC_MINT_STR
    {
        CanonicalTradeSide::Buy
    } else {
        let _ = output_mint;
        CanonicalTradeSide::Sell
    }
}

fn session_ttl_seconds(now_ms: i64, expires_at_ms: i64, idle_timeout_ms: u64) -> u64 {
    let absolute_secs = expires_at_ms
        .saturating_sub(now_ms)
        .max(1000)
        .div_euclid(1000) as u64;
    absolute_secs.min(idle_timeout_ms / 1000).max(1)
}

fn fallback_to_privy_for_signer_mode(signer_mode: TradeSignerMode) -> bool {
    !matches!(signer_mode, TradeSignerMode::LocalDelegatedKey)
}

fn trade_session_wallet_address(user: &TradingUser) -> &str {
    user.server_wallet_address
        .as_deref()
        .filter(|wallet| !wallet.is_empty())
        .unwrap_or(&user.wallet_address)
}

#[cfg(test)]
mod tests {
    use super::{
        fallback_to_privy_for_signer_mode, parse_bool_env, session_ttl_seconds,
        trade_session_wallet_address, DelegatedTradingSession, TradeSignerMode,
        TradingSessionCreateRequest,
    };
    use crate::middleware::{AuthenticatedUser, TradingUser};
    use uuid::Uuid;

    #[test]
    fn session_create_request_is_empty_contract() {
        let request: TradingSessionCreateRequest =
            serde_json::from_value(serde_json::json!({})).expect("empty session create request");
        let serialized = serde_json::to_value(request).expect("serialize request");
        assert_eq!(serialized, serde_json::json!({}));
    }

    #[test]
    fn delegated_session_serialization_has_no_cap_fields() {
        let session = DelegatedTradingSession {
            session_id: "session-1".to_string(),
            user_id: Uuid::nil(),
            wallet_address: "wallet".to_string(),
            server_wallet_id: Some("server-wallet".to_string()),
            cluster: "mainnet".to_string(),
            signer_mode: TradeSignerMode::DelegatedSession,
            fallback_to_privy: true,
            created_at_ms: 1,
            last_used_at_ms: 1,
            idle_timeout_ms: 60_000,
            expires_at_ms: 120_000,
            revoked_at_ms: None,
        };

        let value = serde_json::to_value(session).expect("serialize session");
        assert!(value.get("token_allowlist").is_none());
        assert!(value.get("market_allowlist").is_none());
        assert!(value.get("max_per_trade_notional_usd").is_none());
        assert!(value.get("max_daily_notional_usd").is_none());
        assert!(value.get("used_daily_notional_usd").is_none());
    }

    #[test]
    fn trade_session_wallet_prefers_server_wallet() {
        let user = TradingUser(AuthenticatedUser {
            user_id: Uuid::nil(),
            privy_user_id: String::new(),
            wallet_address: "embedded-wallet".to_string(),
            delegation_status: "active".to_string(),
            username: "tester".to_string(),
            server_wallet_id: Some("server-wallet-id".to_string()),
            server_wallet_address: Some("server-wallet".to_string()),
        });

        assert_eq!(trade_session_wallet_address(&user), "server-wallet");
    }

    #[test]
    fn trade_session_wallet_falls_back_to_embedded_wallet() {
        let user = TradingUser(AuthenticatedUser {
            user_id: Uuid::nil(),
            privy_user_id: String::new(),
            wallet_address: "embedded-wallet".to_string(),
            delegation_status: "active".to_string(),
            username: "tester".to_string(),
            server_wallet_id: Some("server-wallet-id".to_string()),
            server_wallet_address: None,
        });

        assert_eq!(trade_session_wallet_address(&user), "embedded-wallet");
    }

    #[test]
    fn parser_supports_enabled_defaults() {
        assert!(parse_bool_env("THIS_ENV_DOES_NOT_EXIST", true));
        assert!(!parse_bool_env("THIS_ENV_DOES_NOT_EXIST", false));
    }

    #[test]
    fn session_ttl_uses_shorter_idle_bound() {
        assert_eq!(session_ttl_seconds(0, 86_400_000, 900_000), 900);
    }

    #[test]
    fn fallback_to_privy_tracks_selected_signer_mode() {
        assert!(!fallback_to_privy_for_signer_mode(
            TradeSignerMode::LocalDelegatedKey
        ));
        assert!(fallback_to_privy_for_signer_mode(
            TradeSignerMode::PrivyServerWallet
        ));
        assert!(fallback_to_privy_for_signer_mode(
            TradeSignerMode::DelegatedSession
        ));
    }
}
