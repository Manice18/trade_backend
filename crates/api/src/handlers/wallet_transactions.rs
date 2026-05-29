//! User transaction history API handler.
//!
//! Provides transaction history for API-initiated trades from the trade_transactions table.

use axum::{
    extract::{Path, Query, State},
    response::Json,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use cache::constants::TTL_USER_TRANSACTIONS;
use chrono::{DateTime, Utc};
use db::TradeTransactionQueries;
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use shared::{AppError, Result};
use tracing::instrument;
use utoipa::{IntoParams, ToSchema};
use uuid::Uuid;

use std::collections::HashMap;

use crate::handlers::wallet_access::ensure_user_owns_wallet;
use crate::middleware::AuthenticatedUser;
use crate::services::position_accounting::replay_wallet_position_trades;
use crate::services::sol_price::get_sol_price_usd;
use crate::services::user_transactions_cache::{
    get_user_transactions_cache_version, user_transactions_first_page_cache_key,
};
use crate::state::AppState;

/// Path parameters for transactions endpoint
#[derive(Debug, Deserialize)]
pub struct TransactionsPath {
    pub wallet_address: String,
}

/// Query parameters for transactions endpoint
#[derive(Debug, Deserialize, IntoParams)]
pub struct TransactionsQuery {
    /// Filter by token mint address
    #[serde(default)]
    pub token_mint: Option<String>,
    /// Filter by status: "confirmed", "pending", or "failed"
    #[serde(default)]
    pub status: Option<String>,
    /// Maximum number of transactions to return (default 50, max 100)
    #[serde(default = "default_limit")]
    pub limit: i64,
    /// Cursor for pagination (base64 encoded)
    #[serde(default)]
    pub cursor: Option<String>,
}

fn default_limit() -> i64 {
    50
}

/// Transaction entry in response
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TransactionResponse {
    /// Transaction ID
    pub id: Uuid,
    /// Solana transaction signature
    pub signature: String,
    /// Token mint address
    pub token_mint: String,
    /// Token symbol (if available)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_symbol: Option<String>,
    /// Trade type: "buy", "sell", "create", or "send"
    pub trade_type: String,
    /// Amount in as stored in the trade record.
    pub amount_in: String,
    /// Amount out as stored in the trade record.
    pub amount_out: String,
    /// User-facing amount in using indexed trade UI units when available.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub amount_in_ui: Option<String>,
    /// User-facing amount out using indexed trade UI units when available.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub amount_out_ui: Option<String>,
    /// Price at time of trade
    pub price: String,
    /// Price impact in basis points
    pub price_impact_bps: i32,
    /// Transaction status: "confirmed", "pending", or "failed"
    pub status: String,
    /// Recipient address for "send" operations
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recipient_address: Option<String>,
    /// Error message if failed
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    /// Transaction creation time
    pub created_at: DateTime<Utc>,
    /// Transaction confirmation time
    #[serde(skip_serializing_if = "Option::is_none")]
    pub confirmed_at: Option<DateTime<Utc>>,
    /// Cost basis allocated to the sold quantity in SOL for confirmed sell trades.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allocated_cost_basis_sol: Option<String>,
    /// Cost basis allocated to the sold quantity in USD for confirmed sell trades.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allocated_cost_basis_usd: Option<String>,
    /// Realized PnL in SOL for confirmed sell trades.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub realized_pnl_sol: Option<String>,
    /// Realized PnL in USD for confirmed sell trades.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub realized_pnl_usd: Option<String>,
    /// Realized PnL percentage for confirmed sell trades.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub realized_pnl_pct: Option<String>,
}

/// Transaction history response
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TransactionHistoryResponse {
    /// List of transactions
    pub transactions: Vec<TransactionResponse>,
    /// Whether there are more transactions available
    pub has_more: bool,
    /// Cursor for next page (base64 encoded, only present if has_more is true)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Cursor for keyset pagination
#[derive(Debug, Serialize, Deserialize)]
struct Cursor {
    /// created_at timestamp of the last item (RFC3339)
    ts: String,
    /// ID of the last item
    id: String,
}

impl Cursor {
    fn encode(&self) -> String {
        let json = serde_json::to_string(self).unwrap_or_default();
        URL_SAFE_NO_PAD.encode(json.as_bytes())
    }

    fn decode(s: &str) -> Option<Self> {
        let bytes = URL_SAFE_NO_PAD.decode(s).ok()?;
        let json = String::from_utf8(bytes).ok()?;
        serde_json::from_str(&json).ok()
    }

    fn to_db_cursor(&self) -> Option<(DateTime<Utc>, Uuid)> {
        let ts = DateTime::parse_from_rfc3339(&self.ts)
            .ok()?
            .with_timezone(&Utc);
        let id = Uuid::parse_str(&self.id).ok()?;
        Some((ts, id))
    }
}

/// Get user's transaction history.
///
/// Returns transactions from the trade_transactions table (API-initiated trades only).
/// Uses keyset pagination for efficient, consistent pagination.
///
/// Users can only view their own wallet transactions (both embedded and server wallets).
#[utoipa::path(
    get,
    path = "/api/v1/wallets/{wallet_address}/transactions",
    params(
        ("wallet_address" = String, Path, description = "User's wallet address (embedded or server)"),
        TransactionsQuery,
    ),
    responses(
        (status = 200, description = "Transaction history", body = TransactionHistoryResponse),
        (status = 401, description = "Unauthorized - missing or invalid JWT"),
        (status = 403, description = "Forbidden - can only view your own wallet transactions"),
        (status = 400, description = "Bad request - invalid cursor or parameters")
    ),
    security(("bearer_auth" = [])),
    tag = "Wallets"
)]
#[instrument(skip(state, user), fields(wallet = %path.wallet_address))]
pub async fn get_user_transactions(
    State(state): State<AppState>,
    user: AuthenticatedUser,
    Path(path): Path<TransactionsPath>,
    Query(query): Query<TransactionsQuery>,
) -> Result<Json<TransactionHistoryResponse>> {
    ensure_user_owns_wallet(&user, &path.wallet_address, "transactions")?;

    // Validate and clamp limit
    let limit = query.limit.clamp(1, 100);

    // Validate status filter
    if let Some(ref status) = query.status {
        if !["confirmed", "pending", "failed"].contains(&status.as_str()) {
            return Err(AppError::BadRequest(format!(
                "Invalid status '{status}'. Must be 'confirmed', 'pending', or 'failed'"
            )));
        }
    }

    // Only cache first page with no filters
    // Include limit in key since different limits produce different results
    let should_cache =
        query.cursor.is_none() && query.token_mint.is_none() && query.status.is_none();

    let cache_version = if should_cache {
        get_user_transactions_cache_version(state.cache_client.as_deref(), user.user_id).await
    } else {
        0
    };

    let cache_key = if should_cache {
        Some(user_transactions_first_page_cache_key(
            user.user_id,
            cache_version,
            limit,
        ))
    } else {
        None
    };

    // Check cache first (only for first page without filters)
    // Note: Cache may be stale up to 60s after trades. WS provides real-time updates.
    if let Some(ref key) = cache_key {
        if let Some(ref cache) = state.cache_client {
            if let Ok(Some(cached)) = cache.get::<TransactionHistoryResponse>(key).await {
                tracing::debug!(
                    user_id = %user.user_id,
                    "Cache hit for user transactions"
                );
                return Ok(Json(cached));
            }
        }
    }

    // Parse cursor
    let db_cursor = if let Some(ref cursor_str) = query.cursor {
        let cursor = Cursor::decode(cursor_str)
            .ok_or_else(|| AppError::BadRequest("Invalid cursor format".to_string()))?;
        cursor
            .to_db_cursor()
            .ok_or_else(|| AppError::BadRequest("Invalid cursor data".to_string()))?
            .into()
    } else {
        None
    };

    // Create trade transaction queries (use read pool for read-only queries)
    let trade_tx_queries = TradeTransactionQueries::new(state.db_manager.read_pool().clone());

    // Fetch transactions
    let (transactions, has_more) = trade_tx_queries
        .get_user_trades_filtered(
            user.user_id,
            query.token_mint.as_deref(),
            query.status.as_deref(),
            db_cursor,
            limit,
        )
        .await
        .map_err(|e| AppError::Internal(format!("Database error: {e}")))?;

    // Build next cursor if there are more results
    let next_cursor = if has_more && !transactions.is_empty() {
        let last = transactions.last().unwrap();
        Some(
            Cursor {
                ts: last.created_at.to_rfc3339(),
                id: last.id.to_string(),
            }
            .encode(),
        )
    } else {
        None
    };

    // Batch lookup token symbols from indexed_tokens
    let token_mints: Vec<String> = transactions
        .iter()
        .map(|tx| tx.token_mint.clone())
        .collect::<std::collections::HashSet<_>>()
        .into_iter()
        .collect();

    let symbol_map: HashMap<String, String> = if !token_mints.is_empty() {
        state
            .token_indexing_queries
            .get_tokens_by_mints(&token_mints)
            .await
            .unwrap_or_default()
            .into_iter()
            .map(|t| (t.token_mint, t.token_symbol))
            .collect()
    } else {
        HashMap::new()
    };

    let indexed_position_trades = if token_mints.is_empty() {
        Vec::new()
    } else {
        state
            .trade_indexing_queries
            .get_wallet_position_trades(&path.wallet_address, &token_mints)
            .await
            .unwrap_or_default()
    };
    let current_sol_usd = Decimal::from_f64(
        get_sol_price_usd(state.cache_client.as_deref(), "wallet_transactions").await,
    )
    .unwrap_or(Decimal::ZERO);
    let indexed_trade_by_signature: HashMap<String, db::WalletPositionTrade> =
        indexed_position_trades
            .iter()
            .cloned()
            .map(|trade| (trade.transaction_hash.clone(), trade))
            .collect();
    let replayed_positions =
        replay_wallet_position_trades(&indexed_position_trades, current_sol_usd);

    // Convert to response format with enriched token symbols
    let response_transactions: Vec<TransactionResponse> = transactions
        .into_iter()
        .map(|tx| {
            let token_symbol = symbol_map.get(&tx.token_mint).cloned();
            let indexed_trade = indexed_trade_by_signature.get(&tx.signature);
            let (amount_in_ui, amount_out_ui) = match indexed_trade {
                Some(trade) if tx.trade_type == "buy" => (
                    Some(trade.amount_sol.normalize().to_string()),
                    Some(trade.amount_token.normalize().to_string()),
                ),
                Some(trade) if tx.trade_type == "sell" => (
                    Some(trade.amount_token.normalize().to_string()),
                    Some(trade.amount_sol.normalize().to_string()),
                ),
                _ => (None, None),
            };
            let realized = replayed_positions.realized_by_signature.get(&tx.signature);
            let realized_pnl_pct = realized.and_then(|realized| {
                if realized.allocated_cost_basis_sol > Decimal::ZERO {
                    Some(
                        ((realized.realized_pnl_sol / realized.allocated_cost_basis_sol)
                            * Decimal::from(100))
                        .round_dp(2)
                        .normalize()
                        .to_string(),
                    )
                } else {
                    None
                }
            });
            TransactionResponse {
                id: tx.id,
                signature: tx.signature,
                token_mint: tx.token_mint,
                token_symbol,
                trade_type: tx.trade_type,
                amount_in: tx.amount_in.to_string(),
                amount_out: tx.amount_out.to_string(),
                amount_in_ui,
                amount_out_ui,
                price: tx.price.to_string(),
                price_impact_bps: tx.price_impact_bps,
                status: tx.status,
                recipient_address: tx.recipient_address,
                error_message: tx.error_message,
                created_at: tx.created_at,
                confirmed_at: tx.confirmed_at,
                allocated_cost_basis_sol: realized.map(|value| {
                    value
                        .allocated_cost_basis_sol
                        .round_dp(9)
                        .normalize()
                        .to_string()
                }),
                allocated_cost_basis_usd: realized.map(|value| {
                    value
                        .allocated_cost_basis_usd
                        .round_dp(2)
                        .normalize()
                        .to_string()
                }),
                realized_pnl_sol: realized
                    .map(|value| value.realized_pnl_sol.round_dp(9).normalize().to_string()),
                realized_pnl_usd: realized
                    .map(|value| value.realized_pnl_usd.round_dp(2).normalize().to_string()),
                realized_pnl_pct,
            }
        })
        .collect();

    let response = TransactionHistoryResponse {
        transactions: response_transactions,
        has_more,
        next_cursor,
    };

    // Cache the response (fire-and-forget, only for first page without filters)
    // Note: Cache may be stale up to 60s after trades. WS provides real-time updates.
    if let Some(ref key) = cache_key {
        if let Some(ref cache) = state.cache_client {
            if let Err(e) = cache
                .set(
                    key,
                    &response,
                    std::time::Duration::from_secs(TTL_USER_TRANSACTIONS),
                )
                .await
            {
                tracing::warn!(error = %e, "Failed to cache user transactions");
            }
        }
    }

    Ok(Json(response))
}
