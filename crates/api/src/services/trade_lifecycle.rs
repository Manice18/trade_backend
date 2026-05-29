use std::str::FromStr;

use db::{TradeOrderEventV2, TradeOrderV2, TradeV2Queries, UserTradeDeliveryV2};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use shared::{
    config::trading_optimistic_overlay_enabled,
    types::{UnifiedServerMessage, UserTransactionData},
    AppError,
};
use uuid::Uuid;

use crate::runtime_config::runtime_config;
use crate::services::optimistic_trade_overlay::{
    build_current_ohlc_payload, OPTIMISTIC_OHLC_INTERVALS,
};
use crate::services::private_optimistic_graph;
use crate::services::trading_v2_core::{
    format_amount_ui, input_decimals_for_side, output_decimals_for_side, CanonicalTradeSide,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingTradePayload {
    pub order_id: String,
    pub user_id: Uuid,
    pub wallet_address: String,
    pub token_mint: String,
    pub pool_address: String,
    pub trade_type: String,
    pub amount_in: String,
    pub amount_out: String,
    pub minimum_out: String,
    pub expected_out: String,
    pub actual_out: Option<String>,
    pub token_decimals: u8,
    pub quote_asset_decimals: u8,
    pub price: String,
    pub price_impact_bps: i32,
    pub priority_fee: Option<i64>,
    pub recipient_address: Option<String>,
    pub created_at_ms: i64,
    pub status: String,
    pub signature: Option<String>,
    pub error_message: Option<String>,
    #[serde(default)]
    pub adapter: Option<String>,
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub quote_id: Option<String>,
    #[serde(default)]
    pub route_fingerprint: Option<String>,
    #[serde(default)]
    pub error_class: Option<String>,
    #[serde(default)]
    pub retryable: Option<bool>,
    #[serde(default)]
    pub unsupported_reason: Option<String>,
    #[serde(default)]
    pub effective_signer_mode: Option<String>,
    #[serde(default)]
    pub fallback_to_privy: Option<bool>,
    #[serde(default)]
    pub fallback_reason: Option<String>,
    #[serde(default)]
    pub confirmation_registered_at_ms: Option<i64>,
    #[serde(default)]
    pub pending_published_at_ms: Option<i64>,
    #[serde(default)]
    pub requested_rail: Option<String>,
    #[serde(default)]
    pub accepted_rail: Option<String>,
    #[serde(default)]
    pub fee_policy_label: Option<String>,
    #[serde(default)]
    pub compute_priority_fee_micro_lamports: Option<u64>,
    #[serde(default)]
    pub jito_tip_lamports: Option<u64>,
    #[serde(default)]
    pub optimistic_state: Option<String>,
    #[serde(default)]
    pub jito_bundle_id: Option<String>,
    #[serde(default)]
    pub jito_accepted_at_ms: Option<i64>,
    #[serde(default)]
    pub jito_retry_count: Option<u32>,
    #[serde(default)]
    pub jito_retry_reasons: Option<Vec<String>>,
    #[serde(default)]
    pub optimistic_applied_at_ms: Option<i64>,
    #[serde(default)]
    pub optimistic_reverted_at_ms: Option<i64>,
    #[serde(default)]
    pub final_truth_source: Option<String>,
    #[serde(default)]
    pub final_truth_at_ms: Option<i64>,
    #[serde(default)]
    pub execution_constraints: Option<Value>,
}

pub(crate) fn synthetic_lifecycle_seq_from_parts(created_at_ms: i64, status: &str) -> u64 {
    let stage = match status {
        "queued" => 1_u64,
        "pending" => 2_u64,
        "confirmed" => 3_u64,
        "failed" => 4_u64,
        _ => 0_u64,
    };

    (created_at_ms.max(0) as u64)
        .saturating_mul(10)
        .saturating_add(stage)
}

pub(crate) fn lifecycle_seq_for_payload(payload: &PendingTradePayload) -> u64 {
    synthetic_lifecycle_seq_from_parts(payload.created_at_ms, &payload.status)
}

pub(crate) fn payload_has_user_visible_pending(payload: &PendingTradePayload) -> bool {
    payload.pending_published_at_ms.is_some()
}

#[cfg_attr(not(test), allow(dead_code))]
fn has_authoritative_graph_price(payload: &PendingTradePayload) -> bool {
    if !matches!(payload.trade_type.as_str(), "buy" | "sell") {
        return false;
    }

    if !matches!(payload.status.as_str(), "pending" | "confirmed") {
        return false;
    }

    Decimal::from_str(&payload.price)
        .map(|value| value > Decimal::ZERO)
        .unwrap_or(false)
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn user_visible_price_from_payload(payload: &PendingTradePayload) -> Option<String> {
    has_authoritative_graph_price(payload).then(|| payload.price.clone())
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn user_visible_price_impact_from_payload(payload: &PendingTradePayload) -> Option<i32> {
    has_authoritative_graph_price(payload).then_some(payload.price_impact_bps)
}

pub(crate) fn pending_payload_ttl_secs() -> u64 {
    runtime_config().trading_queue.pending_payload_ttl_secs
}

pub(crate) fn pending_signature_retention_secs() -> u64 {
    runtime_config()
        .trading_queue
        .pending_signature_retention_secs
}

pub(crate) fn optimistic_overlay_ttl_secs() -> u64 {
    pending_payload_ttl_secs().saturating_add(60)
}

pub(crate) fn optimistic_overlay_tombstone_ttl_secs() -> u64 {
    optimistic_overlay_ttl_secs()
}

pub(crate) fn queued_order_retention_secs() -> u64 {
    runtime_config().trading_queue.queued_order_retention_secs
}

pub fn user_transaction_data_from_order_event(
    order: &TradeOrderV2,
    event: &TradeOrderEventV2,
) -> UserTransactionData {
    let accepted_rail = event
        .payload
        .get("accepted_rail")
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let optimistic_state = event
        .payload
        .get("optimistic_state")
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let jito_accepted_at_ms = event
        .payload
        .get("jito_accepted_at_ms")
        .and_then(Value::as_i64);
    let side = CanonicalTradeSide::from_str(&order.side).unwrap_or(CanonicalTradeSide::Buy);
    let token_decimals = order.token_decimals.unwrap_or(6) as u8;
    let expected_out = order.expected_out.unwrap_or(order.minimum_out).to_string();
    let actual_out = order.actual_out.map(|value| value.to_string());
    let amount_out = if event.to_status == "confirmed" {
        actual_out.clone().unwrap_or_else(|| expected_out.clone())
    } else {
        expected_out.clone()
    };
    UserTransactionData {
        id: event.event_id,
        order_id: Some(order.order_id.to_string()),
        signature: order
            .signature
            .clone()
            .unwrap_or_else(|| order.order_id.to_string()),
        token_mint: order.token_mint.clone(),
        token_symbol: None,
        trade_type: order.side.clone(),
        amount_in: order.amount_in.to_string(),
        amount_out,
        minimum_out: Some(order.minimum_out.to_string()),
        expected_out: Some(expected_out.clone()),
        actual_out: actual_out.clone(),
        input_amount_ui: Some(format_amount_ui(
            &order.amount_in.to_string(),
            input_decimals_for_side(side, token_decimals),
        )),
        minimum_output_ui: Some(format_amount_ui(
            &order.minimum_out.to_string(),
            output_decimals_for_side(side, token_decimals),
        )),
        expected_output_ui: Some(format_amount_ui(
            &expected_out,
            output_decimals_for_side(side, token_decimals),
        )),
        actual_output_ui: actual_out
            .as_ref()
            .map(|value| format_amount_ui(value, output_decimals_for_side(side, token_decimals))),
        token_decimals: Some(token_decimals),
        quote_asset_decimals: Some(order.quote_asset_decimals as u8),
        price: None,
        price_impact_bps: None,
        accepted_rail,
        optimistic_state,
        jito_accepted_at_ms,
        status: event.to_status.clone(),
        recipient_address: None,
        created_at: order.created_at.timestamp_millis(),
        confirmed_at: if event.to_status == "confirmed" {
            order.confirmed_at.map(|dt| dt.timestamp_millis())
        } else {
            None
        },
        lifecycle_seq: Some(event.lifecycle_seq as u64),
        delivery_seq: None,
    }
}

pub fn user_transaction_message_from_order_event(
    order: &TradeOrderV2,
    event: &TradeOrderEventV2,
    delivery_seq: Option<u64>,
) -> UnifiedServerMessage {
    let channel = format!("user:{}:transactions", order.user_id);
    let mut data = user_transaction_data_from_order_event(order, event);
    data.delivery_seq = delivery_seq;
    UnifiedServerMessage::UserTransaction { channel, data }
}

pub fn user_transaction_data_from_delivery(row: &UserTradeDeliveryV2) -> UserTransactionData {
    let side = CanonicalTradeSide::from_str(&row.side).unwrap_or(CanonicalTradeSide::Buy);
    let token_decimals = row.token_decimals.unwrap_or(6) as u8;
    let expected_out = row.expected_out.unwrap_or(row.minimum_out).to_string();
    let actual_out = row.actual_out.map(|value| value.to_string());
    let amount_out = if row.to_status == "confirmed" {
        actual_out.clone().unwrap_or_else(|| expected_out.clone())
    } else {
        expected_out.clone()
    };
    UserTransactionData {
        id: row.event_id,
        order_id: Some(row.order_id.to_string()),
        signature: row
            .signature
            .clone()
            .unwrap_or_else(|| row.order_id.to_string()),
        token_mint: row.token_mint.clone(),
        token_symbol: None,
        trade_type: row.side.clone(),
        amount_in: row.amount_in.to_string(),
        amount_out,
        minimum_out: Some(row.minimum_out.to_string()),
        expected_out: Some(expected_out.clone()),
        actual_out: actual_out.clone(),
        input_amount_ui: Some(format_amount_ui(
            &row.amount_in.to_string(),
            input_decimals_for_side(side, token_decimals),
        )),
        minimum_output_ui: Some(format_amount_ui(
            &row.minimum_out.to_string(),
            output_decimals_for_side(side, token_decimals),
        )),
        expected_output_ui: Some(format_amount_ui(
            &expected_out,
            output_decimals_for_side(side, token_decimals),
        )),
        actual_output_ui: actual_out
            .as_ref()
            .map(|value| format_amount_ui(value, output_decimals_for_side(side, token_decimals))),
        token_decimals: Some(token_decimals),
        quote_asset_decimals: Some(row.quote_asset_decimals as u8),
        price: None,
        price_impact_bps: None,
        accepted_rail: row.accepted_rail.clone(),
        optimistic_state: row.optimistic_state.clone(),
        jito_accepted_at_ms: row.jito_accepted_at_ms,
        status: row.to_status.clone(),
        recipient_address: None,
        created_at: row.order_created_at.timestamp_millis(),
        confirmed_at: if row.to_status == "confirmed" {
            row.confirmed_at.map(|dt| dt.timestamp_millis())
        } else {
            None
        },
        lifecycle_seq: Some(row.lifecycle_seq as u64),
        delivery_seq: Some(row.delivery_seq as u64),
    }
}

pub fn user_transaction_message_from_delivery(
    channel: String,
    row: &UserTradeDeliveryV2,
) -> UnifiedServerMessage {
    UnifiedServerMessage::UserTransaction {
        channel,
        data: user_transaction_data_from_delivery(row),
    }
}

pub(crate) async fn reconcile_optimistic_trade_terminal_status(
    trading_cache: &cache::TradingCache,
    payload: &PendingTradePayload,
) {
    if matches!(payload.trade_type.as_str(), "buy" | "sell") {
        let is_external = payload.adapter.as_deref() != Some("pump_stm");
        if let Err(error) = private_optimistic_graph::reconcile_terminal_overlay(
            trading_cache,
            payload,
            is_external,
        )
        .await
        {
            tracing::warn!(
                error = %error,
                order_id = %payload.order_id,
                "Failed to reconcile private optimistic overlay"
            );
        }
    }

    if !trading_optimistic_overlay_enabled() {
        return;
    }

    if !matches!(payload.trade_type.as_str(), "buy" | "sell") {
        return;
    }

    let tombstone_ttl = optimistic_overlay_tombstone_ttl_secs();
    match payload.status.as_str() {
        "confirmed" => {
            if let Err(error) = trading_cache
                .optimistic
                .mark_awaiting_canonical(&payload.order_id, tombstone_ttl)
                .await
            {
                tracing::warn!(error = %error, order_id = %payload.order_id, "Failed to mark optimistic trade awaiting canonical");
            }
        }
        "failed" => {
            let overlay = match trading_cache
                .optimistic
                .fail_order(&payload.order_id, tombstone_ttl)
                .await
            {
                Ok(overlay) => overlay,
                Err(error) => {
                    tracing::warn!(error = %error, order_id = %payload.order_id, "Failed to fail optimistic trade overlay");
                    return;
                }
            };

            if let Some(overlay) = overlay {
                let mut trade = overlay.as_cached_trade();
                trade.status = "failed".to_string();
                if let Err(error) = trading_cache
                    .optimistic
                    .publish_trade_update(&payload.token_mint, &trade)
                    .await
                {
                    tracing::warn!(error = %error, order_id = %payload.order_id, "Failed to publish optimistic failure update");
                }

                for interval_ms in OPTIMISTIC_OHLC_INTERVALS {
                    let target_bucket =
                        overlay.timestamp_ms - overlay.timestamp_ms.rem_euclid(interval_ms.max(1));
                    match build_current_ohlc_payload(
                        trading_cache,
                        &payload.token_mint,
                        interval_ms,
                        Some(target_bucket),
                    )
                    .await
                    {
                        Ok(Some(candle)) => {
                            if let Err(error) = trading_cache
                                .optimistic
                                .publish_ohlc_update(&payload.token_mint, interval_ms, &candle)
                                .await
                            {
                                tracing::warn!(
                                    error = %error,
                                    interval_ms,
                                    order_id = %payload.order_id,
                                    "Failed to publish optimistic rollback candle"
                                );
                            }
                        }
                        Ok(None) => {}
                        Err(error) => {
                            tracing::warn!(
                                error = %error,
                                interval_ms,
                                order_id = %payload.order_id,
                                "Failed to rebuild rollback candle"
                            );
                        }
                    }
                }
            }
        }
        _ => {}
    }
}

pub(crate) async fn delete_terminal_trade_payloads(
    trading_cache: &cache::TradingCache,
    order_id: &str,
    signature: Option<&str>,
) {
    let _ = trading_cache
        .remove_pending_trade_payload_by_id(order_id)
        .await;
    if let Some(signature) = signature {
        let _ = trading_cache
            .remove_pending_trade_payload_by_id(signature)
            .await;
    }
}

#[allow(dead_code)]
pub async fn replay_events_after_seq(
    trade_v2_queries: &TradeV2Queries,
    order_id: Uuid,
    after_seq: u64,
    limit: i64,
) -> Result<Vec<TradeOrderEventV2>, AppError> {
    trade_v2_queries
        .list_events_after_seq(order_id, after_seq as i64, limit)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to replay lifecycle events: {e}")))
}

pub(crate) fn ws_user_tx_snapshot_limit() -> i64 {
    std::env::var("WS_USER_TX_SNAPSHOT_LIMIT")
        .ok()
        .and_then(|raw| raw.parse::<i64>().ok())
        .unwrap_or(100)
        .max(1)
}

pub(crate) fn ws_user_tx_replay_limit() -> i64 {
    std::env::var("WS_USER_TX_REPLAY_LIMIT")
        .ok()
        .and_then(|raw| raw.parse::<i64>().ok())
        .unwrap_or(500)
        .max(1)
}

pub async fn build_user_transactions_snapshot(
    trade_v2_queries: &TradeV2Queries,
    user_id: Uuid,
    channel: String,
    limit: i64,
) -> Result<UnifiedServerMessage, AppError> {
    let rows = trade_v2_queries
        .list_recent_user_transaction_snapshot(user_id, limit)
        .await
        .map_err(|e| {
            AppError::Internal(format!("Failed to load user transaction snapshot: {e}"))
        })?;
    let last_delivery_seq = trade_v2_queries
        .get_latest_user_delivery_seq(user_id)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to load latest user delivery seq: {e}")))?
        .unwrap_or(0) as u64;

    let items = rows
        .iter()
        .map(user_transaction_data_from_delivery)
        .collect::<Vec<_>>();

    Ok(UnifiedServerMessage::UserTransactionsSnapshot {
        channel,
        items,
        last_delivery_seq,
    })
}

pub async fn replay_user_transactions_after_delivery(
    trade_v2_queries: &TradeV2Queries,
    user_id: Uuid,
    after_delivery_seq: u64,
    limit: i64,
) -> Result<Vec<UserTradeDeliveryV2>, AppError> {
    trade_v2_queries
        .list_user_delivery_events_after(user_id, after_delivery_seq as i64, limit)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to replay user transactions: {e}")))
}

#[cfg(test)]
mod tests {
    use super::{
        user_transaction_data_from_delivery, user_transaction_data_from_order_event,
        PendingTradePayload,
    };
    use chrono::Utc;
    use db::{TradeOrderEventV2, TradeOrderV2, UserTradeDeliveryV2};
    use rust_decimal::Decimal;
    use serde_json::json;
    use uuid::Uuid;

    #[test]
    fn order_event_mapping_preserves_lifecycle_metadata() {
        let order_id = Uuid::new_v4();
        let event_id = Uuid::new_v4();
        let order = TradeOrderV2 {
            order_id,
            user_id: Uuid::new_v4(),
            idempotency_key: Some("idem-1".to_string()),
            token_mint: "mint-1".to_string(),
            side: "buy".to_string(),
            amount_in: Decimal::from(100_u64),
            minimum_out: Decimal::from(250_u64),
            expected_out: Some(Decimal::from(250_u64)),
            actual_out: None,
            status: "pending".to_string(),
            lifecycle_seq: 2,
            signature: Some("sig-1".to_string()),
            adapter: "pump_stm".to_string(),
            provider: "streamfun".to_string(),
            quote_id: Some("quote-1".to_string()),
            route_fingerprint: Some("route-1".to_string()),
            valid_until_ms: Some(1_700_000_000_000),
            token_decimals: Some(6),
            quote_asset_decimals: 9,
            fee_breakdown: json!({}),
            execution_constraints: json!({}),
            policy_snapshot: json!({}),
            error_class: None,
            retryable: None,
            unsupported_reason: None,
            error_message: None,
            created_at: Utc::now(),
            updated_at: Utc::now(),
            confirmed_at: None,
        };
        let event = TradeOrderEventV2 {
            event_id,
            order_id,
            lifecycle_seq: 2,
            from_status: Some("queued".to_string()),
            to_status: "pending".to_string(),
            event_type: "trade.pending".to_string(),
            adapter: "pump_stm".to_string(),
            provider: "streamfun".to_string(),
            quote_id: Some("quote-1".to_string()),
            route_fingerprint: Some("route-1".to_string()),
            error_class: None,
            retryable: None,
            payload: json!({
                "accepted_rail": "jito_mainnet",
                "optimistic_state": "jito_accepted",
                "jito_accepted_at_ms": 1_700_000_000_111i64,
            }),
            created_at: Utc::now(),
        };

        let data = user_transaction_data_from_order_event(&order, &event);
        assert_eq!(data.signature, "sig-1");
        assert_eq!(data.status, "pending");
        assert_eq!(data.lifecycle_seq, Some(2));
        assert_eq!(data.amount_in, "100");
        assert_eq!(data.amount_out, "250");
        assert_eq!(data.price, None);
        assert_eq!(data.accepted_rail.as_deref(), Some("jito_mainnet"));
        assert_eq!(data.optimistic_state.as_deref(), Some("jito_accepted"));
        assert_eq!(data.jito_accepted_at_ms, Some(1_700_000_000_111));
    }

    #[test]
    fn pending_trade_payload_round_trips() {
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
            price: "2.5".to_string(),
            price_impact_bps: 42,
            priority_fee: Some(1000),
            recipient_address: None,
            created_at_ms: 1_700_000_000_000,
            status: "pending".to_string(),
            signature: Some("sig-1".to_string()),
            error_message: None,
            adapter: Some("pump_stm".to_string()),
            provider: Some("streamfun".to_string()),
            quote_id: Some("quote-1".to_string()),
            route_fingerprint: Some("route-1".to_string()),
            error_class: None,
            retryable: None,
            unsupported_reason: None,
            effective_signer_mode: Some("local_delegated_key".to_string()),
            fallback_to_privy: Some(false),
            fallback_reason: None,
            confirmation_registered_at_ms: Some(1_700_000_000_050),
            pending_published_at_ms: Some(1_700_000_000_075),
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

        let value = serde_json::to_value(&payload).expect("serialize payload");
        let decoded: PendingTradePayload =
            serde_json::from_value(value).expect("deserialize payload");
        assert_eq!(decoded.order_id, payload.order_id);
        assert_eq!(decoded.status, payload.status);
        assert_eq!(decoded.signature, payload.signature);
        assert_eq!(
            decoded.confirmation_registered_at_ms,
            payload.confirmation_registered_at_ms
        );
        assert_eq!(
            decoded.pending_published_at_ms,
            payload.pending_published_at_ms
        );
    }

    #[test]
    fn user_delivery_mapping_preserves_delivery_cursor() {
        let row = UserTradeDeliveryV2 {
            delivery_seq: 42,
            outbox_created_at: Utc::now(),
            order_id: Uuid::new_v4(),
            user_id: Uuid::new_v4(),
            token_mint: "mint-1".to_string(),
            side: "buy".to_string(),
            amount_in: Decimal::from(100_u64),
            minimum_out: Decimal::from(250_u64),
            expected_out: Some(Decimal::from(250_u64)),
            actual_out: None,
            signature: Some("sig-1".to_string()),
            adapter: "pump_stm".to_string(),
            provider: "streamfun".to_string(),
            token_decimals: Some(6),
            quote_asset_decimals: 9,
            order_created_at: Utc::now(),
            confirmed_at: None,
            event_id: Uuid::new_v4(),
            lifecycle_seq: 2,
            to_status: "pending".to_string(),
            accepted_rail: Some("jito_mainnet".to_string()),
            optimistic_state: Some("jito_accepted".to_string()),
            jito_accepted_at_ms: Some(1_700_000_000_111),
            error_class: None,
            retryable: None,
        };

        let data = user_transaction_data_from_delivery(&row);
        assert_eq!(data.delivery_seq, Some(42));
        assert_eq!(data.lifecycle_seq, Some(2));
        assert_eq!(data.signature, "sig-1");
        assert_eq!(data.price, None);
        assert_eq!(data.accepted_rail.as_deref(), Some("jito_mainnet"));
        assert_eq!(data.optimistic_state.as_deref(), Some("jito_accepted"));
        assert_eq!(data.jito_accepted_at_ms, Some(1_700_000_000_111));
    }

    #[test]
    fn queued_payload_does_not_expose_graphable_price() {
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

        assert_eq!(super::user_visible_price_from_payload(&payload), None);
        assert_eq!(
            super::user_visible_price_impact_from_payload(&payload),
            None
        );
    }

    #[test]
    fn pending_payload_with_execution_price_exposes_graphable_price() {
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
            price: "2.5".to_string(),
            price_impact_bps: 42,
            priority_fee: None,
            recipient_address: None,
            created_at_ms: 1_700_000_000_000,
            status: "pending".to_string(),
            signature: Some("sig-1".to_string()),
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

        assert_eq!(
            super::user_visible_price_from_payload(&payload),
            Some("2.5".to_string())
        );
        assert_eq!(
            super::user_visible_price_impact_from_payload(&payload),
            Some(42)
        );
    }
}
