use std::str::FromStr;

use cache::modules::{
    CachedOhlcCandle, PrivateOptimisticGraphOverlay, PrivateOptimisticOverlayState,
};
use cache::TradingCache;
use rust_decimal::Decimal;
use shared::types::{
    OhlcCandleData, OptimisticOhlcData, OptimisticOverlayEventData, OptimisticOverlayEventKind,
    OptimisticOverlayState, TradeStatus, UnifiedTradeData,
};
use shared::AppError;

use crate::middleware::TradingUser;
use crate::services::optimistic_trade_overlay::OPTIMISTIC_OHLC_INTERVALS;
use crate::services::trade_lifecycle::{optimistic_overlay_ttl_secs, PendingTradePayload};
use crate::services::trading_hot_path::PreparedTradingIntent;
use crate::services::trading_v2_core::{
    format_amount_ui, input_decimals_for_side, output_decimals_for_side, CanonicalTradeSide,
};

fn parse_decimal(raw: &str) -> Decimal {
    Decimal::from_str(raw).unwrap_or(Decimal::ZERO)
}

fn map_state(state: PrivateOptimisticOverlayState) -> OptimisticOverlayState {
    match state {
        PrivateOptimisticOverlayState::Prepared => OptimisticOverlayState::Prepared,
        PrivateOptimisticOverlayState::Sending => OptimisticOverlayState::Sending,
        PrivateOptimisticOverlayState::Submitted => OptimisticOverlayState::Submitted,
        PrivateOptimisticOverlayState::Pending => OptimisticOverlayState::Pending,
        PrivateOptimisticOverlayState::Confirmed => OptimisticOverlayState::Confirmed,
        PrivateOptimisticOverlayState::RolledBack => OptimisticOverlayState::RolledBack,
    }
}

fn trade_status_from_overlay_state(state: PrivateOptimisticOverlayState) -> TradeStatus {
    match state {
        PrivateOptimisticOverlayState::RolledBack => TradeStatus::Failed,
        PrivateOptimisticOverlayState::Confirmed => TradeStatus::Confirmed,
        _ => TradeStatus::Pending,
    }
}

fn seed_candle(bucket_ts: i64, price: &str) -> CachedOhlcCandle {
    CachedOhlcCandle {
        bucket_ts,
        open: price.to_string(),
        high: price.to_string(),
        low: price.to_string(),
        close: price.to_string(),
        volume: "0".to_string(),
        vwap: price.to_string(),
        trade_count: 0,
        pending_volume: String::new(),
        pending_trade_count: 0,
    }
}

async fn base_candle(
    trading_cache: &TradingCache,
    token_mint: &str,
    interval_ms: i64,
    bucket_ts: i64,
    is_external: bool,
    price: &str,
) -> anyhow::Result<CachedOhlcCandle> {
    if is_external {
        if let Some(current) = trading_cache
            .external_ohlc
            .get_current_candle(token_mint, interval_ms)
            .await?
        {
            if current.bucket_ts == bucket_ts {
                return Ok(current);
            }
        }
        if let Some(latest) = trading_cache
            .external_ohlc
            .get_candles(token_mint, interval_ms, 1)
            .await?
            .into_iter()
            .next()
        {
            if latest.bucket_ts == bucket_ts {
                return Ok(latest);
            }
            if latest.bucket_ts < bucket_ts {
                return Ok(seed_candle(bucket_ts, &latest.close));
            }
        }
    } else {
        if let Some(current) = trading_cache
            .get_current_ohlc_candle(token_mint, interval_ms)
            .await?
        {
            if current.bucket_ts == bucket_ts {
                return Ok(current);
            }
        }
        if let Some(latest) = trading_cache
            .get_ohlc_candles(token_mint, interval_ms, 1)
            .await?
            .into_iter()
            .next()
        {
            if latest.bucket_ts == bucket_ts {
                return Ok(latest);
            }
            if latest.bucket_ts < bucket_ts {
                return Ok(seed_candle(bucket_ts, &latest.close));
            }
        }
    }

    Ok(seed_candle(bucket_ts, price))
}

fn overlay_trade(overlay: &PrivateOptimisticGraphOverlay) -> UnifiedTradeData {
    UnifiedTradeData {
        order_id: overlay
            .order_id
            .clone()
            .unwrap_or_else(|| overlay.overlay_id.clone()),
        transaction_hash: overlay
            .signature
            .clone()
            .unwrap_or_else(|| overlay.overlay_id.clone()),
        side: overlay.side.clone(),
        status: trade_status_from_overlay_state(overlay.state),
        amount_sol: overlay.amount_sol.clone(),
        amount_token: overlay.amount_token.clone(),
        price: overlay.price.clone(),
        user_address: overlay.user_id.clone(),
        timestamp: overlay.updated_at_ms,
    }
}

async fn overlay_ohlc(
    trading_cache: &TradingCache,
    overlay: &PrivateOptimisticGraphOverlay,
    interval_ms: i64,
    is_external: bool,
) -> anyhow::Result<OhlcCandleData> {
    let bucket_ts = overlay.updated_at_ms - overlay.updated_at_ms.rem_euclid(interval_ms.max(1));
    let base = base_candle(
        trading_cache,
        &overlay.token_mint,
        interval_ms,
        bucket_ts,
        is_external,
        &overlay.price,
    )
    .await?;

    let price = parse_decimal(&overlay.price);
    let base_volume = parse_decimal(&base.volume);
    let pending_volume = parse_decimal(&overlay.amount_sol);
    let display_volume = base_volume + pending_volume;
    let base_high = parse_decimal(&base.high);
    let base_low = parse_decimal(&base.low);
    let display_high = if base_high >= price { base_high } else { price };
    let display_low = if base_low.is_zero() || base_low <= price {
        if base_low.is_zero() {
            price
        } else {
            base_low
        }
    } else {
        price
    };
    let display_vwap = if display_volume > Decimal::ZERO {
        ((parse_decimal(&base.vwap) * base_volume) + (price * pending_volume)) / display_volume
    } else {
        price
    };

    Ok(OhlcCandleData {
        bucket_ts: base.bucket_ts,
        open: base.open.clone(),
        high: base.high.clone(),
        low: base.low.clone(),
        close: base.close.clone(),
        volume: base.volume.clone(),
        vwap: base.vwap.clone(),
        optimistic: Some(OptimisticOhlcData {
            display_close: price.to_string(),
            display_high: display_high.to_string(),
            display_low: display_low.to_string(),
            display_volume: display_volume.to_string(),
            display_vwap: display_vwap.to_string(),
            display_trade_count: base.trade_count.saturating_add(1),
            pending_trade_count: if matches!(
                overlay.state,
                PrivateOptimisticOverlayState::RolledBack
            ) {
                0
            } else {
                1
            },
        }),
    })
}

async fn publish_overlay(
    trading_cache: &TradingCache,
    overlay: &PrivateOptimisticGraphOverlay,
    kind: OptimisticOverlayEventKind,
    is_external: bool,
) -> anyhow::Result<()> {
    let trade_payload = OptimisticOverlayEventData {
        channel: cache::modules::PrivateOptimisticGraphCache::trade_channel_name(
            &overlay.user_id,
            &overlay.token_mint,
        ),
        kind,
        overlay_id: overlay.overlay_id.clone(),
        order_id: overlay.order_id.clone(),
        token_mint: overlay.token_mint.clone(),
        state: map_state(overlay.state),
        trade: Some(overlay_trade(overlay)),
        ohlc: None,
        signature: overlay.signature.clone(),
        interval_ms: None,
        expires_at_ms: Some(overlay.expires_at_ms),
    };
    trading_cache
        .private_optimistic
        .publish_trade_update(&overlay.user_id, &overlay.token_mint, &trade_payload)
        .await?;

    for interval_ms in OPTIMISTIC_OHLC_INTERVALS {
        let candle = overlay_ohlc(trading_cache, overlay, interval_ms, is_external).await?;
        let ohlc_payload = OptimisticOverlayEventData {
            channel: cache::modules::PrivateOptimisticGraphCache::ohlc_channel_name(
                &overlay.user_id,
                &overlay.token_mint,
                interval_ms,
            ),
            kind,
            overlay_id: overlay.overlay_id.clone(),
            order_id: overlay.order_id.clone(),
            token_mint: overlay.token_mint.clone(),
            state: map_state(overlay.state),
            trade: None,
            ohlc: Some(candle),
            signature: overlay.signature.clone(),
            interval_ms: Some(interval_ms),
            expires_at_ms: Some(overlay.expires_at_ms),
        };
        trading_cache
            .private_optimistic
            .publish_ohlc_update(
                &overlay.user_id,
                &overlay.token_mint,
                interval_ms,
                &ohlc_payload,
            )
            .await?;
    }

    Ok(())
}

#[allow(dead_code)]
pub async fn publish_sending_overlay(
    trading_cache: &TradingCache,
    user: &TradingUser,
    intent: &PreparedTradingIntent,
    is_external: bool,
) -> Result<(), AppError> {
    let now_ms = chrono::Utc::now().timestamp_millis();
    let overlay = PrivateOptimisticGraphOverlay {
        overlay_id: intent.overlay_id.clone(),
        order_id: None,
        user_id: user.user_id.to_string(),
        token_mint: intent.token_mint.clone(),
        side: intent.side.clone(),
        price: intent.graph_preview.derived_price.clone(),
        amount_sol: intent.graph_preview.amount_sol.clone(),
        amount_token: intent.graph_preview.amount_token.clone(),
        signature: None,
        state: PrivateOptimisticOverlayState::Sending,
        created_at_ms: now_ms,
        updated_at_ms: now_ms,
        expires_at_ms: intent.expires_at_ms,
    };
    trading_cache
        .private_optimistic
        .store_overlay(&overlay, optimistic_overlay_ttl_secs())
        .await
        .map_err(|e| {
            AppError::Internal(format!("Failed to store private optimistic overlay: {e}"))
        })?;
    publish_overlay(
        trading_cache,
        &overlay,
        OptimisticOverlayEventKind::Overlay,
        is_external,
    )
    .await
    .map_err(|e| AppError::Internal(format!("Failed to publish private optimistic overlay: {e}")))
}

#[allow(dead_code)]
pub async fn publish_submit_overlay(
    trading_cache: &TradingCache,
    user: &TradingUser,
    intent: &PreparedTradingIntent,
    order_id: &str,
    signature: Option<&str>,
    is_external: bool,
) -> Result<(), AppError> {
    let mut overlay = trading_cache
        .private_optimistic
        .get_overlay(&intent.overlay_id)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to load private optimistic overlay: {e}")))?
        .unwrap_or(PrivateOptimisticGraphOverlay {
            overlay_id: intent.overlay_id.clone(),
            order_id: None,
            user_id: user.user_id.to_string(),
            token_mint: intent.token_mint.clone(),
            side: intent.side.clone(),
            price: intent.graph_preview.derived_price.clone(),
            amount_sol: intent.graph_preview.amount_sol.clone(),
            amount_token: intent.graph_preview.amount_token.clone(),
            signature: None,
            state: PrivateOptimisticOverlayState::Sending,
            created_at_ms: chrono::Utc::now().timestamp_millis(),
            updated_at_ms: chrono::Utc::now().timestamp_millis(),
            expires_at_ms: intent.expires_at_ms,
        });
    overlay.order_id = Some(order_id.to_string());
    overlay.signature = signature.map(ToString::to_string);
    overlay.state = if signature.is_some() {
        PrivateOptimisticOverlayState::Pending
    } else {
        PrivateOptimisticOverlayState::Submitted
    };
    overlay.updated_at_ms = chrono::Utc::now().timestamp_millis();
    trading_cache
        .private_optimistic
        .store_overlay(&overlay, optimistic_overlay_ttl_secs())
        .await
        .map_err(|e| {
            AppError::Internal(format!("Failed to store private optimistic overlay: {e}"))
        })?;
    publish_overlay(
        trading_cache,
        &overlay,
        OptimisticOverlayEventKind::Overlay,
        is_external,
    )
    .await
    .map_err(|e| AppError::Internal(format!("Failed to publish private optimistic overlay: {e}")))
}

pub async fn reconcile_terminal_overlay(
    trading_cache: &TradingCache,
    payload: &PendingTradePayload,
    is_external: bool,
) -> Result<(), AppError> {
    let Some(mut overlay) = trading_cache
        .private_optimistic
        .get_overlay_by_order(&payload.order_id)
        .await
        .map_err(|e| {
            AppError::Internal(format!("Failed to load private optimistic overlay: {e}"))
        })?
    else {
        return Ok(());
    };

    overlay.signature = payload.signature.clone().or(overlay.signature.clone());
    overlay.updated_at_ms = chrono::Utc::now().timestamp_millis();
    overlay.state = match payload.status.as_str() {
        "confirmed" => PrivateOptimisticOverlayState::Confirmed,
        "failed" => PrivateOptimisticOverlayState::RolledBack,
        _ => PrivateOptimisticOverlayState::Pending,
    };

    trading_cache
        .private_optimistic
        .store_overlay(&overlay, optimistic_overlay_ttl_secs())
        .await
        .map_err(|e| {
            AppError::Internal(format!("Failed to store private optimistic overlay: {e}"))
        })?;
    let kind = if matches!(overlay.state, PrivateOptimisticOverlayState::RolledBack) {
        OptimisticOverlayEventKind::Rollback
    } else {
        OptimisticOverlayEventKind::Overlay
    };
    publish_overlay(trading_cache, &overlay, kind, is_external)
        .await
        .map_err(|e| {
            AppError::Internal(format!("Failed to publish private optimistic overlay: {e}"))
        })?;

    if matches!(
        overlay.state,
        PrivateOptimisticOverlayState::Confirmed | PrivateOptimisticOverlayState::RolledBack
    ) {
        publish_overlay(
            trading_cache,
            &overlay,
            OptimisticOverlayEventKind::Cleared,
            is_external,
        )
        .await
        .map_err(|e| {
            AppError::Internal(format!("Failed to publish private optimistic clear: {e}"))
        })?;
        trading_cache
            .private_optimistic
            .remove_overlay(
                &overlay.overlay_id,
                &overlay.user_id,
                &overlay.token_mint,
                overlay.order_id.as_deref(),
            )
            .await
            .map_err(|e| {
                AppError::Internal(format!("Failed to clear private optimistic overlay: {e}"))
            })?;
    }

    Ok(())
}

pub async fn publish_pending_payload_overlay(
    trading_cache: &TradingCache,
    payload: &PendingTradePayload,
    is_external: bool,
) -> Result<(), AppError> {
    let side = CanonicalTradeSide::from_str(&payload.trade_type).unwrap_or(CanonicalTradeSide::Buy);
    let (amount_sol, amount_token) = match side {
        CanonicalTradeSide::Buy => (
            format_amount_ui(
                &payload.amount_in,
                input_decimals_for_side(side, payload.token_decimals),
            ),
            format_amount_ui(
                &payload.expected_out,
                output_decimals_for_side(side, payload.token_decimals),
            ),
        ),
        CanonicalTradeSide::Sell => (
            format_amount_ui(
                &payload.expected_out,
                output_decimals_for_side(side, payload.token_decimals),
            ),
            format_amount_ui(
                &payload.amount_in,
                input_decimals_for_side(side, payload.token_decimals),
            ),
        ),
    };

    let now_ms = chrono::Utc::now().timestamp_millis();
    let overlay = PrivateOptimisticGraphOverlay {
        overlay_id: payload.order_id.clone(),
        order_id: Some(payload.order_id.clone()),
        user_id: payload.user_id.to_string(),
        token_mint: payload.token_mint.clone(),
        side: payload.trade_type.clone(),
        price: payload.price.clone(),
        amount_sol,
        amount_token,
        signature: payload.signature.clone(),
        state: PrivateOptimisticOverlayState::Pending,
        created_at_ms: now_ms,
        updated_at_ms: now_ms,
        expires_at_ms: now_ms.saturating_add((optimistic_overlay_ttl_secs() as i64) * 1000),
    };

    trading_cache
        .private_optimistic
        .store_overlay(&overlay, optimistic_overlay_ttl_secs())
        .await
        .map_err(|e| {
            AppError::Internal(format!("Failed to store private optimistic overlay: {e}"))
        })?;
    publish_overlay(
        trading_cache,
        &overlay,
        OptimisticOverlayEventKind::Overlay,
        is_external,
    )
    .await
    .map_err(|e| AppError::Internal(format!("Failed to publish private optimistic overlay: {e}")))
}

#[allow(dead_code)]
pub async fn list_private_overlays(
    trading_cache: &TradingCache,
    user_id: &str,
    token_mint: &str,
) -> Result<Vec<PrivateOptimisticGraphOverlay>, AppError> {
    trading_cache
        .private_optimistic
        .list_active_by_user_token(user_id, token_mint, 32)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to load private overlays: {e}")))
}

#[allow(dead_code)]
pub async fn trade_event_from_overlay(
    trading_cache: &TradingCache,
    overlay: &PrivateOptimisticGraphOverlay,
    is_external: bool,
) -> Result<OptimisticOverlayEventData, AppError> {
    let data = OptimisticOverlayEventData {
        channel: cache::modules::PrivateOptimisticGraphCache::trade_channel_name(
            &overlay.user_id,
            &overlay.token_mint,
        ),
        kind: if matches!(overlay.state, PrivateOptimisticOverlayState::RolledBack) {
            OptimisticOverlayEventKind::Rollback
        } else {
            OptimisticOverlayEventKind::Overlay
        },
        overlay_id: overlay.overlay_id.clone(),
        order_id: overlay.order_id.clone(),
        token_mint: overlay.token_mint.clone(),
        state: map_state(overlay.state),
        trade: Some(overlay_trade(overlay)),
        ohlc: None,
        signature: overlay.signature.clone(),
        interval_ms: None,
        expires_at_ms: Some(overlay.expires_at_ms),
    };
    let _ = (trading_cache, is_external);
    Ok(data)
}

#[allow(dead_code)]
pub async fn ohlc_event_from_overlay(
    trading_cache: &TradingCache,
    overlay: &PrivateOptimisticGraphOverlay,
    interval_ms: i64,
    is_external: bool,
) -> Result<OptimisticOverlayEventData, AppError> {
    let candle = overlay_ohlc(trading_cache, overlay, interval_ms, is_external)
        .await
        .map_err(|e| {
            AppError::Internal(format!("Failed to build private optimistic candle: {e}"))
        })?;
    Ok(OptimisticOverlayEventData {
        channel: cache::modules::PrivateOptimisticGraphCache::ohlc_channel_name(
            &overlay.user_id,
            &overlay.token_mint,
            interval_ms,
        ),
        kind: if matches!(overlay.state, PrivateOptimisticOverlayState::RolledBack) {
            OptimisticOverlayEventKind::Rollback
        } else {
            OptimisticOverlayEventKind::Overlay
        },
        overlay_id: overlay.overlay_id.clone(),
        order_id: overlay.order_id.clone(),
        token_mint: overlay.token_mint.clone(),
        state: map_state(overlay.state),
        trade: None,
        ohlc: Some(candle),
        signature: overlay.signature.clone(),
        interval_ms: Some(interval_ms),
        expires_at_ms: Some(overlay.expires_at_ms),
    })
}
