use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;

use anyhow::Result;
use cache::modules::{
    CachedOhlcCandle, CachedTrade, OptimisticTradeLifecycleState, OptimisticTradeOverlay,
};
use cache::TradingCache;
use rust_decimal::Decimal;
use shared::config::trading_optimistic_overlay_enabled;
use shared::types::{OhlcCandleData, OptimisticOhlcData, TradeStatus, UnifiedTradeData};

pub const OPTIMISTIC_OHLC_INTERVALS: [i64; 8] = [
    1_000,
    60_000,
    300_000,
    900_000,
    3_600_000,
    14_400_000,
    86_400_000,
    604_800_000,
];

const MAX_OVERLAYS_PER_TOKEN: isize = 256;

pub fn trade_status_from_str(status: &str) -> TradeStatus {
    match status {
        "pending" => TradeStatus::Pending,
        "failed" => TradeStatus::Failed,
        _ => TradeStatus::Confirmed,
    }
}

pub fn unified_trade_from_cached(trade: CachedTrade) -> UnifiedTradeData {
    UnifiedTradeData {
        order_id: trade.order_id.unwrap_or_default(),
        transaction_hash: trade.transaction_hash,
        side: trade.transaction_type,
        status: trade_status_from_str(&trade.status),
        amount_sol: trade.amount_sol,
        amount_token: trade.amount_token,
        price: trade.price_sol,
        user_address: trade.user_address,
        timestamp: trade.timestamp_ms,
    }
}

pub fn ohlc_data_from_cached(candle: CachedOhlcCandle) -> OhlcCandleData {
    OhlcCandleData {
        bucket_ts: candle.bucket_ts,
        open: candle.open,
        high: candle.high,
        low: candle.low,
        close: candle.close,
        volume: candle.volume,
        vwap: candle.vwap,
        optimistic: None,
    }
}

pub fn normalize_ohlc_snapshot_candles(
    db_candles: Vec<OhlcCandleData>,
    current_candle: Option<CachedOhlcCandle>,
    limit: usize,
) -> Vec<OhlcCandleData> {
    let mut by_bucket: BTreeMap<i64, OhlcCandleData> = BTreeMap::new();
    for candle in db_candles {
        by_bucket.insert(candle.bucket_ts, candle);
    }
    if let Some(current) = current_candle {
        by_bucket.insert(current.bucket_ts, ohlc_data_from_cached(current));
    }

    let mut candles: Vec<OhlcCandleData> = by_bucket.into_values().collect();
    if candles.len() > limit {
        candles = candles.split_off(candles.len() - limit);
    }
    candles
}

fn trade_dedupe_key(trade: &CachedTrade) -> String {
    match trade.order_id.as_deref() {
        Some(order_id) if !order_id.is_empty() => format!("order:{order_id}"),
        _ => format!("tx:{}", trade.transaction_hash),
    }
}

pub fn merge_trade_views(
    confirmed_trades: Vec<CachedTrade>,
    optimistic_trades: Vec<OptimisticTradeOverlay>,
    limit: usize,
) -> Vec<UnifiedTradeData> {
    let mut merged: HashMap<String, CachedTrade> = HashMap::new();

    for overlay in optimistic_trades {
        if overlay.state != OptimisticTradeLifecycleState::Pending
            && overlay.state != OptimisticTradeLifecycleState::AwaitingCanonical
        {
            continue;
        }
        let trade = overlay.as_cached_trade();
        merged.entry(trade_dedupe_key(&trade)).or_insert(trade);
    }

    for trade in confirmed_trades {
        let dedupe_key = trade_dedupe_key(&trade);
        match merged.get(&dedupe_key) {
            Some(existing) if existing.timestamp_ms > trade.timestamp_ms => {}
            _ => {
                merged.insert(dedupe_key, trade);
            }
        }
    }

    let mut trades: Vec<CachedTrade> = merged.into_values().collect();
    trades.sort_by(
        |left, right| match right.timestamp_ms.cmp(&left.timestamp_ms) {
            Ordering::Equal => right.transaction_hash.cmp(&left.transaction_hash),
            other => other,
        },
    );
    trades.truncate(limit);
    trades.into_iter().map(unified_trade_from_cached).collect()
}

pub async fn build_merged_trade_snapshot(
    trading_cache: &TradingCache,
    token_mint: &str,
    limit: usize,
) -> Result<Vec<UnifiedTradeData>> {
    let confirmed = trading_cache
        .get_recent_trades(token_mint, limit as isize)
        .await?;
    if !trading_optimistic_overlay_enabled() {
        return Ok(merge_trade_views(confirmed, Vec::new(), limit));
    }
    let optimistic = trading_cache
        .optimistic
        .list_active_by_token(token_mint, MAX_OVERLAYS_PER_TOKEN)
        .await?;
    Ok(merge_trade_views(confirmed, optimistic, limit))
}

fn decimal_from_str(value: &str) -> Decimal {
    Decimal::from_str(value).unwrap_or(Decimal::ZERO)
}

fn bucket_for_timestamp(timestamp_ms: i64, interval_ms: i64) -> i64 {
    timestamp_ms - timestamp_ms.rem_euclid(interval_ms.max(1))
}

fn seeded_candle(bucket_ts: i64, price: &str) -> CachedOhlcCandle {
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

async fn latest_confirmed_candle(
    trading_cache: &TradingCache,
    token_mint: &str,
    interval_ms: i64,
) -> Result<Option<CachedOhlcCandle>> {
    if let Some(current) = trading_cache
        .get_current_ohlc_candle(token_mint, interval_ms)
        .await?
    {
        return Ok(Some(current));
    }
    trading_cache
        .ohlc
        .get_latest_candle(token_mint, interval_ms)
        .await
}

async fn base_candle_for_bucket(
    trading_cache: &TradingCache,
    token_mint: &str,
    interval_ms: i64,
    target_bucket: i64,
    overlays: &[OptimisticTradeOverlay],
) -> Result<Option<CachedOhlcCandle>> {
    if let Some(current) = trading_cache
        .get_current_ohlc_candle(token_mint, interval_ms)
        .await?
    {
        if current.bucket_ts == target_bucket {
            return Ok(Some(current));
        }
    }

    if let Some(latest) = trading_cache
        .ohlc
        .get_latest_candle(token_mint, interval_ms)
        .await?
    {
        if latest.bucket_ts == target_bucket {
            return Ok(Some(latest));
        }

        if latest.bucket_ts < target_bucket {
            return Ok(Some(seeded_candle(target_bucket, &latest.close)));
        }
    }

    if let Some(overlay) = overlays
        .iter()
        .filter(|overlay| bucket_for_timestamp(overlay.timestamp_ms, interval_ms) == target_bucket)
        .min_by_key(|overlay| overlay.timestamp_ms)
    {
        return Ok(Some(seeded_candle(target_bucket, &overlay.price)));
    }

    Ok(None)
}

fn apply_optimistic_overlays(
    base: CachedOhlcCandle,
    overlays: &[OptimisticTradeOverlay],
) -> OhlcCandleData {
    let mut display_high = decimal_from_str(&base.high);
    let mut display_low = decimal_from_str(&base.low);
    let mut display_close = decimal_from_str(&base.close);
    let mut pending_volume = Decimal::ZERO;
    let mut latest_overlay_ts = i64::MIN;
    let base_volume = decimal_from_str(&base.volume);
    let base_vwap = decimal_from_str(&base.vwap);
    let mut vwap_numerator = base_vwap * base_volume;

    for overlay in overlays {
        let price = decimal_from_str(&overlay.price);
        let amount_sol = decimal_from_str(&overlay.amount_sol);
        if price > display_high {
            display_high = price;
        }
        if price < display_low {
            display_low = price;
        }
        if overlay.timestamp_ms >= latest_overlay_ts {
            latest_overlay_ts = overlay.timestamp_ms;
            display_close = price;
        }
        pending_volume += amount_sol;
        vwap_numerator += price * amount_sol;
    }

    let display_volume = base_volume + pending_volume;
    let display_vwap = if display_volume > Decimal::ZERO {
        vwap_numerator / display_volume
    } else {
        display_close
    };

    OhlcCandleData {
        bucket_ts: base.bucket_ts,
        open: base.open,
        high: base.high,
        low: base.low,
        close: base.close,
        volume: base.volume,
        vwap: base.vwap,
        optimistic: Some(OptimisticOhlcData {
            display_close: display_close.to_string(),
            display_high: display_high.to_string(),
            display_low: display_low.to_string(),
            display_volume: display_volume.to_string(),
            display_vwap: display_vwap.to_string(),
            display_trade_count: base.trade_count.saturating_add(overlays.len() as u32),
            pending_trade_count: overlays.len() as u32,
        }),
    }
}

pub async fn build_current_ohlc_payload(
    trading_cache: &TradingCache,
    token_mint: &str,
    interval_ms: i64,
    target_bucket: Option<i64>,
) -> Result<Option<OhlcCandleData>> {
    if !trading_optimistic_overlay_enabled() {
        return Ok(
            latest_confirmed_candle(trading_cache, token_mint, interval_ms)
                .await?
                .map(ohlc_data_from_cached),
        );
    }

    let overlays = trading_cache
        .optimistic
        .list_active_by_token(token_mint, MAX_OVERLAYS_PER_TOKEN)
        .await?;

    let bucket = target_bucket.or_else(|| {
        overlays
            .iter()
            .map(|overlay| bucket_for_timestamp(overlay.timestamp_ms, interval_ms))
            .max()
    });

    let Some(bucket) = bucket else {
        return Ok(
            latest_confirmed_candle(trading_cache, token_mint, interval_ms)
                .await?
                .map(ohlc_data_from_cached),
        );
    };

    let relevant: Vec<OptimisticTradeOverlay> = overlays
        .into_iter()
        .filter(|overlay| bucket_for_timestamp(overlay.timestamp_ms, interval_ms) == bucket)
        .collect();

    let Some(base) =
        base_candle_for_bucket(trading_cache, token_mint, interval_ms, bucket, &relevant).await?
    else {
        return Ok(None);
    };

    if relevant.is_empty() {
        return Ok(Some(ohlc_data_from_cached(base)));
    }

    Ok(Some(apply_optimistic_overlays(base, &relevant)))
}

pub async fn build_merged_ohlc_snapshot(
    trading_cache: &TradingCache,
    token_mint: &str,
    interval_ms: i64,
    db_candles: Vec<OhlcCandleData>,
    limit: usize,
) -> Result<Vec<OhlcCandleData>> {
    let current = trading_cache
        .get_current_ohlc_candle(token_mint, interval_ms)
        .await?;
    let mut candles = normalize_ohlc_snapshot_candles(db_candles, current, limit);
    if !trading_optimistic_overlay_enabled() {
        return Ok(candles);
    }
    if let Some(last) = candles.last_mut() {
        if let Some(payload) =
            build_current_ohlc_payload(trading_cache, token_mint, interval_ms, Some(last.bucket_ts))
                .await?
        {
            *last = payload;
        }
    } else if let Some(payload) =
        build_current_ohlc_payload(trading_cache, token_mint, interval_ms, None).await?
    {
        candles.push(payload);
    }
    Ok(candles)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn confirmed_trade(order_id: Option<&str>, tx: &str, timestamp_ms: i64) -> CachedTrade {
        CachedTrade {
            order_id: order_id.map(ToString::to_string),
            transaction_hash: tx.to_string(),
            transaction_type: "buy".to_string(),
            status: "confirmed".to_string(),
            price_sol: "2".to_string(),
            amount_sol: "1".to_string(),
            amount_token: "10".to_string(),
            user_address: "wallet".to_string(),
            timestamp_ms,
        }
    }

    fn overlay(
        order_id: &str,
        timestamp_ms: i64,
        price: &str,
        amount_sol: &str,
    ) -> OptimisticTradeOverlay {
        OptimisticTradeOverlay {
            order_id: order_id.to_string(),
            token_mint: "mint".to_string(),
            side: "buy".to_string(),
            price: price.to_string(),
            amount_sol: amount_sol.to_string(),
            amount_token: "10".to_string(),
            user_address: "wallet".to_string(),
            timestamp_ms,
            signature: format!("sig-{order_id}"),
            state: OptimisticTradeLifecycleState::Pending,
        }
    }

    #[test]
    fn merge_trade_views_prefers_confirmed_for_same_order() {
        let trades = merge_trade_views(
            vec![confirmed_trade(Some("order-1"), "tx-1", 200)],
            vec![overlay("order-1", 100, "1", "1")],
            10,
        );

        assert_eq!(trades.len(), 1);
        assert_eq!(trades[0].status, TradeStatus::Confirmed);
        assert_eq!(trades[0].transaction_hash, "tx-1");
    }

    #[test]
    fn merge_trade_views_keeps_pending_when_no_confirmed_trade_exists() {
        let trades = merge_trade_views(Vec::new(), vec![overlay("order-1", 100, "1", "1")], 10);
        assert_eq!(trades.len(), 1);
        assert_eq!(trades[0].status, TradeStatus::Pending);
    }

    #[test]
    fn apply_optimistic_overlays_updates_display_fields_without_touching_base() {
        let base = CachedOhlcCandle {
            bucket_ts: 1_000,
            open: "1".to_string(),
            high: "2".to_string(),
            low: "1".to_string(),
            close: "1.5".to_string(),
            volume: "3".to_string(),
            vwap: "1.4".to_string(),
            trade_count: 2,
            pending_volume: String::new(),
            pending_trade_count: 0,
        };

        let payload = apply_optimistic_overlays(
            base,
            &[
                overlay("o1", 1_100, "2.5", "1"),
                overlay("o2", 1_200, "0.9", "2"),
            ],
        );

        assert_eq!(payload.close, "1.5");
        let optimistic = payload.optimistic.expect("optimistic payload");
        assert_eq!(optimistic.display_high, "2.5");
        assert_eq!(optimistic.display_low, "0.9");
        assert_eq!(optimistic.display_close, "0.9");
        assert_eq!(optimistic.display_volume, "6");
        assert_eq!(optimistic.display_trade_count, 4);
        assert_eq!(optimistic.pending_trade_count, 2);
    }
}
