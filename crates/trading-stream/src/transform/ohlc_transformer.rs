use crate::runtime_metrics;
use crate::schema::trade_event::TradeEvent;
use cache::modules::ohlc_cache::{CachedOhlcCandle, CurrentCandleEntry, OhlcCache};
use rust_decimal::Decimal;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{mpsc, RwLock};
use tracing::{debug, info, instrument};

/// Standard TradingView intervals in milliseconds
pub const INTERVAL_1S: i64 = 1_000;
pub const INTERVAL_1M: i64 = 60_000;
pub const INTERVAL_5M: i64 = 300_000;
pub const INTERVAL_15M: i64 = 900_000;
pub const INTERVAL_1H: i64 = 3_600_000;
pub const INTERVAL_4H: i64 = 14_400_000;
pub const INTERVAL_1D: i64 = 86_400_000;
pub const INTERVAL_7D: i64 = 604_800_000;

/// All supported intervals for TradingView compatibility
pub const ALL_INTERVALS: &[i64] = &[
    INTERVAL_1S,
    INTERVAL_1M,
    INTERVAL_5M,
    INTERVAL_15M,
    INTERVAL_1H,
    INTERVAL_4H,
    INTERVAL_1D,
    INTERVAL_7D,
];

/// Completed candle event (sent when a candle closes)
#[derive(Debug, Clone)]
pub struct CompletedCandle {
    pub token_mint: String,
    pub interval_ms: i64,
    pub candle: CachedOhlcCandle,
}

#[derive(Debug, Clone)]
pub struct CurrentCandleUpdate {
    pub current: CachedOhlcCandle,
    pub previous_completed: Option<CachedOhlcCandle>,
    pub rolled_bucket: bool,
}

/// In-memory candle accumulator
#[derive(Debug, Clone)]
pub struct CandleAccumulator {
    pub bucket_ts: i64,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: Decimal,
    pub vwap_sum: Decimal, // price * volume
    pub vwap_vol: Decimal, // total volume for vwap
    pub trade_count: u32,
    /// Whether this candle has been modified since last flush
    pub is_dirty: bool,
    /// When this candle was last updated (for staleness checks)
    pub last_update: std::time::Instant,
}

impl CandleAccumulator {
    pub fn new(bucket_ts: i64, price: Decimal, volume: Decimal) -> Self {
        Self {
            bucket_ts,
            open: price,
            high: price,
            low: price,
            close: price,
            volume,
            vwap_sum: price * volume,
            vwap_vol: volume,
            trade_count: 1,
            is_dirty: true,
            last_update: std::time::Instant::now(),
        }
    }

    pub fn carry_forward(bucket_ts: i64, close: Decimal) -> Self {
        Self {
            bucket_ts,
            open: close,
            high: close,
            low: close,
            close,
            volume: Decimal::ZERO,
            vwap_sum: Decimal::ZERO,
            vwap_vol: Decimal::ZERO,
            trade_count: 0,
            is_dirty: true,
            last_update: std::time::Instant::now(),
        }
    }

    pub fn from_cached(candle: &CachedOhlcCandle) -> Self {
        let open = Decimal::from_str_exact(&candle.open).unwrap_or_default();
        let high = Decimal::from_str_exact(&candle.high).unwrap_or(open);
        let low = Decimal::from_str_exact(&candle.low).unwrap_or(open);
        let close = Decimal::from_str_exact(&candle.close).unwrap_or(open);
        let volume = Decimal::from_str_exact(&candle.volume).unwrap_or_default();
        let vwap = Decimal::from_str_exact(&candle.vwap).unwrap_or(close);

        Self {
            bucket_ts: candle.bucket_ts,
            open,
            high,
            low,
            close,
            volume,
            vwap_sum: vwap * volume,
            vwap_vol: volume,
            trade_count: candle.trade_count,
            is_dirty: true,
            last_update: std::time::Instant::now(),
        }
    }

    pub fn update(&mut self, price: Decimal, volume: Decimal) {
        if price > self.high {
            self.high = price;
        }
        if price < self.low {
            self.low = price;
        }
        self.close = price;
        self.volume += volume;
        self.vwap_sum += price * volume;
        self.vwap_vol += volume;
        self.trade_count += 1;
        self.is_dirty = true;
        self.last_update = std::time::Instant::now();
    }

    /// Mark this candle as clean (after flush to cache)
    pub fn mark_clean(&mut self) {
        self.is_dirty = false;
    }

    pub fn vwap(&self) -> Decimal {
        if self.vwap_vol.is_zero() {
            self.close
        } else {
            self.vwap_sum / self.vwap_vol
        }
    }

    pub fn to_cached(&self) -> CachedOhlcCandle {
        CachedOhlcCandle {
            bucket_ts: self.bucket_ts,
            open: self.open.to_string(),
            high: self.high.to_string(),
            low: self.low.to_string(),
            close: self.close.to_string(),
            volume: self.volume.to_string(),
            vwap: self.vwap().to_string(),
            trade_count: self.trade_count,
            // Phase 2 fields - initialized to zero/empty
            pending_volume: String::new(),
            pending_trade_count: 0,
        }
    }

    /// Aggregate multiple candles into one (for hierarchical rollups)
    pub fn aggregate(candles: &[CandleAccumulator], bucket_ts: i64) -> Option<Self> {
        if candles.is_empty() {
            return None;
        }

        let open = candles.first()?.open;
        let close = candles.last()?.close;
        let high = candles.iter().map(|c| c.high).max()?;
        let low = candles.iter().map(|c| c.low).min()?;
        let volume: Decimal = candles.iter().map(|c| c.volume).sum();
        let vwap_sum: Decimal = candles.iter().map(|c| c.vwap_sum).sum();
        let vwap_vol: Decimal = candles.iter().map(|c| c.vwap_vol).sum();
        let trade_count: u32 = candles.iter().map(|c| c.trade_count).sum();

        Some(Self {
            bucket_ts,
            open,
            high,
            low,
            close,
            volume,
            vwap_sum,
            vwap_vol,
            trade_count,
            is_dirty: true,
            last_update: std::time::Instant::now(),
        })
    }
}

pub fn apply_trade_to_current_candle(
    current: Option<&CachedOhlcCandle>,
    timestamp_ms: i64,
    interval_ms: i64,
    price: Decimal,
    volume: Decimal,
) -> CurrentCandleUpdate {
    let trade_bucket = OhlcTransformer::bucket_ts(timestamp_ms, interval_ms);

    match current {
        Some(existing) if !OhlcTransformer::is_new_bucket(trade_bucket, existing.bucket_ts) => {
            let mut accumulator = CandleAccumulator::from_cached(existing);
            accumulator.update(price, volume);
            CurrentCandleUpdate {
                current: accumulator.to_cached(),
                previous_completed: None,
                rolled_bucket: false,
            }
        }
        Some(existing) => CurrentCandleUpdate {
            current: CandleAccumulator::new(trade_bucket, price, volume).to_cached(),
            previous_completed: Some(existing.clone()),
            rolled_bucket: true,
        },
        None => CurrentCandleUpdate {
            current: CandleAccumulator::new(trade_bucket, price, volume).to_cached(),
            previous_completed: None,
            rolled_bucket: false,
        },
    }
}

/// Key: (token_mint, interval_ms)
type CurrentCandleKey = (String, i64);

pub struct OhlcTransformer {
    ohlc_cache: OhlcCache,
    /// Current (in-progress) candle per token × interval
    current_candles: Arc<RwLock<HashMap<CurrentCandleKey, CandleAccumulator>>>,
    /// Intervals to track (default: all TradingView intervals)
    intervals: Vec<i64>,
    /// Channel to send completed candles for Postgres batch writing
    completed_tx: Option<mpsc::UnboundedSender<CompletedCandle>>,
}

impl OhlcTransformer {
    pub fn new(ohlc_cache: OhlcCache) -> Self {
        Self {
            ohlc_cache,
            current_candles: Arc::new(RwLock::new(HashMap::new())),
            intervals: ALL_INTERVALS.to_vec(),
            completed_tx: None,
        }
    }

    /// Configure which intervals to track (default: all TradingView intervals)
    pub fn with_intervals(mut self, intervals: Vec<i64>) -> Self {
        self.intervals = intervals;
        self
    }

    /// Set channel for receiving completed candles (for Postgres batch writing)
    pub fn with_completed_sender(mut self, tx: mpsc::UnboundedSender<CompletedCandle>) -> Self {
        self.completed_tx = Some(tx);
        self
    }

    /// Get the channel sender for completed candles
    pub fn completed_sender(&self) -> Option<mpsc::UnboundedSender<CompletedCandle>> {
        self.completed_tx.clone()
    }

    /// Calculate bucket timestamp for a given interval
    #[inline]
    pub fn bucket_ts(timestamp_ms: i64, interval_ms: i64) -> i64 {
        (timestamp_ms / interval_ms) * interval_ms
    }

    /// Check if a trade is in a new bucket (candle close)
    #[inline]
    pub fn is_new_bucket(trade_bucket: i64, current_bucket: i64) -> bool {
        trade_bucket > current_bucket
    }

    #[instrument(skip(self, event), fields(token_mint = %event.token_mint))]
    pub async fn process(&self, event: &TradeEvent) -> anyhow::Result<()> {
        let price = event.price_sol;
        let volume = event.amount_sol;

        for &interval_ms in &self.intervals {
            let key = (event.token_mint.clone(), interval_ms);

            let mut candles = self.current_candles.write().await;
            let existing = candles.get(&key).map(CandleAccumulator::to_cached);
            let applied = apply_trade_to_current_candle(
                existing.as_ref(),
                event.timestamp_ms,
                interval_ms,
                price,
                volume,
            );

            if let Some(previous_completed) = applied.previous_completed.clone() {
                let completed = CompletedCandle {
                    token_mint: event.token_mint.clone(),
                    interval_ms,
                    candle: previous_completed.clone(),
                };

                if let Some(tx) = &self.completed_tx {
                    if let Err(e) = tx.send(completed) {
                        tracing::warn!("Failed to send completed candle: {}", e);
                    }
                }

                info!(
                    token_mint = %event.token_mint,
                    interval_ms,
                    bucket_ts = previous_completed.bucket_ts,
                    trade_count = previous_completed.trade_count,
                    "Candle closed"
                );
            }

            let cached = applied.current.clone();
            candles.insert(key, CandleAccumulator::from_cached(&cached));
            drop(candles); // Release lock before async operation

            self.ohlc_cache
                .set_current_candle(&event.token_mint, interval_ms, &cached)
                .await?;

            debug!(
                interval_ms,
                bucket_ts = cached.bucket_ts,
                rolled_bucket = applied.rolled_bucket,
                "Applied OHLC trade to current candle"
            );
        }

        Ok(())
    }

    /// Get the current (in-progress) candle for a token/interval
    pub async fn get_current_candle(
        &self,
        token_mint: &str,
        interval_ms: i64,
    ) -> Option<CachedOhlcCandle> {
        let candles = self.current_candles.read().await;
        candles
            .get(&(token_mint.to_string(), interval_ms))
            .map(|acc| acc.to_cached())
    }

    /// Periodic cleanup of stale candles (for tokens with no recent activity)
    pub async fn cleanup_old_buckets(&self, max_age_ms: i64) {
        let now = chrono::Utc::now().timestamp_millis();
        let mut candles = self.current_candles.write().await;

        let before = candles.len();
        candles.retain(|(_token, _interval), acc| now - acc.bucket_ts < max_age_ms);
        let after = candles.len();

        if before != after {
            info!(
                removed = before - after,
                remaining = after,
                "Cleaned up old OHLC accumulators"
            );
        }
    }

    /// Get count of active candle accumulators (for monitoring)
    pub async fn accumulator_count(&self) -> usize {
        self.current_candles.read().await.len()
    }
}

/// Batch flush interval for fallback/public reconciliation publishing.
pub const BATCH_FLUSH_INTERVAL_MS: u64 = 50;

/// Maximum pending candle updates before force flush (safety valve)
pub const MAX_PENDING_UPDATES: usize = 1000;

/// Batched OHLC transformer that collects trades and flushes to Redis every 250ms
///
/// This reduces Redis writes from per-trade to ~4 writes/second, following
/// the Binance kline stream pattern for efficiency.
pub struct BatchedOhlcTransformer {
    ohlc_cache: OhlcCache,
    /// Current (in-progress) candles per token × interval
    accumulators: HashMap<CurrentCandleKey, CandleAccumulator>,
    /// Intervals to track (default: all TradingView intervals)
    intervals: Vec<i64>,
    /// Channel to send completed candles for Postgres batch writing
    completed_tx: Option<mpsc::UnboundedSender<CompletedCandle>>,
}

fn advance_idle_buckets_inner(
    accumulators: &mut HashMap<CurrentCandleKey, CandleAccumulator>,
    completed_tx: Option<&mpsc::UnboundedSender<CompletedCandle>>,
    now_ms: i64,
) {
    for ((token_mint, interval_ms), current) in accumulators.iter_mut() {
        let current_bucket = OhlcTransformer::bucket_ts(now_ms, *interval_ms);

        while current_bucket > current.bucket_ts {
            if let Some(tx) = completed_tx {
                if let Err(e) = tx.send(CompletedCandle {
                    token_mint: token_mint.clone(),
                    interval_ms: *interval_ms,
                    candle: current.to_cached(),
                }) {
                    tracing::warn!("Failed to send completed candle: {}", e);
                }
            }

            let next_bucket = current.bucket_ts + *interval_ms;
            *current = CandleAccumulator::carry_forward(next_bucket, current.close);

            debug!(
                token_mint = %token_mint,
                interval_ms = *interval_ms,
                bucket_ts = next_bucket,
                "Advanced idle OHLC bucket with carry-forward candle"
            );
        }
    }
}

impl BatchedOhlcTransformer {
    pub fn new(ohlc_cache: OhlcCache) -> Self {
        Self {
            ohlc_cache,
            accumulators: HashMap::new(),
            intervals: ALL_INTERVALS.to_vec(),
            completed_tx: None,
        }
    }

    /// Configure which intervals to track
    pub fn with_intervals(mut self, intervals: Vec<i64>) -> Self {
        self.intervals = intervals;
        self
    }

    /// Set channel for receiving completed candles
    pub fn with_completed_sender(mut self, tx: mpsc::UnboundedSender<CompletedCandle>) -> Self {
        self.completed_tx = Some(tx);
        self
    }

    /// Process a trade event - updates in-memory accumulators without Redis write
    pub fn process_trade(&mut self, event: &TradeEvent) {
        let price = event.price_sol;
        let volume = event.amount_sol;

        for &interval_ms in &self.intervals {
            let key = (event.token_mint.clone(), interval_ms);

            let existing = self
                .accumulators
                .get(&key)
                .map(CandleAccumulator::to_cached);
            let applied = apply_trade_to_current_candle(
                existing.as_ref(),
                event.timestamp_ms,
                interval_ms,
                price,
                volume,
            );

            if let Some(previous_completed) = applied.previous_completed.clone() {
                let completed = CompletedCandle {
                    token_mint: event.token_mint.clone(),
                    interval_ms,
                    candle: previous_completed.clone(),
                };

                if let Some(tx) = &self.completed_tx {
                    if let Err(e) = tx.send(completed) {
                        tracing::warn!("Failed to send completed candle: {}", e);
                    }
                }

                debug!(
                    token_mint = %event.token_mint,
                    interval_ms,
                    bucket_ts = previous_completed.bucket_ts,
                    trade_count = previous_completed.trade_count,
                    "Candle closed (batched)"
                );
            }

            self.accumulators
                .insert(key, CandleAccumulator::from_cached(&applied.current));
        }
    }

    /// Count of dirty candles pending flush
    pub fn pending_count(&self) -> usize {
        self.accumulators.values().filter(|c| c.is_dirty).count()
    }

    pub fn advance_idle_buckets(&mut self, now_ms: i64) {
        advance_idle_buckets_inner(&mut self.accumulators, self.completed_tx.as_ref(), now_ms);
    }

    fn rehydrate_accumulators<I>(
        accumulators: &mut HashMap<CurrentCandleKey, CandleAccumulator>,
        intervals: &[i64],
        entries: I,
    ) -> usize
    where
        I: IntoIterator<Item = CurrentCandleEntry>,
    {
        let mut rehydrated = 0;

        for entry in entries {
            if !intervals.contains(&entry.interval_ms) {
                continue;
            }

            let key = (entry.token_mint, entry.interval_ms);
            let previous = accumulators.insert(key, CandleAccumulator::from_cached(&entry.candle));
            if previous.is_none() {
                rehydrated += 1;
            }
        }

        rehydrated
    }

    fn rehydrate_from_entries<I>(&mut self, entries: I) -> usize
    where
        I: IntoIterator<Item = CurrentCandleEntry>,
    {
        Self::rehydrate_accumulators(&mut self.accumulators, &self.intervals, entries)
    }

    pub async fn rehydrate_from_cache(&mut self) -> anyhow::Result<usize> {
        let entries = self.ohlc_cache.list_current_candles().await?;
        if entries.is_empty() {
            info!("No persisted current OHLC candles found for rehydration");
            return Ok(0);
        }

        let skipped_unsupported = entries
            .iter()
            .filter(|entry| !self.intervals.contains(&entry.interval_ms))
            .count();
        let persisted_entries = entries.len();
        let rehydrated = self.rehydrate_from_entries(entries);

        info!(
            persisted_entries,
            rehydrated,
            skipped_unsupported,
            accumulators = self.accumulator_count(),
            intervals = ?self.intervals,
            "Rehydrated batched OHLC accumulators from cache"
        );

        Ok(rehydrated)
    }

    /// Total accumulator count
    pub fn accumulator_count(&self) -> usize {
        self.accumulators.len()
    }

    /// Flush all dirty candles to Redis and publish updates
    ///
    /// Returns the number of candles flushed
    pub async fn flush(&mut self) -> anyhow::Result<usize> {
        let start = std::time::Instant::now();
        let mut flushed = 0;

        // Collect dirty candles to flush
        let dirty_keys: Vec<CurrentCandleKey> = self
            .accumulators
            .iter()
            .filter(|(_, acc)| acc.is_dirty)
            .map(|(k, _)| k.clone())
            .collect();

        for key in &dirty_keys {
            let (token_mint, interval_ms) = key;
            if let Some(acc) = self.accumulators.get_mut(key) {
                let cached = acc.to_cached();

                // Write to Redis and publish update
                if let Err(e) = self
                    .ohlc_cache
                    .set_current_candle(token_mint, *interval_ms, &cached)
                    .await
                {
                    tracing::warn!(
                        error = %e,
                        token_mint = %token_mint,
                        interval_ms,
                        "Failed to flush candle to Redis"
                    );
                    continue;
                }

                acc.mark_clean();
                flushed += 1;
            }
        }

        let elapsed = start.elapsed();
        if !dirty_keys.is_empty() && flushed == 0 {
            tracing::warn!(
                pending_dirty = dirty_keys.len(),
                "OHLC flush made no progress despite dirty candles"
            );
        }
        if flushed > 0 {
            runtime_metrics::record_ohlc_flush_now();
            debug!(
                flushed,
                elapsed_ms = elapsed.as_millis(),
                "Flushed dirty candles to Redis"
            );

            // Log metrics for observability
            // These can be scraped by log-based metrics collectors
            tracing::info!(
                target: "ohlc_metrics",
                flush_latency_ms = elapsed.as_millis() as u64,
                candles_flushed = flushed,
                "ohlc.batch_flush"
            );
        }

        Ok(flushed)
    }

    /// Run the batched transformer with a trade receiver and 250ms flush timer
    ///
    /// This is the main loop that:
    /// 1. Receives trades from the channel and updates accumulators
    /// 2. Flushes dirty candles every 250ms
    /// 3. Force flushes if pending count exceeds MAX_PENDING_UPDATES
    pub async fn run(mut self, mut trade_rx: mpsc::Receiver<TradeEvent>) {
        let mut flush_interval =
            tokio::time::interval(std::time::Duration::from_millis(BATCH_FLUSH_INTERVAL_MS));
        flush_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        info!(
            flush_interval_ms = BATCH_FLUSH_INTERVAL_MS,
            max_pending = MAX_PENDING_UPDATES,
            intervals = ?self.intervals,
            "Starting batched OHLC transformer"
        );

        loop {
            tokio::select! {
                // Process incoming trades
                Some(trade) = trade_rx.recv() => {
                    self.process_trade(&trade);

                    // Force flush if we have too many pending updates
                    if self.pending_count() >= MAX_PENDING_UPDATES {
                        debug!(pending = self.pending_count(), "Force flushing due to pending limit");
                        if let Err(e) = self.flush().await {
                            runtime_metrics::increment_ohlc_flush_failure();
                            tracing::error!(error = %e, "Force flush failed");
                        }
                    }
                }

                // Periodic flush
                _ = flush_interval.tick() => {
                    self.advance_idle_buckets(chrono::Utc::now().timestamp_millis());
                    if let Err(e) = self.flush().await {
                        runtime_metrics::increment_ohlc_flush_failure();
                        tracing::error!(error = %e, "Periodic flush failed");
                    }
                }

                // Channel closed - final flush and exit
                else => {
                    info!("Trade channel closed, performing final flush");
                    self.advance_idle_buckets(chrono::Utc::now().timestamp_millis());
                    if let Err(e) = self.flush().await {
                        runtime_metrics::increment_ohlc_flush_failure();
                        tracing::error!(error = %e, "Final flush failed");
                    }
                    break;
                }
            }
        }

        info!(
            accumulators = self.accumulator_count(),
            "Batched OHLC transformer stopped"
        );
    }

    /// Periodic cleanup of stale candles (for tokens with no recent activity)
    pub fn cleanup_old_buckets(&mut self, max_age_ms: i64) {
        let now = chrono::Utc::now().timestamp_millis();
        let before = self.accumulators.len();
        self.accumulators
            .retain(|(_token, _interval), acc| now - acc.bucket_ts < max_age_ms);
        let after = self.accumulators.len();

        if before != after {
            info!(
                removed = before - after,
                remaining = after,
                "Cleaned up old batched OHLC accumulators"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn test_bucket_ts() {
        // 1m interval (60000ms)
        // 1700000000123 / 60000 = 28333333.335, floor = 28333333
        // 28333333 * 60000 = 1699999980000
        assert_eq!(
            OhlcTransformer::bucket_ts(1700000000123, INTERVAL_1M),
            1699999980000
        );
        // 5m interval (300000ms)
        // 1700000000123 / 300000 = 5666666.667, floor = 5666666
        // 5666666 * 300000 = 1699999800000
        assert_eq!(
            OhlcTransformer::bucket_ts(1700000000123, INTERVAL_5M),
            1699999800000
        );
        // 1s interval (1000ms) - exact second boundary
        assert_eq!(
            OhlcTransformer::bucket_ts(1700000000123, INTERVAL_1S),
            1700000000000
        );
    }

    #[test]
    fn test_candle_accumulator() {
        let mut acc = CandleAccumulator::new(1000, dec!(1.5), dec!(100));
        assert_eq!(acc.open, dec!(1.5));
        assert_eq!(acc.high, dec!(1.5));
        assert_eq!(acc.low, dec!(1.5));
        assert_eq!(acc.close, dec!(1.5));
        assert_eq!(acc.trade_count, 1);

        // Price goes up
        acc.update(dec!(2.0), dec!(50));
        assert_eq!(acc.high, dec!(2.0));
        assert_eq!(acc.close, dec!(2.0));
        assert_eq!(acc.trade_count, 2);

        // Price goes down
        acc.update(dec!(1.0), dec!(25));
        assert_eq!(acc.low, dec!(1.0));
        assert_eq!(acc.close, dec!(1.0));
        assert_eq!(acc.trade_count, 3);

        // VWAP calculation
        // (1.5*100 + 2.0*50 + 1.0*25) / (100 + 50 + 25) = 275 / 175 = 1.571...
        let vwap = acc.vwap();
        assert!(vwap > dec!(1.57) && vwap < dec!(1.58));
    }

    #[test]
    fn test_candle_aggregation() {
        let candles = vec![
            CandleAccumulator::new(0, dec!(1.0), dec!(100)),
            CandleAccumulator {
                bucket_ts: 60000,
                open: dec!(1.0),
                high: dec!(2.0),
                low: dec!(0.5),
                close: dec!(1.5),
                volume: dec!(200),
                vwap_sum: dec!(250),
                vwap_vol: dec!(200),
                trade_count: 5,
                is_dirty: true,
                last_update: std::time::Instant::now(),
            },
        ];

        let agg = CandleAccumulator::aggregate(&candles, 0).unwrap();
        assert_eq!(agg.open, dec!(1.0)); // First candle's open
        assert_eq!(agg.close, dec!(1.5)); // Last candle's close
        assert_eq!(agg.high, dec!(2.0)); // Max high
        assert_eq!(agg.low, dec!(0.5)); // Min low (from second candle)
        assert_eq!(agg.volume, dec!(300)); // Sum of volumes
        assert_eq!(agg.trade_count, 6); // Sum of trade counts
    }

    #[test]
    fn test_dirty_flag() {
        // New candle should be dirty
        let mut acc = CandleAccumulator::new(1000, dec!(1.5), dec!(100));
        assert!(acc.is_dirty, "New candle should be dirty");

        // Mark clean
        acc.mark_clean();
        assert!(!acc.is_dirty, "Candle should be clean after mark_clean");

        // Update should set dirty again
        acc.update(dec!(2.0), dec!(50));
        assert!(acc.is_dirty, "Candle should be dirty after update");
    }

    #[test]
    fn test_last_update_timestamp() {
        let acc = CandleAccumulator::new(1000, dec!(1.5), dec!(100));
        let initial_update = acc.last_update;

        // Small delay to ensure timestamp changes
        std::thread::sleep(std::time::Duration::from_millis(1));

        let mut acc2 = CandleAccumulator::new(2000, dec!(1.5), dec!(100));
        acc2.update(dec!(2.0), dec!(50));

        // Update timestamp should be after initial
        assert!(acc2.last_update >= initial_update);
    }

    #[test]
    fn test_carry_forward_candle_uses_previous_close_with_zero_volume() {
        let acc = CandleAccumulator::carry_forward(60_000, dec!(3.25));

        assert_eq!(acc.bucket_ts, 60_000);
        assert_eq!(acc.open, dec!(3.25));
        assert_eq!(acc.high, dec!(3.25));
        assert_eq!(acc.low, dec!(3.25));
        assert_eq!(acc.close, dec!(3.25));
        assert_eq!(acc.volume, Decimal::ZERO);
        assert_eq!(acc.vwap(), dec!(3.25));
        assert_eq!(acc.trade_count, 0);
        assert!(acc.is_dirty);
    }

    #[test]
    fn apply_trade_to_current_candle_seeds_first_candle_when_empty() {
        let update = apply_trade_to_current_candle(None, 1_234, INTERVAL_1S, dec!(1.25), dec!(4.5));

        assert_eq!(update.current.bucket_ts, 1_000);
        assert_eq!(update.current.open, "1.25");
        assert_eq!(update.current.high, "1.25");
        assert_eq!(update.current.low, "1.25");
        assert_eq!(update.current.close, "1.25");
        assert_eq!(update.current.volume, "4.5");
        assert_eq!(update.current.vwap, "1.25");
        assert_eq!(update.current.trade_count, 1);
        assert!(update.previous_completed.is_none());
        assert!(!update.rolled_bucket);
    }

    #[test]
    fn apply_trade_to_current_candle_updates_same_bucket() {
        let existing = CachedOhlcCandle {
            bucket_ts: 1_000,
            open: "1.0".to_string(),
            high: "1.2".to_string(),
            low: "0.9".to_string(),
            close: "1.1".to_string(),
            volume: "5".to_string(),
            vwap: "1.06".to_string(),
            trade_count: 2,
            pending_volume: String::new(),
            pending_trade_count: 0,
        };

        let update =
            apply_trade_to_current_candle(Some(&existing), 1_900, INTERVAL_1S, dec!(1.3), dec!(2));

        assert_eq!(update.current.bucket_ts, existing.bucket_ts);
        assert_eq!(update.current.open, "1.0");
        assert_eq!(update.current.high, "1.3");
        assert_eq!(update.current.low, "0.9");
        assert_eq!(update.current.close, "1.3");
        assert_eq!(update.current.volume, "7");
        assert_eq!(update.current.trade_count, 3);
        assert!(update.previous_completed.is_none());
        assert!(!update.rolled_bucket);
    }

    #[test]
    fn apply_trade_to_current_candle_rolls_new_bucket_and_seeds_new_current() {
        let existing = CachedOhlcCandle {
            bucket_ts: 1_000,
            open: "1.0".to_string(),
            high: "1.2".to_string(),
            low: "0.9".to_string(),
            close: "1.1".to_string(),
            volume: "5".to_string(),
            vwap: "1.06".to_string(),
            trade_count: 2,
            pending_volume: String::new(),
            pending_trade_count: 0,
        };

        let update =
            apply_trade_to_current_candle(Some(&existing), 2_000, INTERVAL_1S, dec!(1.4), dec!(3));

        assert_eq!(
            update
                .previous_completed
                .as_ref()
                .map(|candle| candle.bucket_ts),
            Some(existing.bucket_ts)
        );
        assert_eq!(update.current.bucket_ts, 2_000);
        assert_eq!(update.current.open, "1.4");
        assert_eq!(update.current.high, "1.4");
        assert_eq!(update.current.low, "1.4");
        assert_eq!(update.current.close, "1.4");
        assert_eq!(update.current.volume, "3");
        assert_eq!(update.current.trade_count, 1);
        assert!(update.rolled_bucket);
    }

    #[test]
    fn test_advance_idle_buckets_rolls_to_next_bucket_without_new_trade() {
        let (completed_tx, mut completed_rx) = mpsc::unbounded_channel();
        let key = ("mint".to_string(), INTERVAL_1M);
        let mut current = CandleAccumulator::new(0, dec!(2.0), dec!(10));
        current.update(dec!(2.5), dec!(5));
        let mut accumulators = HashMap::new();
        accumulators.insert(key.clone(), current);

        advance_idle_buckets_inner(&mut accumulators, Some(&completed_tx), INTERVAL_1M + 1);

        let completed = completed_rx.try_recv().expect("completed candle");
        assert_eq!(completed.token_mint, "mint");
        assert_eq!(completed.interval_ms, INTERVAL_1M);
        assert_eq!(completed.candle.bucket_ts, 0);
        assert_eq!(completed.candle.close, "2.5");

        assert!(completed_rx.try_recv().is_err());

        let current = accumulators
            .get(&key)
            .expect("current accumulator should exist");
        assert_eq!(current.bucket_ts, INTERVAL_1M);
        assert_eq!(current.open, dec!(2.5));
        assert_eq!(current.high, dec!(2.5));
        assert_eq!(current.low, dec!(2.5));
        assert_eq!(current.close, dec!(2.5));
        assert_eq!(current.volume, Decimal::ZERO);
        assert_eq!(current.trade_count, 0);
        assert!(current.is_dirty);
    }

    #[test]
    fn test_advance_idle_buckets_handles_multi_bucket_gaps_with_carry_forward_candles() {
        let (completed_tx, mut completed_rx) = mpsc::unbounded_channel();
        let key = ("mint".to_string(), INTERVAL_1M);
        let mut current = CandleAccumulator::new(0, dec!(4.0), dec!(10));
        current.update(dec!(5.0), dec!(2));
        let mut accumulators = HashMap::new();
        accumulators.insert(key.clone(), current);

        advance_idle_buckets_inner(
            &mut accumulators,
            Some(&completed_tx),
            (INTERVAL_1M * 3) + 1,
        );

        let completed: Vec<CompletedCandle> =
            std::iter::from_fn(|| completed_rx.try_recv().ok()).collect();
        assert_eq!(completed.len(), 3);
        assert_eq!(
            completed
                .iter()
                .map(|candle| candle.candle.bucket_ts)
                .collect::<Vec<_>>(),
            vec![0, INTERVAL_1M, INTERVAL_1M * 2]
        );
        assert_eq!(completed[0].candle.close, "5.0");
        assert_eq!(completed[1].candle.volume, "0");
        assert_eq!(completed[1].candle.trade_count, 0);
        assert_eq!(completed[2].candle.volume, "0");
        assert_eq!(completed[2].candle.trade_count, 0);

        let current = accumulators
            .get(&key)
            .expect("current accumulator should exist");
        assert_eq!(current.bucket_ts, INTERVAL_1M * 3);
        assert_eq!(current.close, dec!(5.0));
        assert_eq!(current.volume, Decimal::ZERO);
        assert_eq!(current.trade_count, 0);
    }

    #[test]
    fn batched_transformer_rehydrates_accumulators_from_cached_entries() {
        let mut accumulators = HashMap::new();
        let intervals = vec![INTERVAL_1S, INTERVAL_1M];

        let entries = vec![
            CurrentCandleEntry {
                token_mint: "mint-a".to_string(),
                interval_ms: INTERVAL_1S,
                candle: CachedOhlcCandle {
                    bucket_ts: 1_000,
                    open: "1.0".to_string(),
                    high: "1.3".to_string(),
                    low: "0.9".to_string(),
                    close: "1.2".to_string(),
                    volume: "12".to_string(),
                    vwap: "1.15".to_string(),
                    trade_count: 3,
                    pending_volume: String::new(),
                    pending_trade_count: 0,
                },
            },
            CurrentCandleEntry {
                token_mint: "mint-a".to_string(),
                interval_ms: INTERVAL_1M,
                candle: CachedOhlcCandle {
                    bucket_ts: 60_000,
                    open: "1.0".to_string(),
                    high: "1.4".to_string(),
                    low: "0.8".to_string(),
                    close: "1.3".to_string(),
                    volume: "21".to_string(),
                    vwap: "1.18".to_string(),
                    trade_count: 5,
                    pending_volume: String::new(),
                    pending_trade_count: 0,
                },
            },
            CurrentCandleEntry {
                token_mint: "mint-a".to_string(),
                interval_ms: INTERVAL_5M,
                candle: CachedOhlcCandle {
                    bucket_ts: 300_000,
                    open: "9".to_string(),
                    high: "9".to_string(),
                    low: "9".to_string(),
                    close: "9".to_string(),
                    volume: "1".to_string(),
                    vwap: "9".to_string(),
                    trade_count: 1,
                    pending_volume: String::new(),
                    pending_trade_count: 0,
                },
            },
        ];

        let rehydrated =
            BatchedOhlcTransformer::rehydrate_accumulators(&mut accumulators, &intervals, entries);

        assert_eq!(rehydrated, 2);
        assert_eq!(accumulators.len(), 2);

        let one_second = accumulators
            .get(&("mint-a".to_string(), INTERVAL_1S))
            .expect("1s accumulator");
        assert_eq!(one_second.bucket_ts, 1_000);
        assert_eq!(one_second.close, dec!(1.2));
        assert_eq!(one_second.volume, dec!(12));
        assert_eq!(one_second.trade_count, 3);
        assert!(one_second.is_dirty);

        let one_minute = accumulators
            .get(&("mint-a".to_string(), INTERVAL_1M))
            .expect("1m accumulator");
        assert_eq!(one_minute.bucket_ts, 60_000);
        assert_eq!(one_minute.close, dec!(1.3));
        assert_eq!(one_minute.volume, dec!(21));
        assert_eq!(one_minute.trade_count, 5);

        assert!(!accumulators.contains_key(&("mint-a".to_string(), INTERVAL_5M)));
    }

    #[test]
    fn rehydrated_candle_advances_idle_bucket_without_new_trade() {
        let (completed_tx, mut completed_rx) = mpsc::unbounded_channel();
        let mut accumulators = HashMap::new();

        let rehydrated = BatchedOhlcTransformer::rehydrate_accumulators(
            &mut accumulators,
            &[INTERVAL_1M],
            vec![CurrentCandleEntry {
                token_mint: "mint-b".to_string(),
                interval_ms: INTERVAL_1M,
                candle: CachedOhlcCandle {
                    bucket_ts: 60_000,
                    open: "2.0".to_string(),
                    high: "2.5".to_string(),
                    low: "1.9".to_string(),
                    close: "2.4".to_string(),
                    volume: "18".to_string(),
                    vwap: "2.2".to_string(),
                    trade_count: 4,
                    pending_volume: String::new(),
                    pending_trade_count: 0,
                },
            }],
        );

        assert_eq!(rehydrated, 1);

        advance_idle_buckets_inner(
            &mut accumulators,
            Some(&completed_tx),
            (INTERVAL_1M * 2) + 1,
        );

        let completed = completed_rx.try_recv().expect("completed candle");
        assert_eq!(completed.token_mint, "mint-b");
        assert_eq!(completed.interval_ms, INTERVAL_1M);
        assert_eq!(completed.candle.bucket_ts, INTERVAL_1M);
        assert_eq!(completed.candle.close, "2.4");
        assert_eq!(completed.candle.volume, "18");
        assert_eq!(completed.candle.trade_count, 4);

        assert!(completed_rx.try_recv().is_err());

        let current = accumulators
            .get(&("mint-b".to_string(), INTERVAL_1M))
            .expect("rehydrated current accumulator");
        assert_eq!(current.bucket_ts, INTERVAL_1M * 2);
        assert_eq!(current.open, dec!(2.4));
        assert_eq!(current.high, dec!(2.4));
        assert_eq!(current.low, dec!(2.4));
        assert_eq!(current.close, dec!(2.4));
        assert_eq!(current.volume, Decimal::ZERO);
        assert_eq!(current.trade_count, 0);
        assert!(current.is_dirty);
    }
}
