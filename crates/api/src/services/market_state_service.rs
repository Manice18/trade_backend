use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use cache::cluster_scoped_prefix;
use cache::modules::ohlc_cache::CachedOhlcCandle;
use cache::CacheClient;
use cache::TradingCache;

use crate::services::clickhouse::{ChartOhlcV2Row, ClickHouseClient};
use crate::services::market_snapshot::{MarketSnapshot, MarketSnapshotPoint};
use crate::state::AppState;

#[derive(Clone)]
pub struct MarketStateService {
    trading_cache: Arc<TradingCache>,
    cache_client: Option<Arc<CacheClient>>,
    clickhouse_client: Option<ClickHouseClient>,
}

impl MarketStateService {
    pub fn new(
        trading_cache: Arc<TradingCache>,
        cache_client: Option<Arc<CacheClient>>,
        clickhouse_client: Option<ClickHouseClient>,
    ) -> Self {
        Self {
            trading_cache,
            cache_client,
            clickhouse_client,
        }
    }

    pub fn from_state(state: &AppState) -> Option<Self> {
        Some(Self::new(
            state.trading_cache.clone()?,
            state.cache_client.clone(),
            ClickHouseClient::from_env(),
        ))
    }

    pub async fn store_owned_read_interval_history(
        &self,
        token_mint: &str,
        interval_ms: i64,
        candles: &[CachedOhlcCandle],
        source: &str,
    ) -> Result<()> {
        if candles.is_empty() {
            return Ok(());
        }

        self.trading_cache
            .ohlc
            .batch_upsert_candles(token_mint, interval_ms, candles)
            .await?;
        if let Some(last) = candles.last() {
            self.trading_cache
                .ohlc
                .set_current_candle(token_mint, interval_ms, last)
                .await?;
        }

        self.write_clickhouse_rows(token_mint, interval_ms, candles, source)
            .await?;
        Ok(())
    }

    pub async fn mirror_owned_read_current_candle(
        &self,
        token_mint: &str,
        interval_ms: i64,
        current: &CachedOhlcCandle,
        previous_current: Option<&CachedOhlcCandle>,
        source: &str,
    ) -> Result<()> {
        if let Some(previous) =
            previous_current.filter(|value| value.bucket_ts != current.bucket_ts)
        {
            self.trading_cache
                .ohlc
                .upsert_candle(token_mint, interval_ms, previous)
                .await?;
        }

        self.trading_cache
            .ohlc
            .set_current_candle(token_mint, interval_ms, current)
            .await?;
        self.write_clickhouse_rows(token_mint, interval_ms, &[current.clone()], source)
            .await?;

        Ok(())
    }

    pub async fn snapshot_chart_data(&self, token_mint: &str) -> Result<Vec<MarketSnapshotPoint>> {
        let candles = self
            .trading_cache
            .ohlc
            .get_candles(token_mint, 60_000, 20)
            .await?;
        Ok(candles
            .into_iter()
            .rev()
            .map(|candle| MarketSnapshotPoint {
                timestamp: candle.bucket_ts,
                value: candle.close.parse::<f64>().unwrap_or_default(),
            })
            .collect())
    }

    pub async fn refresh_market_snapshot(
        &self,
        token_mint: &str,
        snapshot: &MarketSnapshot,
        ttl: Duration,
    ) -> Result<()> {
        let Some(cache_client) = self.cache_client.as_ref() else {
            return Ok(());
        };

        cache_client
            .set(
                &format!("{}:{token_mint}", cluster_scoped_prefix("market_snapshot")),
                snapshot,
                ttl,
            )
            .await?;
        Ok(())
    }

    async fn write_clickhouse_rows(
        &self,
        token_mint: &str,
        interval_ms: i64,
        candles: &[CachedOhlcCandle],
        source: &str,
    ) -> Result<()> {
        let Some(clickhouse) = self.clickhouse_client.as_ref() else {
            return Ok(());
        };

        let ingest_ts_ms = chrono::Utc::now().timestamp_millis();
        let rows: Vec<ChartOhlcV2Row> = candles
            .iter()
            .map(|candle| ChartOhlcV2Row {
                token_mint: token_mint.to_string(),
                interval_ms,
                bucket_ts: candle.bucket_ts,
                open: candle.open.clone(),
                high: candle.high.clone(),
                low: candle.low.clone(),
                close: candle.close.clone(),
                volume: candle.volume.clone(),
                vwap: candle.vwap.clone(),
                source: source.to_string(),
                ingest_ts_ms,
            })
            .collect();

        clickhouse.insert_chart_ohlc_rows(&rows).await?;
        Ok(())
    }
}
