use anyhow::Result;
use cache::modules::aggregation_cache::CachedTokenMetrics;
use cache::modules::ohlc_cache::OhlcCache;
use dotenvy::dotenv;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use shared::config::{trading_optimistic_overlay_enabled, RedisConfig};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use sqlx::Row;
use std::collections::HashMap;
use std::env;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::sync::RwLock;
use tracing::{info, warn};

use crate::admin::ensure_topics;
use crate::config::RedpandaConfig;
use crate::consumer::{BatchWriterConfig, PostgresBatchWriter, TradeConsumer, TradeConsumerConfig};
use crate::runtime_metrics;
use crate::schema::{
    aggregation_event::AggregationEvent,
    market_snapshot_event::{MarketSnapshotEvent, MarketSnapshotPointEvent},
    ohlc_event::OhlcEvent,
    trade_event::TradeEvent,
};
use crate::transform::{
    BatchedOhlcTransformer, CompletedCandle, MetricsTransformer, TokenDetailsTransformer,
    TrendingTransformer, TOKEN_DETAILS_FLUSH_INTERVAL_MS,
};
use crate::{AggregationProducer, MarketSnapshotProducer, OhlcProducer};

const CACHE_SCAN_COUNT: u64 = 128;

#[derive(Debug, Clone)]
struct SnapshotMetadata {
    name: String,
    symbol: String,
    image_url: String,
    decimals: u8,
}

#[derive(Clone)]
struct MarketSnapshotMaterializer {
    pool: PgPool,
    ohlc_cache: OhlcCache,
    metadata_cache: Arc<RwLock<HashMap<String, SnapshotMetadata>>>,
    holders_cache: Arc<RwLock<HashMap<String, (i64, i64)>>>,
}

impl MarketSnapshotMaterializer {
    fn new(pool: PgPool, ohlc_cache: OhlcCache) -> Self {
        Self {
            pool,
            ohlc_cache,
            metadata_cache: Arc::new(RwLock::new(HashMap::new())),
            holders_cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    async fn build_event(
        &self,
        trade: &TradeEvent,
        token_metrics: &CachedTokenMetrics,
    ) -> Result<MarketSnapshotEvent> {
        let metadata = self.load_metadata(&trade.token_mint).await?;
        let total_holders = self.load_holder_count(&trade.token_mint).await?;
        let chart_data = self.load_chart_preview(&trade.token_mint).await?;
        let sol_usd = trade
            .sol_usd_price
            .unwrap_or_else(|| Decimal::ZERO)
            .to_f64()
            .unwrap_or(0.0);
        let current_price_sol = trade.price_sol.to_f64();
        let current_price_usd = current_price_sol.map(|value| value * sol_usd);
        let market_cap_usd = trade.market_cap.to_f64().unwrap_or(0.0) * sol_usd;
        let price_change_pct_24h = token_metrics.pnl_24h.parse::<f64>().unwrap_or(0.0);

        Ok(MarketSnapshotEvent {
            event_id: uuid::Uuid::new_v4(),
            order_id: trade.order_id.clone(),
            transaction_hash: Some(trade.transaction_hash.clone()),
            token_mint: trade.token_mint.clone(),
            name: metadata.name,
            symbol: metadata.symbol,
            image_url: metadata.image_url,
            market_cap_usd,
            price_change_pct_24h,
            is_positive: price_change_pct_24h >= 0.0,
            decimals: metadata.decimals,
            chart_data,
            current_price_sol,
            current_price_usd,
            total_holders,
            source: "stream".to_string(),
            updated_at_ms: trade.timestamp_ms,
        })
    }

    async fn load_metadata(&self, token_mint: &str) -> Result<SnapshotMetadata> {
        if let Some(metadata) = self.metadata_cache.read().await.get(token_mint).cloned() {
            return Ok(metadata);
        }

        let row = sqlx::query(
            r#"
            SELECT
                indexed_tokens.token_name,
                indexed_tokens.token_symbol,
                indexed_tokens.token_uri,
                token_policy.decimals
            FROM indexed_tokens
            LEFT JOIN token_policy ON token_policy.mint = indexed_tokens.token_mint
            WHERE indexed_tokens.token_mint = $1
            LIMIT 1
            "#,
        )
        .bind(token_mint)
        .fetch_optional(&self.pool)
        .await?;

        let metadata = SnapshotMetadata {
            name: row
                .as_ref()
                .and_then(|value| value.try_get::<String, _>("token_name").ok())
                .unwrap_or_else(|| token_mint.chars().take(6).collect()),
            symbol: row
                .as_ref()
                .and_then(|value| value.try_get::<String, _>("token_symbol").ok())
                .unwrap_or_else(|| "TOKEN".to_string()),
            image_url: row
                .as_ref()
                .and_then(|value| value.try_get::<String, _>("token_uri").ok())
                .unwrap_or_default(),
            decimals: row
                .as_ref()
                .and_then(|value| value.try_get::<Option<i16>, _>("decimals").ok().flatten())
                .and_then(|value| u8::try_from(value).ok())
                .unwrap_or(6),
        };

        self.metadata_cache
            .write()
            .await
            .insert(token_mint.to_string(), metadata.clone());
        Ok(metadata)
    }

    async fn load_holder_count(&self, token_mint: &str) -> Result<i64> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        if let Some((holders, refreshed_at_ms)) =
            self.holders_cache.read().await.get(token_mint).copied()
        {
            if now_ms.saturating_sub(refreshed_at_ms) < 30_000 {
                return Ok(holders);
            }
        }

        let holders = sqlx::query_scalar::<_, i64>(
            r#"
            SELECT COALESCE(COUNT(DISTINCT CASE WHEN transaction_type = 'buy' THEN user_address END), 0)
            FROM indexed_trades
            WHERE token_mint = $1
            "#,
        )
        .bind(token_mint)
        .fetch_one(&self.pool)
        .await
        .unwrap_or(0);

        self.holders_cache
            .write()
            .await
            .insert(token_mint.to_string(), (holders, now_ms));
        Ok(holders)
    }

    async fn load_chart_preview(&self, token_mint: &str) -> Result<Vec<MarketSnapshotPointEvent>> {
        let mut candles = self.ohlc_cache.get_candles(token_mint, 60_000, 20).await?;
        candles.reverse();
        let mut points: Vec<MarketSnapshotPointEvent> = candles
            .into_iter()
            .map(|candle| MarketSnapshotPointEvent {
                timestamp: candle.bucket_ts,
                value: Decimal::from_str(&candle.close)
                    .unwrap_or_default()
                    .to_f64()
                    .unwrap_or(0.0),
            })
            .collect();

        if let Ok(Some(current)) = self.ohlc_cache.get_current_candle(token_mint, 60_000).await {
            let current_value = Decimal::from_str(&current.close)
                .unwrap_or_default()
                .to_f64()
                .unwrap_or(0.0);
            if !points
                .iter()
                .any(|point| point.timestamp == current.bucket_ts)
            {
                points.push(MarketSnapshotPointEvent {
                    timestamp: current.bucket_ts,
                    value: current_value,
                });
            }
        }

        points.sort_by_key(|point| point.timestamp);
        Ok(points)
    }
}

async fn invalidate_market_read_caches(
    cache_client: &cache::CacheClient,
    token_mint: &str,
) -> Result<()> {
    let chart_pattern = format!("chart:v2:{token_mint}:*");
    cache_client
        .scan_delete(&chart_pattern, CACHE_SCAN_COUNT)
        .await?;

    let token_details_key = format!(
        "{}:{token_mint}",
        cache::cluster_scoped_prefix(cache::constants::PREFIX_TOKEN_API_DETAILS)
    );
    let _ = cache_client.delete(&token_details_key).await?;

    Ok(())
}

pub async fn run_read_model_transformer_service() -> Result<()> {
    dotenv().ok();

    info!("Starting read-model transformer service");

    let database_url = env::var("DATABASE_URL").expect("DATABASE_URL must be set");
    let db_max_connections = env::var("DB_MAX_CONNECTIONS")
        .ok()
        .and_then(|raw| raw.parse::<u32>().ok())
        .unwrap_or(10);
    let db_min_connections = env::var("DB_MIN_CONNECTIONS")
        .ok()
        .and_then(|raw| raw.parse::<u32>().ok())
        .unwrap_or(1);
    let db_connection_timeout_seconds = env::var("DB_CONNECTION_TIMEOUT")
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .unwrap_or(30);
    let pool = PgPoolOptions::new()
        .max_connections(db_max_connections)
        .min_connections(db_min_connections)
        .acquire_timeout(Duration::from_secs(db_connection_timeout_seconds))
        .connect(&database_url)
        .await?;

    let redis_config = RedisConfig::from_env();
    let redis_manager = cache::RedisManager::new(redis_config).await?;
    let redis_handle = redis_manager.handle();
    let cache_client = Arc::new(cache::CacheClient::from_handle(redis_handle.clone()));

    let ohlc_cache = cache::modules::OhlcCache::new(redis_handle.clone());
    let aggregation_cache_for_metrics = cache::modules::AggregationCache::new(redis_handle.clone());
    let aggregation_cache_for_trending =
        cache::modules::AggregationCache::new(redis_handle.clone());
    let token_details_cache = cache::modules::TokenDetailsCache::new(redis_handle.clone());
    let trading_cache = cache::modules::TradingCache::new(redis_handle.clone());

    let batch_writer = Arc::new(PostgresBatchWriter::new(
        pool.clone(),
        BatchWriterConfig::default(),
    ));

    let redpanda_config = RedpandaConfig::from_env();
    ensure_topics(&redpanda_config).await?;
    let ohlc_producer = Arc::new(OhlcProducer::new(&redpanda_config)?);
    let aggregation_producer = Arc::new(AggregationProducer::new(&redpanda_config)?);
    let market_snapshot_producer = Arc::new(MarketSnapshotProducer::new(&redpanda_config)?);
    let snapshot_materializer = Arc::new(MarketSnapshotMaterializer::new(
        pool.clone(),
        ohlc_cache.clone(),
    ));

    let (candle_tx, mut candle_rx) = mpsc::unbounded_channel::<CompletedCandle>();
    let (trade_tx, trade_rx) = mpsc::channel::<TradeEvent>(1000);
    let (token_details_tx, mut token_details_rx) = mpsc::channel::<TradeEvent>(1000);

    let mut ohlc_transformer =
        BatchedOhlcTransformer::new(ohlc_cache).with_completed_sender(candle_tx);
    match ohlc_transformer.rehydrate_from_cache().await {
        Ok(rehydrated) => {
            info!(
                rehydrated,
                "Bootstrapped batched OHLC transformer from cache"
            );
        }
        Err(error) => {
            warn!(
                error = %error,
                "Failed to rehydrate batched OHLC transformer from cache; continuing without bootstrap state"
            );
        }
    }
    let metrics_transformer = Arc::new(MetricsTransformer::new(aggregation_cache_for_metrics));
    let trending_transformer = Arc::new(TrendingTransformer::new(aggregation_cache_for_trending));
    let token_details_transformer = TokenDetailsTransformer::new(token_details_cache);
    let token_details_sol_price = token_details_transformer.sol_usd_price();

    let candle_writer = batch_writer.clone();
    let historical_ohlc_cache = snapshot_materializer.ohlc_cache.clone();
    let ohlc_event_producer = ohlc_producer.clone();
    tokio::spawn(async move {
        info!("Started OHLC candle writer task");
        while let Some(candle) = candle_rx.recv().await {
            if let Err(error) = historical_ohlc_cache
                .upsert_candle(&candle.token_mint, candle.interval_ms, &candle.candle)
                .await
            {
                tracing::warn!(
                    error = %error,
                    token_mint = %candle.token_mint,
                    interval_ms = candle.interval_ms,
                    bucket_ts = candle.candle.bucket_ts,
                    "Failed to persist completed candle into Redis history"
                );
            }

            let event = OhlcEvent {
                token_mint: candle.token_mint.clone(),
                interval_ms: candle.interval_ms,
                bucket_ts: candle.candle.bucket_ts,
                open: Decimal::from_str(&candle.candle.open).unwrap_or_default(),
                high: Decimal::from_str(&candle.candle.high).unwrap_or_default(),
                low: Decimal::from_str(&candle.candle.low).unwrap_or_default(),
                close: Decimal::from_str(&candle.candle.close).unwrap_or_default(),
                volume: Decimal::from_str(&candle.candle.volume).unwrap_or_default(),
                vwap: Decimal::from_str(&candle.candle.vwap).unwrap_or_default(),
                trade_count: candle.candle.trade_count,
                updated_at: chrono::Utc::now().timestamp_millis(),
            };

            if let Err(error) = ohlc_event_producer.send(&event).await {
                tracing::warn!(error = %error, token_mint = %event.token_mint, interval_ms = event.interval_ms, "Failed to produce derived OHLC event");
            }

            if let Err(error) = candle_writer.push_candle(candle).await {
                tracing::error!("Failed to push completed candle: {}", error);
            }
        }
        info!("OHLC candle writer task stopped");
    });

    tokio::spawn(async move {
        info!("Starting batched OHLC transformer with 250ms flush interval");
        ohlc_transformer.run(trade_rx).await;
    });

    tokio::spawn(async move {
        info!(
            flush_interval_ms = TOKEN_DETAILS_FLUSH_INTERVAL_MS,
            "Starting token details transformer"
        );

        let mut transformer = token_details_transformer;
        let mut flush_interval =
            tokio::time::interval(Duration::from_millis(TOKEN_DETAILS_FLUSH_INTERVAL_MS));
        flush_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                Some(trade) = token_details_rx.recv() => {
                    transformer.process_trade(&trade);
                }
                _ = flush_interval.tick() => {
                    if let Err(error) = transformer.flush().await {
                        tracing::error!(error = %error, "Token details flush failed");
                    }
                }
                else => {
                    info!("Token details trade channel closed, performing final flush");
                    if let Err(error) = transformer.flush().await {
                        tracing::error!(error = %error, "Token details final flush failed");
                    }
                    break;
                }
            }
        }

        info!(
            accumulators = transformer.accumulator_count(),
            "Token details transformer stopped"
        );
    });

    let consumer = TradeConsumer::new(
        &redpanda_config,
        &TradeConsumerConfig {
            group_id: env::var("READ_MODEL_TRANSFORMER_CONSUMER_GROUP_ID")
                .unwrap_or_else(|_| "streamfun-read-model-transformer".to_string()),
            ..TradeConsumerConfig::default()
        },
    )?;

    let metrics_tx = metrics_transformer.clone();
    let trending_tx = trending_transformer.clone();
    let token_details_sol_price_tx = token_details_sol_price;
    let price_handle = redis_handle.clone();
    tokio::spawn(async move {
        loop {
            if let Ok(mut conn) = price_handle.get_connection().await {
                use redis::AsyncCommands;
                if let Ok(Some(price_str)) = conn.get::<_, Option<String>>("solana:price").await {
                    if let Ok(price) = price_str.parse::<f64>() {
                        metrics_tx.set_sol_usd_price(price).await;
                        trending_tx.set_sol_usd_price(price).await;
                    }
                    if let Ok(price_decimal) = Decimal::from_str(&price_str) {
                        *token_details_sol_price_tx.write().await = price_decimal;
                    }
                }
            }
            tokio::time::sleep(Duration::from_secs(30)).await;
        }
    });

    let metrics = metrics_transformer.clone();
    let trending = trending_transformer.clone();
    let writer = batch_writer.clone();
    let cache = Arc::new(trading_cache);
    let aggregations = aggregation_producer.clone();
    let snapshot_producer = market_snapshot_producer.clone();
    let snapshot_materializer = snapshot_materializer.clone();

    info!("Starting read-model transformer consumer loop");

    consumer
        .consume(|event| {
            let trade_tx = trade_tx.clone();
            let token_details_tx = token_details_tx.clone();
            let metrics = metrics.clone();
            let trending = trending.clone();
            let writer = writer.clone();
            let cache = cache.clone();
            let cache_client = cache_client.clone();
            let aggregations = aggregations.clone();
            let snapshot_producer = snapshot_producer.clone();
            let snapshot_materializer = snapshot_materializer.clone();

            async move {
                if !cache.mark_processed(&event.transaction_hash).await? {
                    return Ok(());
                }

                runtime_metrics::record_trade_consumed_now();

                // Persist the canonical trade first so downstream cache/producer failures
                // cannot skip the Postgres write for this event.
                writer.push(event.clone()).await?;

                if let Err(error) = trade_tx.send(event.clone()).await {
                    tracing::error!("Failed to send trade to OHLC transformer: {}", error);
                }

                if let Err(error) = token_details_tx.send(event.clone()).await {
                    tracing::error!("Failed to send trade to token details transformer: {}", error);
                }

                let token_metrics = metrics.process(&event).await?;
                trending.process(&event).await?;

                let aggregation_event = AggregationEvent {
                    event_id: uuid::Uuid::new_v4(),
                    token_mint: event.token_mint.clone(),
                    window: "token_metrics".to_string(),
                    metrics: serde_json::to_value(&token_metrics)?,
                    updated_at_ms: event.timestamp_ms,
                };
                if let Err(error) = aggregations.send(&aggregation_event).await {
                    tracing::warn!(error = %error, token_mint = %aggregation_event.token_mint, "Failed to produce aggregation event");
                }

                match snapshot_materializer.build_event(&event, &token_metrics).await {
                    Ok(snapshot_event) => {
                        if let Err(error) = snapshot_producer.send(&snapshot_event).await {
                            tracing::warn!(
                                error = %error,
                                token_mint = %snapshot_event.token_mint,
                                "Failed to produce market snapshot event"
                            );
                        }
                    }
                    Err(error) => {
                        tracing::warn!(
                            error = %error,
                            token_mint = %event.token_mint,
                            "Failed to materialize market snapshot event"
                        );
                    }
                }

                let cached_trade = cache::modules::trade_feed_cache::CachedTrade {
                    order_id: event.order_id.clone(),
                    transaction_hash: event.transaction_hash.clone(),
                    transaction_type: event.transaction_type.to_string().to_lowercase(),
                    status: "confirmed".to_string(),
                    price_sol: event.price_sol.to_string(),
                    amount_sol: event.amount_sol.to_string(),
                    amount_token: event.amount_token.to_string(),
                    user_address: event.user_address.clone(),
                    timestamp_ms: event.timestamp_ms,
                };

                if trading_optimistic_overlay_enabled() {
                    if let Some(order_id) = event.order_id.as_deref() {
                        if let Err(error) = cache
                            .optimistic
                            .clear_on_canonical(order_id, cache::constants::TTL_PROCESSED_TX)
                            .await
                        {
                            tracing::warn!(
                                error = %error,
                                order_id,
                                token_mint = %event.token_mint,
                                "Failed to clear optimistic overlay on canonical trade"
                            );
                        }
                    }
                }

                let public_fast_path_already_published = cache
                    .is_canonical_public_fast_path(&event.transaction_hash)
                    .await
                    .unwrap_or(false);
                if !public_fast_path_already_published {
                    cache.trades.push_trade(&event.token_mint, &cached_trade).await?;
                    cache
                        .trades
                        .publish_trade(&event.token_mint, &cached_trade)
                        .await?;
                }

                if let Err(error) = cache.token_details.mark_token_active(&event.token_mint).await {
                    tracing::warn!(error = %error, token_mint = %event.token_mint, "Failed to mark token active");
                }

                if let Err(error) =
                    invalidate_market_read_caches(cache_client.as_ref(), &event.token_mint).await
                {
                    tracing::debug!(
                        error = %error,
                        token_mint = %event.token_mint,
                        "Failed to invalidate market read caches after canonical trade"
                    );
                }
                Ok(())
            }
        })
        .await?;

    info!("Shutting down read-model transformer");
    batch_writer.flush().await?;
    Ok(())
}
