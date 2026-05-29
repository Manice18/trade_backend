use crate::schema::trade_event::TradeEvent;
use crate::transform::ohlc_transformer::CompletedCandle;
use anyhow::Result;
use chrono::DateTime;
use db::{CanonicalSwapConfirmationParams, TradeTransactionQueries};
use rust_decimal::Decimal;
use sqlx::{PgPool, Row};
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tracing::{info, instrument, warn};

pub struct BatchWriterConfig {
    pub batch_size: usize,
    pub flush_interval: Duration,
    pub ohlc_batch_size: usize,
}

impl Default for BatchWriterConfig {
    fn default() -> Self {
        Self {
            batch_size: 100,
            flush_interval: Duration::from_secs(1),
            ohlc_batch_size: 50,
        }
    }
}

pub struct PostgresBatchWriter {
    pool: PgPool,
    config: BatchWriterConfig,
    buffer: Arc<Mutex<Vec<TradeEvent>>>,
    ohlc_buffer: Arc<Mutex<Vec<CompletedCandle>>>,
    last_flush: Arc<Mutex<Instant>>,
}

impl PostgresBatchWriter {
    pub fn new(pool: PgPool, config: BatchWriterConfig) -> Self {
        Self {
            pool,
            config,
            buffer: Arc::new(Mutex::new(Vec::with_capacity(200))),
            ohlc_buffer: Arc::new(Mutex::new(Vec::with_capacity(100))),
            last_flush: Arc::new(Mutex::new(Instant::now())),
        }
    }

    /// Add event to buffer, flush if needed
    #[instrument(skip(self, event), fields(tx_hash = %event.transaction_hash))]
    pub async fn push(&self, event: TradeEvent) -> Result<()> {
        let mut buffer = self.buffer.lock().await;
        buffer.push(event);

        let should_flush = buffer.len() >= self.config.batch_size
            || self.last_flush.lock().await.elapsed() >= self.config.flush_interval;

        if should_flush {
            let events = std::mem::take(&mut *buffer);
            drop(buffer); // Release lock before flushing

            self.flush_batch(events).await?;
            *self.last_flush.lock().await = Instant::now();
        }

        Ok(())
    }

    /// Force flush any remaining events (trades and candles)
    pub async fn flush(&self) -> Result<()> {
        // Flush trades
        let mut buffer = self.buffer.lock().await;
        if !buffer.is_empty() {
            let events = std::mem::take(&mut *buffer);
            drop(buffer);
            self.flush_batch(events).await?;
        } else {
            drop(buffer);
        }

        // Flush OHLC candles
        let mut ohlc_buffer = self.ohlc_buffer.lock().await;
        if !ohlc_buffer.is_empty() {
            let candles = std::mem::take(&mut *ohlc_buffer);
            drop(ohlc_buffer);
            self.flush_ohlc_batch(candles).await?;
        }

        *self.last_flush.lock().await = Instant::now();
        Ok(())
    }

    /// Add completed OHLC candle to buffer, flush if needed
    #[instrument(skip(self, candle), fields(token_mint = %candle.token_mint, interval_ms = candle.interval_ms))]
    pub async fn push_candle(&self, candle: CompletedCandle) -> Result<()> {
        let mut buffer = self.ohlc_buffer.lock().await;
        buffer.push(candle);

        let should_flush = buffer.len() >= self.config.ohlc_batch_size
            || self.last_flush.lock().await.elapsed() >= self.config.flush_interval;

        if should_flush {
            let candles = std::mem::take(&mut *buffer);
            drop(buffer);

            self.flush_ohlc_batch(candles).await?;
            *self.last_flush.lock().await = Instant::now();
        }

        Ok(())
    }

    /// Flush OHLC candles to database
    #[instrument(skip(self, candles), fields(count = candles.len()))]
    async fn flush_ohlc_batch(&self, candles: Vec<CompletedCandle>) -> Result<()> {
        if candles.is_empty() {
            return Ok(());
        }

        let mut tx = self.pool.begin().await?;

        for completed in &candles {
            let candle = &completed.candle;

            // Parse decimal values from strings
            let open = Decimal::from_str(&candle.open).unwrap_or_default();
            let high = Decimal::from_str(&candle.high).unwrap_or_default();
            let low = Decimal::from_str(&candle.low).unwrap_or_default();
            let close = Decimal::from_str(&candle.close).unwrap_or_default();
            let volume = Decimal::from_str(&candle.volume).unwrap_or_default();
            let vwap = Decimal::from_str(&candle.vwap).unwrap_or_default();

            // Insert candle (ON CONFLICT DO UPDATE for upsert)
            // IMPORTANT: Use INCREMENTAL volume (+=) to match token_indexing.rs semantics
            // This ensures batch-flushed candles accumulate volume from prior trades
            let result = sqlx::query(
                r#"
                INSERT INTO ohlc_candles (
                    pair, interval_ms, bucket_ts,
                    open, high, low, close, volume, vwap, updated_at
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW())
                ON CONFLICT (pair, interval_ms, bucket_ts)
                DO UPDATE SET
                    high = GREATEST(ohlc_candles.high, EXCLUDED.high),
                    low = LEAST(ohlc_candles.low, EXCLUDED.low),
                    close = EXCLUDED.close,
                    volume = ohlc_candles.volume + EXCLUDED.volume,
                    vwap = CASE
                        WHEN (ohlc_candles.volume + EXCLUDED.volume) = 0
                        THEN EXCLUDED.vwap
                        ELSE ((ohlc_candles.vwap * ohlc_candles.volume) + (EXCLUDED.vwap * EXCLUDED.volume))
                             / (ohlc_candles.volume + EXCLUDED.volume)
                    END,
                    updated_at = NOW()
                "#,
            )
            .bind(&completed.token_mint)
            .bind(completed.interval_ms)
            .bind(candle.bucket_ts)
            .bind(open)
            .bind(high)
            .bind(low)
            .bind(close)
            .bind(volume)
            .bind(vwap)
            .execute(&mut *tx)
            .await;

            if let Err(e) = result {
                warn!(
                    token_mint = %completed.token_mint,
                    interval_ms = completed.interval_ms,
                    bucket_ts = candle.bucket_ts,
                    error = %e,
                    "Failed to insert OHLC candle"
                );
            }
        }

        tx.commit().await?;
        info!(count = candles.len(), "Flushed OHLC candles to Postgres");

        Ok(())
    }

    #[instrument(skip(self, events), fields(count = events.len()))]
    async fn flush_batch(&self, events: Vec<TradeEvent>) -> Result<()> {
        if events.is_empty() {
            return Ok(());
        }

        let mut tx = self.pool.begin().await?;
        let mut wallet_keys: Vec<String> = events
            .iter()
            .map(|event| event.user_address.to_lowercase())
            .collect();
        wallet_keys.sort();
        wallet_keys.dedup();

        let mut wallet_to_user: HashMap<String, uuid::Uuid> = HashMap::new();
        if !wallet_keys.is_empty() {
            let user_rows = sqlx::query(
                r#"
                SELECT id, wallet_address, server_wallet_address
                FROM users
                WHERE deleted_at IS NULL
                  AND (
                    LOWER(wallet_address) = ANY(SELECT LOWER(unnest($1::text[])))
                    OR LOWER(server_wallet_address) = ANY(SELECT LOWER(unnest($1::text[])))
                  )
                "#,
            )
            .bind(&wallet_keys)
            .fetch_all(&mut *tx)
            .await?;

            for row in user_rows {
                let user_id: uuid::Uuid = row.get("id");
                let wallet_address: Option<String> = row.get("wallet_address");
                let server_wallet_address: Option<String> = row.get("server_wallet_address");

                if let Some(wallet_address) = wallet_address {
                    wallet_to_user
                        .entry(wallet_address.to_lowercase())
                        .or_insert(user_id);
                }
                if let Some(server_wallet_address) = server_wallet_address {
                    wallet_to_user
                        .entry(server_wallet_address.to_lowercase())
                        .or_insert(user_id);
                }
            }
        }

        let mut canonical_swaps = Vec::new();

        for event in &events {
            let tx_type = format!("{:?}", event.transaction_type).to_lowercase();

            // Insert trade (ON CONFLICT DO NOTHING for idempotency)
            sqlx::query(
                r#"
                INSERT INTO indexed_trades (
                    token_mint, transaction_hash, transaction_type,
                    current_price_in_sol, amount_sol, amount_token,
                    user_address, virtual_pool, bonding_curve_progress,
                    market_cap, quote_reserve, sol_usd_price
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
                ON CONFLICT (transaction_hash) DO NOTHING
                "#,
            )
            .bind(&event.token_mint)
            .bind(&event.transaction_hash)
            .bind(&tx_type)
            .bind(event.price_sol)
            .bind(event.amount_sol)
            .bind(event.amount_token)
            .bind(&event.user_address)
            .bind(&event.virtual_pool)
            .bind(event.bonding_curve_progress)
            .bind(event.market_cap)
            .bind(event.quote_reserve)
            .bind(event.sol_usd_price)
            .execute(&mut *tx)
            .await?;

            // Update user_metrics
            sqlx::query(
                r#"
                INSERT INTO user_metrics (
                    user_address, token_mint, transaction_type,
                    total_sol_spent, total_token_spent
                ) VALUES ($1, $2, $3, $4, $5)
                ON CONFLICT (user_address, token_mint, transaction_type)
                DO UPDATE SET
                    total_sol_spent = user_metrics.total_sol_spent + EXCLUDED.total_sol_spent,
                    total_token_spent = user_metrics.total_token_spent + EXCLUDED.total_token_spent
                "#,
            )
            .bind(&event.user_address)
            .bind(&event.token_mint)
            .bind(&tx_type)
            .bind(event.amount_sol)
            .bind(event.amount_token)
            .execute(&mut *tx)
            .await?;

            if let Some(user_id) = wallet_to_user
                .get(&event.user_address.to_lowercase())
                .copied()
            {
                let Some(confirmed_at) = DateTime::from_timestamp_millis(event.timestamp_ms) else {
                    warn!(
                        signature = %event.transaction_hash,
                        timestamp_ms = event.timestamp_ms,
                        "Skipping canonical trade_transactions upsert due to invalid timestamp"
                    );
                    continue;
                };

                let (amount_in, amount_out) = match event.transaction_type {
                    crate::schema::trade_event::TradeType::Buy => {
                        (event.amount_sol, event.amount_token)
                    }
                    crate::schema::trade_event::TradeType::Sell => {
                        (event.amount_token, event.amount_sol)
                    }
                };

                canonical_swaps.push(CanonicalSwapConfirmationParams {
                    signature: event.transaction_hash.clone(),
                    user_id,
                    wallet_address: event.user_address.clone(),
                    token_mint: event.token_mint.clone(),
                    trade_type: event.transaction_type.to_string().to_lowercase(),
                    amount_in,
                    amount_out,
                    price: event.price_sol,
                    confirmed_at,
                });
            }
        }

        let trade_queries = TradeTransactionQueries::new(self.pool.clone());
        trade_queries
            .upsert_canonical_swap_confirmations_in_tx(&mut tx, &canonical_swaps)
            .await?;

        tx.commit().await?;
        info!(count = events.len(), "Flushed batch to Postgres");

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::trade_event::TradeType;
    use db::CreateTradeTransactionParams;
    use rust_decimal_macros::dec;
    use uuid::Uuid;

    fn test_trade_event(
        signature: &str,
        trade_type: TradeType,
        user_address: &str,
        timestamp_ms: i64,
        amount_sol: Decimal,
        amount_token: Decimal,
        price_sol: Decimal,
    ) -> TradeEvent {
        TradeEvent {
            event_id: Uuid::new_v4(),
            order_id: Some(format!("order-{signature}")),
            timestamp_ms,
            token_mint: "11111111111111111111111111111111".to_string(),
            transaction_hash: signature.to_string(),
            transaction_type: trade_type,
            price_sol,
            amount_sol,
            amount_token,
            user_address: user_address.to_string(),
            virtual_pool: "77777777777777777777777777777777".to_string(),
            bonding_curve_progress: dec!(0.1),
            market_cap: dec!(100),
            quote_reserve: Some(dec!(25)),
            sol_usd_price: Some(dec!(140)),
        }
    }

    async fn insert_user(
        pool: &PgPool,
        id: Uuid,
        username: &str,
        wallet_address: Option<&str>,
        server_wallet_address: Option<&str>,
    ) {
        let privy_user_id = format!("did:privy:{id}");
        sqlx::query(
            r#"
            INSERT INTO users (
                id,
                username,
                wallet_address,
                wallet_provider,
                wallet_type,
                privy_user_id,
                delegation_status,
                server_wallet_address
            )
            VALUES ($1, $2, $3, 'privy', 'privy_embedded', $4, 'none', $5)
            "#,
        )
        .bind(id)
        .bind(username)
        .bind(wallet_address)
        .bind(privy_user_id)
        .bind(server_wallet_address)
        .execute(pool)
        .await
        .expect("insert user");
    }

    fn test_writer(pool: PgPool) -> PostgresBatchWriter {
        PostgresBatchWriter::new(
            pool,
            BatchWriterConfig {
                batch_size: 100,
                flush_interval: Duration::from_secs(60),
                ohlc_batch_size: 100,
            },
        )
    }

    #[sqlx::test(migrations = "../../migrations")]
    async fn canonical_buy_confirms_pending_and_preserves_pending_only_fields(pool: PgPool) {
        let user_id = Uuid::new_v4();
        let embedded_wallet = "22222222222222222222222222222222";
        let server_wallet = "33333333333333333333333333333333";
        let pool_address = "66666666666666666666666666666666";
        let signature = "8888888888888888888888888888888888888888888888888888888888888888";
        insert_user(
            &pool,
            user_id,
            "buyer-preserve",
            Some(embedded_wallet),
            Some(server_wallet),
        )
        .await;

        let trade_queries = TradeTransactionQueries::new(pool.clone());
        trade_queries
            .insert_pending(CreateTradeTransactionParams {
                user_id,
                wallet_address: server_wallet.to_string(),
                signature: signature.to_string(),
                token_mint: "11111111111111111111111111111111".to_string(),
                pool_address: pool_address.to_string(),
                trade_type: "buy".to_string(),
                amount_in: dec!(1),
                amount_out: dec!(2),
                price: dec!(0.5),
                price_impact_bps: 42,
                priority_fee: Some(9_999),
                recipient_address: None,
            })
            .await
            .expect("insert pending trade");

        let writer = test_writer(pool.clone());
        writer
            .push(test_trade_event(
                signature,
                TradeType::Buy,
                server_wallet,
                1_710_000_000_000,
                dec!(5.25),
                dec!(9.75),
                dec!(0.33),
            ))
            .await
            .expect("push trade");
        writer.flush().await.expect("flush writer");

        let trade = trade_queries
            .get_by_signature(signature)
            .await
            .expect("query trade")
            .expect("trade should exist");

        assert_eq!(trade.user_id, user_id);
        assert_eq!(trade.wallet_address, server_wallet);
        assert_eq!(trade.trade_type, "buy");
        assert_eq!(trade.amount_in, dec!(5.25));
        assert_eq!(trade.amount_out, dec!(9.75));
        assert_eq!(trade.price, dec!(0.33));
        assert_eq!(trade.status, "confirmed");
        assert_eq!(trade.pool_address, pool_address);
        assert_eq!(trade.price_impact_bps, 42);
        assert_eq!(trade.priority_fee, Some(9_999));
        assert_eq!(
            trade.confirmed_at.map(|dt| dt.timestamp_millis()),
            Some(1_710_000_000_000)
        );
    }

    #[sqlx::test(migrations = "../../migrations")]
    async fn canonical_sell_confirms_pending_with_sell_amount_mapping(pool: PgPool) {
        let user_id = Uuid::new_v4();
        let wallet_address = "44444444444444444444444444444444";
        let pool_address = "66666666666666666666666666666666";
        let signature = "9999999999999999999999999999999999999999999999999999999999999999";
        insert_user(&pool, user_id, "seller-confirm", Some(wallet_address), None).await;

        let trade_queries = TradeTransactionQueries::new(pool.clone());
        trade_queries
            .insert_pending(CreateTradeTransactionParams {
                user_id,
                wallet_address: wallet_address.to_string(),
                signature: signature.to_string(),
                token_mint: "11111111111111111111111111111111".to_string(),
                pool_address: pool_address.to_string(),
                trade_type: "sell".to_string(),
                amount_in: dec!(2),
                amount_out: dec!(3),
                price: dec!(0.1),
                price_impact_bps: 11,
                priority_fee: Some(1_000),
                recipient_address: None,
            })
            .await
            .expect("insert pending sell");

        let writer = test_writer(pool.clone());
        writer
            .push(test_trade_event(
                signature,
                TradeType::Sell,
                wallet_address,
                1_710_000_000_500,
                dec!(4.5),
                dec!(8.5),
                dec!(0.9),
            ))
            .await
            .expect("push sell trade");
        writer.flush().await.expect("flush writer");

        let trade = trade_queries
            .get_by_signature(signature)
            .await
            .expect("query sell trade")
            .expect("sell trade should exist");

        assert_eq!(trade.trade_type, "sell");
        assert_eq!(trade.amount_in, dec!(8.5));
        assert_eq!(trade.amount_out, dec!(4.5));
        assert_eq!(trade.status, "confirmed");
        assert_eq!(
            trade.confirmed_at.map(|dt| dt.timestamp_millis()),
            Some(1_710_000_000_500)
        );
    }

    #[sqlx::test(migrations = "../../migrations")]
    async fn canonical_swap_inserts_confirmed_row_for_known_user_without_pending(pool: PgPool) {
        let user_id = Uuid::new_v4();
        let wallet_address = "55555555555555555555555555555555";
        let signature = "7777777777777777777777777777777777777777777777777777777777777777";
        insert_user(&pool, user_id, "buyer-direct", Some(wallet_address), None).await;

        let writer = test_writer(pool.clone());
        writer
            .push(test_trade_event(
                signature,
                TradeType::Buy,
                wallet_address,
                1_710_000_001_000,
                dec!(1.2),
                dec!(3.4),
                dec!(0.25),
            ))
            .await
            .expect("push direct trade");
        writer.flush().await.expect("flush writer");

        let trade = TradeTransactionQueries::new(pool.clone())
            .get_by_signature(signature)
            .await
            .expect("query direct trade")
            .expect("direct trade should exist");

        assert_eq!(trade.user_id, user_id);
        assert_eq!(trade.trade_type, "buy");
        assert_eq!(trade.status, "confirmed");
        assert_eq!(trade.pool_address, "");
        assert_eq!(trade.price_impact_bps, 0);
        assert_eq!(trade.priority_fee, None);
        assert_eq!(trade.recipient_address, None);
    }

    #[sqlx::test(migrations = "../../migrations")]
    async fn canonical_swap_skips_trade_transactions_for_unknown_wallet(pool: PgPool) {
        let signature = "6666666666666666666666666666666666666666666666666666666666666666";
        let writer = test_writer(pool.clone());
        writer
            .push(test_trade_event(
                signature,
                TradeType::Buy,
                "88888888888888888888888888888888",
                1_710_000_002_000,
                dec!(7),
                dec!(14),
                dec!(0.5),
            ))
            .await
            .expect("push unknown trade");
        writer.flush().await.expect("flush writer");

        let trade_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM trade_transactions WHERE signature = $1")
                .bind(signature)
                .fetch_one(&pool)
                .await
                .expect("query trade count");
        let indexed_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM indexed_trades WHERE transaction_hash = $1")
                .bind(signature)
                .fetch_one(&pool)
                .await
                .expect("query indexed trade count");

        assert_eq!(trade_count, 0);
        assert_eq!(indexed_count, 1);
    }
}
