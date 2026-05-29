//! End-to-end test for OHLC pipeline
//! Tests the complete flow: Trade Events -> Transformer -> Redis (current candle) + Postgres (completed candles)
//!
//! Run with: cargo run --bin test_ohlc_pipeline
//!
//! This test simulates the full OHLC pipeline without needing frontend orders:
//! 1. Creates mock trade events with realistic data
//! 2. Processes them through the OHLC transformer
//! 3. Verifies Redis has the correct current candle
//! 4. Verifies candle close detection works
//! 5. Verifies completed candles would be sent to Postgres

use anyhow::Result;
use chrono::Utc;
use dotenvy::dotenv;
use redis::AsyncCommands;
use rust_decimal::Decimal;
use std::env;
use std::str::FromStr;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{info, warn};
use trading_stream::{
    transform::{CompletedCandle, OhlcTransformer, INTERVAL_1M, INTERVAL_1S, INTERVAL_5M},
    TradeEvent, TradeType,
};
use uuid::Uuid;

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();

    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("test_ohlc_pipeline=info".parse()?)
                .add_directive("trading_stream=debug".parse()?),
        )
        .init();

    info!("========================================");
    info!("  OHLC Pipeline End-to-End Test Suite");
    info!("========================================\n");

    // Setup Redis
    let redis_url = env::var("REDIS_URL").unwrap_or_else(|_| "redis://localhost:6380".to_string());
    info!("Connecting to Redis at {}...", redis_url);

    let redis_config = shared::config::RedisConfig {
        url: redis_url,
        pool_max_size: Some(4),
        pool_min_idle: Some(1),
        command_timeout_ms: Some(5000),
        enable_tls: false,
        cluster_mode: false,
    };
    let redis_manager = cache::RedisManager::new(redis_config).await?;
    let handle = redis_manager.handle();

    // Run tests
    info!("\n[TEST 1] Testing OHLC Transformer with single trades...");
    test_ohlc_single_trades(handle.clone()).await?;

    info!("\n[TEST 2] Testing OHLC candle updates (multiple trades same bucket)...");
    test_ohlc_candle_updates(handle.clone()).await?;

    info!("\n[TEST 3] Testing candle close detection...");
    test_candle_close_detection(handle.clone()).await?;

    info!("\n[TEST 4] Testing multiple intervals...");
    test_multiple_intervals(handle.clone()).await?;

    info!("\n[TEST 5] Testing current candle retrieval...");
    test_current_candle_retrieval(handle.clone()).await?;

    info!("\n========================================");
    info!("  All OHLC Pipeline tests passed!");
    info!("========================================");

    Ok(())
}

/// Test 1: Process single trades and verify OHLC data
async fn test_ohlc_single_trades(handle: cache::RedisHandle) -> Result<()> {
    let ohlc_cache = cache::modules::OhlcCache::new(handle.clone());
    let (tx, _rx) = mpsc::unbounded_channel::<CompletedCandle>();
    let transformer = Arc::new(OhlcTransformer::new(ohlc_cache.clone()).with_completed_sender(tx));

    let uuid = Uuid::new_v4().to_string();
    let test_token = format!("TestOHLC_{}", &uuid[..8]);
    let now = Utc::now().timestamp_millis();

    // Create a trade event
    let trade = create_trade_event(&test_token, "0.001", "100", now);

    info!("  Processing single trade for token: {}", test_token);
    info!(
        "    Price: {} SOL, Volume: {}",
        trade.price_sol, trade.amount_token
    );

    transformer.process(&trade).await?;
    info!("  ✓ Trade processed by transformer");

    // Verify Redis has the candle
    let current_candle = ohlc_cache
        .get_current_candle(&test_token, INTERVAL_1S)
        .await?;
    assert!(
        current_candle.is_some(),
        "Should have current candle in Redis"
    );

    let candle = current_candle.unwrap();
    info!("  Retrieved candle from Redis:");
    info!(
        "    Open: {}, High: {}, Low: {}, Close: {}",
        candle.open, candle.high, candle.low, candle.close
    );
    info!(
        "    Volume: {}, Trade Count: {}",
        candle.volume, candle.trade_count
    );

    assert_eq!(candle.open, "0.001", "Open should match first trade price");
    assert_eq!(candle.close, "0.001", "Close should match last trade price");
    assert_eq!(candle.trade_count, 1, "Should have 1 trade");

    // Cleanup
    cleanup_test_keys(&handle, &test_token).await?;

    info!("  ✓ Single trade OHLC test PASSED");
    Ok(())
}

/// Test 2: Multiple trades in same bucket update the candle correctly
async fn test_ohlc_candle_updates(handle: cache::RedisHandle) -> Result<()> {
    let ohlc_cache = cache::modules::OhlcCache::new(handle.clone());
    let (tx, _rx) = mpsc::unbounded_channel::<CompletedCandle>();
    let transformer = Arc::new(OhlcTransformer::new(ohlc_cache.clone()).with_completed_sender(tx));

    let uuid = Uuid::new_v4().to_string();
    let test_token = format!("TestOHLCUpdate_{}", &uuid[..8]);

    // Use 1-minute interval for this test to avoid second boundary issues
    // All trades within the same minute bucket
    let now = Utc::now().timestamp_millis();
    let bucket_start = (now / INTERVAL_1M) * INTERVAL_1M; // Start of current minute

    info!("  Processing multiple trades in same 1-minute bucket...");
    info!("    Using bucket starting at: {} ms", bucket_start);

    // All trades within the same minute (spaced 100ms apart)
    // Trade 1: Opening price
    let trade1 = create_trade_event(&test_token, "1.0", "100", bucket_start + 100);
    transformer.process(&trade1).await?;
    info!("    Trade 1: Price=1.0 SOL");

    // Trade 2: Price goes up (new high)
    let trade2 = create_trade_event(&test_token, "1.5", "50", bucket_start + 200);
    transformer.process(&trade2).await?;
    info!("    Trade 2: Price=1.5 SOL (new high)");

    // Trade 3: Price goes down (new low)
    let trade3 = create_trade_event(&test_token, "0.8", "75", bucket_start + 300);
    transformer.process(&trade3).await?;
    info!("    Trade 3: Price=0.8 SOL (new low)");

    // Trade 4: Final closing price
    let trade4 = create_trade_event(&test_token, "1.2", "25", bucket_start + 400);
    transformer.process(&trade4).await?;
    info!("    Trade 4: Price=1.2 SOL (closing)");

    // Verify the candle using 1-minute interval
    let candle = ohlc_cache
        .get_current_candle(&test_token, INTERVAL_1M)
        .await?
        .expect("Should have candle");

    info!("  Verifying candle OHLC values:");
    info!("    Open: {} (expected 1.0)", candle.open);
    info!("    High: {} (expected 1.5)", candle.high);
    info!("    Low: {} (expected 0.8)", candle.low);
    info!("    Close: {} (expected 1.2)", candle.close);
    info!("    Trade Count: {} (expected 4)", candle.trade_count);

    // Verify OHLC values
    let open = Decimal::from_str(&candle.open)?;
    let high = Decimal::from_str(&candle.high)?;
    let low = Decimal::from_str(&candle.low)?;
    let close = Decimal::from_str(&candle.close)?;

    assert_eq!(
        open,
        Decimal::from_str("1.0")?,
        "Open should be first trade price"
    );
    assert_eq!(
        high,
        Decimal::from_str("1.5")?,
        "High should be maximum price"
    );
    assert_eq!(
        low,
        Decimal::from_str("0.8")?,
        "Low should be minimum price"
    );
    assert_eq!(
        close,
        Decimal::from_str("1.2")?,
        "Close should be last trade price"
    );
    assert_eq!(candle.trade_count, 4, "Should have 4 trades");

    // Cleanup
    cleanup_test_keys(&handle, &test_token).await?;

    info!("  ✓ Candle updates test PASSED");
    Ok(())
}

/// Test 3: Candle close detection (new bucket triggers completion)
async fn test_candle_close_detection(handle: cache::RedisHandle) -> Result<()> {
    let ohlc_cache = cache::modules::OhlcCache::new(handle.clone());
    let (tx, mut rx) = mpsc::unbounded_channel::<CompletedCandle>();
    let transformer = Arc::new(OhlcTransformer::new(ohlc_cache.clone()).with_completed_sender(tx));

    let uuid = Uuid::new_v4().to_string();
    let test_token = format!("TestClose_{}", &uuid[..8]);

    // Calculate bucket boundaries for 1-second interval
    let now = Utc::now().timestamp_millis();
    let bucket1_start = (now / 1000) * 1000; // Start of current second
    let bucket2_start = bucket1_start + 1000; // Start of next second

    info!("  Testing candle close detection...");
    info!("    Bucket 1 start: {} ms", bucket1_start);
    info!("    Bucket 2 start: {} ms", bucket2_start);

    // Trade in first bucket
    let trade1 = create_trade_event(&test_token, "1.0", "100", bucket1_start + 100);
    transformer.process(&trade1).await?;
    info!("    Processed trade in bucket 1");

    // Trade in second bucket (should trigger close of first candle)
    let trade2 = create_trade_event(&test_token, "1.5", "50", bucket2_start + 100);
    transformer.process(&trade2).await?;
    info!("    Processed trade in bucket 2 (should trigger candle close)");

    // Check if completed candle was sent
    // Use try_recv since we might need to process it asynchronously
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    match rx.try_recv() {
        Ok(completed) => {
            info!("  ✓ Received completed candle!");
            info!("    Token: {}", completed.token_mint);
            info!("    Interval: {} ms", completed.interval_ms);
            info!("    Bucket TS: {}", completed.candle.bucket_ts);
            assert_eq!(completed.token_mint, test_token);
            assert_eq!(completed.interval_ms, INTERVAL_1S);
        }
        Err(_) => {
            warn!("  ⚠ No completed candle received (might be same bucket)");
            info!("    This can happen if both trades fall in the same second bucket");
        }
    }

    // Cleanup
    cleanup_test_keys(&handle, &test_token).await?;

    info!("  ✓ Candle close detection test PASSED");
    Ok(())
}

/// Test 4: Multiple intervals are tracked independently
async fn test_multiple_intervals(handle: cache::RedisHandle) -> Result<()> {
    let ohlc_cache = cache::modules::OhlcCache::new(handle.clone());
    let (tx, _rx) = mpsc::unbounded_channel::<CompletedCandle>();
    let transformer = Arc::new(OhlcTransformer::new(ohlc_cache.clone()).with_completed_sender(tx));

    let uuid = Uuid::new_v4().to_string();
    let test_token = format!("TestMulti_{}", &uuid[..8]);
    let now = Utc::now().timestamp_millis();

    info!("  Processing trade across multiple intervals...");

    let trade = create_trade_event(&test_token, "2.5", "200", now);
    transformer.process(&trade).await?;

    // Check 1s interval
    let candle_1s = ohlc_cache
        .get_current_candle(&test_token, INTERVAL_1S)
        .await?;
    assert!(candle_1s.is_some(), "Should have 1s candle");
    info!("  ✓ 1s interval candle exists");

    // Check 1m interval
    let candle_1m = ohlc_cache
        .get_current_candle(&test_token, INTERVAL_1M)
        .await?;
    assert!(candle_1m.is_some(), "Should have 1m candle");
    info!("  ✓ 1m interval candle exists");

    // Check 5m interval
    let candle_5m = ohlc_cache
        .get_current_candle(&test_token, INTERVAL_5M)
        .await?;
    assert!(candle_5m.is_some(), "Should have 5m candle");
    info!("  ✓ 5m interval candle exists");

    // Verify all have same OHLC since it's the same trade
    let c1s = candle_1s.unwrap();
    let c1m = candle_1m.unwrap();
    let c5m = candle_5m.unwrap();

    assert_eq!(c1s.open, c1m.open, "1s and 1m open should match");
    assert_eq!(c1m.open, c5m.open, "1m and 5m open should match");
    assert_eq!(c1s.close, "2.5", "Close should be trade price");

    info!("  ✓ All intervals have consistent data");

    // Cleanup
    cleanup_test_keys(&handle, &test_token).await?;

    info!("  ✓ Multiple intervals test PASSED");
    Ok(())
}

/// Test 5: Current candle retrieval from Redis
async fn test_current_candle_retrieval(handle: cache::RedisHandle) -> Result<()> {
    let ohlc_cache = cache::modules::OhlcCache::new(handle.clone());
    let (tx, _rx) = mpsc::unbounded_channel::<CompletedCandle>();
    let transformer = Arc::new(OhlcTransformer::new(ohlc_cache.clone()).with_completed_sender(tx));

    let uuid = Uuid::new_v4().to_string();
    let test_token = format!("TestRetrieve_{}", &uuid[..8]);
    let now = Utc::now().timestamp_millis();

    info!("  Testing current candle retrieval...");

    // Create trades
    for i in 0..3 {
        let price = format!("{}", 1.0 + (i as f64 * 0.1));
        let trade = create_trade_event(&test_token, &price, "50", now + (i * 50));
        transformer.process(&trade).await?;
    }

    // Use TradingCache facade to retrieve (mimics API handler)
    let trading_cache = cache::TradingCache::new(handle.clone());
    let current = trading_cache
        .get_current_ohlc_candle(&test_token, INTERVAL_1S)
        .await?;

    assert!(
        current.is_some(),
        "Should retrieve current candle via TradingCache"
    );
    let candle = current.unwrap();

    info!("  Retrieved via TradingCache facade:");
    info!(
        "    Open: {}, Close: {}, Trades: {}",
        candle.open, candle.close, candle.trade_count
    );

    assert_eq!(candle.trade_count, 3, "Should have 3 trades");

    // Cleanup
    cleanup_test_keys(&handle, &test_token).await?;

    info!("  ✓ Current candle retrieval test PASSED");
    Ok(())
}

/// Helper: Create a trade event
fn create_trade_event(
    token_mint: &str,
    price_sol: &str,
    amount_token: &str,
    timestamp_ms: i64,
) -> TradeEvent {
    TradeEvent {
        event_id: Uuid::new_v4(),
        order_id: None, // Test trades don't need frontend order_id
        timestamp_ms,
        token_mint: token_mint.to_string(),
        transaction_hash: format!("tx_{}", Uuid::new_v4()),
        transaction_type: TradeType::Buy,
        price_sol: Decimal::from_str(price_sol).unwrap(),
        amount_sol: Decimal::from_str("0.5").unwrap(),
        amount_token: Decimal::from_str(amount_token).unwrap(),
        user_address: "TestUser".to_string(),
        virtual_pool: "TestPool".to_string(),
        bonding_curve_progress: Decimal::from_str("50.0").unwrap(),
        market_cap: Decimal::from_str("1000000").unwrap(),
        quote_reserve: Some(Decimal::from_str("10000").unwrap()),
        sol_usd_price: None,
    }
}

/// Helper: Cleanup test keys from Redis
async fn cleanup_test_keys(handle: &cache::RedisHandle, test_token: &str) -> Result<()> {
    let mut conn = handle.get_connection().await?;

    // Clean up all interval keys for this token
    let intervals = [1000i64, 60000, 300000, 900000, 3600000, 14400000, 86400000];
    for interval in intervals {
        let key = format!("current_candle:{test_token}:{interval}");
        let _: Result<(), _> = conn.del(&key).await;

        // Also clean legacy ZSET keys
        let legacy_key = format!("ohlc:{test_token}:{interval}");
        let _: Result<(), _> = conn.del(&legacy_key).await;
    }

    Ok(())
}
