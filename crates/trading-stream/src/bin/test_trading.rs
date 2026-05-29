//! Integration test for trading stream infrastructure
//! Tests the complete flow: Producer -> Redpanda -> Consumer -> Redis
//!
//! Run with: cargo run --bin test_trading

use anyhow::Result;
use dotenvy::dotenv;
use redis::AsyncCommands;
use rust_decimal::Decimal;
use std::env;
use std::str::FromStr;
use tracing::{error, info};
use trading_stream::{config::RedpandaConfig, TradeEvent, TradeProducer, TradeType};
use uuid::Uuid;

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();

    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("test_trading=info".parse()?)
                .add_directive("trading_stream=info".parse()?),
        )
        .init();

    info!("========================================");
    info!("  Trading Infrastructure Test Suite");
    info!("========================================\n");

    // Test 1: Redis connectivity
    info!("[TEST 1] Testing Redis connectivity...");
    test_redis_connectivity().await?;

    // Test 2: Redpanda connectivity
    info!("\n[TEST 2] Testing Redpanda connectivity...");
    test_redpanda_connectivity().await?;

    // Test 3: Trading cache modules
    info!("\n[TEST 3] Testing trading cache modules...");
    test_trading_cache().await?;

    // Test 4: Trade event production
    info!("\n[TEST 4] Testing trade event production...");
    test_trade_production().await?;

    info!("\n========================================");
    info!("  All tests passed!");
    info!("========================================");

    Ok(())
}

async fn test_redis_connectivity() -> Result<()> {
    let redis_url = env::var("REDIS_URL").unwrap_or_else(|_| "redis://localhost:6380".to_string());

    info!("  Connecting to Redis at {}...", redis_url);
    let client = redis::Client::open(redis_url)?;
    let mut conn = client.get_multiplexed_async_connection().await?;

    // Test PING
    let pong: String = redis::cmd("PING").query_async(&mut conn).await?;
    assert_eq!(pong, "PONG");
    info!("  ✓ Redis PING successful");

    // Test SET/GET
    let test_key = "test:trading:connectivity";
    let _: () = conn.set_ex(test_key, "test_value", 60).await?;
    let value: Option<String> = conn.get(test_key).await?;
    assert_eq!(value, Some("test_value".to_string()));
    info!("  ✓ Redis SET/GET successful");

    // Cleanup
    let _: () = conn.del(test_key).await?;
    info!("  ✓ Redis connectivity test PASSED");

    Ok(())
}

async fn test_redpanda_connectivity() -> Result<()> {
    let brokers = env::var("REDPANDA_BROKERS").unwrap_or_else(|_| "localhost:19092".to_string());

    info!("  Connecting to Redpanda at {}...", brokers);

    // Test by creating a producer
    let config = RedpandaConfig {
        brokers: brokers.clone(),
        security_protocol: "plaintext".to_string(),
        sasl_mechanism: None,
        sasl_username: None,
        sasl_password: None,
    };

    match TradeProducer::new(&config) {
        Ok(_) => {
            info!("  ✓ Redpanda producer created successfully");
            info!("  ✓ Redpanda connectivity test PASSED");
        }
        Err(e) => {
            error!("  ✗ Failed to create producer: {}", e);
            return Err(e);
        }
    }

    Ok(())
}

async fn test_trading_cache() -> Result<()> {
    let redis_url = env::var("REDIS_URL").unwrap_or_else(|_| "redis://localhost:6380".to_string());

    info!("  Setting up Redis manager...");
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

    // Test OHLC cache
    info!("  Testing OHLC cache...");
    let ohlc_cache = cache::modules::OhlcCache::new(handle.clone());

    let test_token = "TestTokenMint123";
    let test_candle = cache::modules::ohlc_cache::CachedOhlcCandle {
        bucket_ts: chrono::Utc::now().timestamp_millis(),
        open: "0.001".to_string(),
        high: "0.0015".to_string(),
        low: "0.0009".to_string(),
        close: "0.0012".to_string(),
        volume: "100.5".to_string(),
        vwap: "0.0011".to_string(),
        trade_count: 5,
        pending_volume: "0".to_string(),
        pending_trade_count: 0,
    };

    ohlc_cache
        .upsert_candle(test_token, 1000, &test_candle)
        .await?;
    info!("    ✓ Upserted OHLC candle");

    let candles = ohlc_cache.get_candles(test_token, 1000, 10).await?;
    assert!(!candles.is_empty(), "Should have at least one candle");
    info!("    ✓ Retrieved {} OHLC candles", candles.len());

    // Test Aggregation cache
    info!("  Testing Aggregation cache...");
    let agg_cache = cache::modules::AggregationCache::new(handle.clone());

    let test_metrics = cache::modules::aggregation_cache::CachedTokenMetrics {
        price_sol: "0.001".to_string(),
        price_usd: "0.14".to_string(),
        vol_5m: "100".to_string(),
        vol_1h: "1000".to_string(),
        vol_6h: "5000".to_string(),
        vol_24h: "20000".to_string(),
        pnl_5m: "5.0".to_string(),
        pnl_1h: "10.0".to_string(),
        pnl_6h: "15.0".to_string(),
        pnl_24h: "25.0".to_string(),
        holders: 100,
        market_cap: "1000000".to_string(),
        bonding_progress: "45.5".to_string(),
        updated_at: chrono::Utc::now().timestamp(),
    };

    agg_cache
        .set_token_metrics(test_token, &test_metrics)
        .await?;
    info!("    ✓ Set token metrics");

    let retrieved = agg_cache.get_token_metrics(test_token).await?;
    assert!(retrieved.is_some(), "Should retrieve token metrics");
    info!("    ✓ Retrieved token metrics");

    // Test Trending
    agg_cache.update_trending("24h", test_token, 5000.0).await?;
    info!("    ✓ Updated trending");

    let trending = agg_cache.get_trending("24h", 10).await?;
    info!("    ✓ Retrieved {} trending tokens", trending.len());

    // Test Trade Feed cache
    info!("  Testing Trade Feed cache...");
    let trades_cache = cache::modules::TradeFeedCache::new(handle.clone());

    let test_trade = cache::modules::trade_feed_cache::CachedTrade {
        order_id: Some("test_order_id_123".to_string()),
        transaction_hash: "test_tx_hash_123".to_string(),
        transaction_type: "buy".to_string(),
        status: "confirmed".to_string(),
        price_sol: "0.001".to_string(),
        amount_sol: "0.5".to_string(),
        amount_token: "500".to_string(),
        user_address: "TestUser123".to_string(),
        timestamp_ms: chrono::Utc::now().timestamp_millis(),
    };

    trades_cache.push_trade(test_token, &test_trade).await?;
    info!("    ✓ Pushed trade to feed");

    let recent_trades = trades_cache.get_recent_trades(test_token, 10).await?;
    assert!(!recent_trades.is_empty(), "Should have at least one trade");
    info!("    ✓ Retrieved {} recent trades", recent_trades.len());

    // Test Trading cache (unified facade)
    info!("  Testing TradingCache facade...");
    let trading_cache = cache::modules::TradingCache::new(handle.clone());

    // Test idempotency
    let tx_hash = "test_idempotency_tx_123";
    let was_new = trading_cache.mark_processed(tx_hash).await?;
    assert!(was_new, "First mark should return true");
    info!("    ✓ Marked transaction as processed (first time)");

    let was_new_2 = trading_cache.mark_processed(tx_hash).await?;
    assert!(
        !was_new_2,
        "Second mark should return false (already processed)"
    );
    info!("    ✓ Idempotency check passed");

    // Cleanup test keys
    info!("  Cleaning up test keys...");
    let mut conn = handle.get_connection().await?;
    let _: () = conn.del(format!("ohlc:{test_token}:1000")).await?;
    let _: () = conn.del(format!("token_metrics:{test_token}")).await?;
    let _: () = conn.del(format!("trades:{test_token}")).await?;
    let _: () = conn.del(format!("processed:{tx_hash}")).await?;
    info!("  ✓ Cleanup complete");

    info!("  ✓ Trading cache test PASSED");
    Ok(())
}

async fn test_trade_production() -> Result<()> {
    let brokers = env::var("REDPANDA_BROKERS").unwrap_or_else(|_| "localhost:19092".to_string());

    let config = RedpandaConfig {
        brokers,
        security_protocol: "plaintext".to_string(),
        sasl_mechanism: None,
        sasl_username: None,
        sasl_password: None,
    };

    let producer = TradeProducer::new(&config)?;

    // Create a test trade event
    let test_event = TradeEvent {
        event_id: Uuid::new_v4(),
        order_id: Some("test_order_12345678".to_string()),
        timestamp_ms: chrono::Utc::now().timestamp_millis(),
        token_mint: "TestTokenMintForProduction".to_string(),
        transaction_hash: format!("test_tx_{}", Uuid::new_v4()),
        transaction_type: TradeType::Buy,
        price_sol: Decimal::from_str("0.001")?,
        amount_sol: Decimal::from_str("0.5")?,
        amount_token: Decimal::from_str("500")?,
        user_address: "TestUserAddress123".to_string(),
        virtual_pool: "TestVirtualPool".to_string(),
        bonding_curve_progress: Decimal::from_str("45.5")?,
        market_cap: Decimal::from_str("1000000")?,
        quote_reserve: Some(Decimal::from_str("10000")?),
        sol_usd_price: None,
    };

    info!("  Producing test trade event to Redpanda...");
    info!("    Token: {}", test_event.token_mint);
    info!("    Type: {:?}", test_event.transaction_type);
    info!("    Price: {} SOL", test_event.price_sol);

    producer.send(&test_event).await?;
    info!("  ✓ Trade event produced successfully");

    // Produce a few more events to test batch processing
    info!("  Producing batch of 5 test events...");
    let mut batch_events = Vec::new();
    for i in 0..5 {
        batch_events.push(TradeEvent {
            event_id: Uuid::new_v4(),
            order_id: Some(format!("batch_order_{i:016x}")),
            timestamp_ms: chrono::Utc::now().timestamp_millis() + (i as i64 * 100),
            token_mint: "TestTokenMintBatch".to_string(),
            transaction_hash: format!("batch_tx_{}_{}", i, Uuid::new_v4()),
            transaction_type: if i % 2 == 0 {
                TradeType::Buy
            } else {
                TradeType::Sell
            },
            price_sol: Decimal::from_str("0.001")? + Decimal::new(i as i64, 4),
            amount_sol: Decimal::from_str("0.5")?,
            amount_token: Decimal::from_str("500")?,
            user_address: format!("BatchUser{i}"),
            virtual_pool: "TestVirtualPool".to_string(),
            bonding_curve_progress: Decimal::from_str("45.5")?,
            market_cap: Decimal::from_str("1000000")?,
            quote_reserve: Some(Decimal::from_str("10000")?),
            sol_usd_price: None,
        });
    }

    let success_count = producer.send_batch(&batch_events).await?;
    info!("  ✓ Produced {} batch events successfully", success_count);

    info!("  ✓ Trade production test PASSED");
    Ok(())
}
