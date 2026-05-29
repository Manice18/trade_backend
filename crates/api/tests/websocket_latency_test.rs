//! WebSocket Latency Performance Tests
//!
//! Measures the time from buy/sell API call to WebSocket event emission.
//!
//! ## Prerequisites
//!
//! - Local API server running at localhost:3000 with TRADING_REDIS_HOT_STORE=true
//! - DEV_AUTH_TOKEN=secret123 in environment
//! - Test user exists in database
//! - Redis and Postgres running
//! - Test token with existing pool (set TEST_TOKEN_MINT env var)
//!
//! ## Running Tests
//!
//! ```bash
//! TRADING_REDIS_HOT_STORE=true make dev  # Start server
//! TEST_TOKEN_MINT=<mint> cargo test -p api websocket_latency -- --ignored --nocapture
//! ```

mod common;

use anyhow::Result;
use common::{authenticate_user, TestClient};
use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant};
use tokio_tungstenite::{connect_async, tungstenite::Message as WsMessage};

/// OHLC WebSocket message from server
#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[allow(dead_code)]
enum OhlcWsMessage {
    OhlcCandlesSnapshot {
        pair: String,
        interval_ms: i64,
        candles: Vec<OhlcCandle>,
    },
    OhlcCandleUpdate {
        pair: String,
        interval_ms: i64,
        bucket_ts: i64,
        open: String,
        high: String,
        low: String,
        close: String,
        volume: String,
        vwap: String,
    },
    Ping,
    Pong,
    Error {
        message: String,
    },
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct OhlcCandle {
    bucket_ts: i64,
    open: String,
    high: String,
    low: String,
    close: String,
    volume: String,
    #[serde(default)]
    vwap: String,
}

/// Trade WebSocket message from server
#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[allow(dead_code)]
enum TradeWsMessage {
    TradesSnapshot {
        token_mint: String,
        trades: Vec<serde_json::Value>,
    },
    Trade {
        order_id: String,
        token_mint: String,
        side: String,
        status: String,
        amount_sol: String,
        amount_token: String,
        price: String,
        user_address: String,
        timestamp: i64,
        transaction_signature: Option<String>,
    },
    Ping,
    Pong,
    Error {
        message: String,
    },
}

/// Quote response from trading API
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct QuoteResponse {
    input_amount: String,
    output_amount: String,
    price: String,
    price_impact_bps: u32,
    minimum_output: String,
    valid_until: i64,
}

/// Buy request for trading API
#[derive(Debug, Serialize)]
struct BuyRequest {
    token_mint: String,
    amount_sol: String,
    minimum_tokens_out: String,
}

/// Trade response from trading API
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct TradeResponse {
    signature: String,
    amount_received: String,
    amount_spent: String,
    price: String,
    price_impact_bps: u32,
    status: String,
    token_mint: String,
    side: String,
}

/// Get test configuration from environment
fn get_test_config() -> (String, String, String) {
    let username = std::env::var("TEST_USERNAME").unwrap_or_else(|_| "test_user".to_string());
    let token_mint =
        std::env::var("TEST_TOKEN_MINT").expect("TEST_TOKEN_MINT environment variable required");
    let buy_amount = std::env::var("TEST_BUY_AMOUNT_SOL").unwrap_or_else(|_| "0.001".to_string());
    (username, token_mint, buy_amount)
}

/// Test: WebSocket connection latency (connect + snapshot)
#[tokio::test]
#[ignore = "Requires local server with TRADING_REDIS_HOT_STORE=true"]
async fn test_websocket_connection_latency() -> Result<()> {
    let (_, token_mint, _) = get_test_config();

    println!("\n=== WebSocket Connection Latency Test ===");
    println!("Token Mint: {token_mint}");

    // Measure OHLC WebSocket connection time
    println!("\n--- OHLC WebSocket ---");
    let ohlc_url =
        format!("ws://localhost:3000/ws/ohlc?pair={token_mint}&interval_ms=1000&limit=100");

    let start = Instant::now();
    let (ws_stream, _) = connect_async(&ohlc_url).await?;
    let connect_time = start.elapsed();
    println!("Connection time: {connect_time:?}");

    let (mut write, mut read) = ws_stream.split();

    // Wait for snapshot
    let snapshot_start = Instant::now();
    let mut snapshot_received = false;
    let mut candle_count = 0;

    let timeout = Duration::from_secs(10);
    let _ = tokio::time::timeout(timeout, async {
        while let Some(msg) = read.next().await {
            if let Ok(WsMessage::Text(text)) = msg {
                if let Ok(parsed) = serde_json::from_str::<OhlcWsMessage>(&text) {
                    match parsed {
                        OhlcWsMessage::OhlcCandlesSnapshot { candles, .. } => {
                            snapshot_received = true;
                            candle_count = candles.len();
                            break;
                        }
                        OhlcWsMessage::Error { message } => {
                            println!("Error: {message}");
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }
    })
    .await;

    let snapshot_time = snapshot_start.elapsed();
    let total_time = start.elapsed();

    println!("Snapshot received: {snapshot_received}");
    println!("Candle count: {candle_count}");
    println!("Snapshot latency: {snapshot_time:?}");
    println!("Total time (connect + snapshot): {total_time:?}");

    let _ = write.send(WsMessage::Close(None)).await;

    // Measure Trade WebSocket connection time
    println!("\n--- Trade WebSocket ---");
    let trade_url = format!("ws://localhost:3000/ws/trades?token_mint={token_mint}&limit=50");

    let start = Instant::now();
    let (ws_stream, _) = connect_async(&trade_url).await?;
    let connect_time = start.elapsed();
    println!("Connection time: {connect_time:?}");

    let (mut write, mut read) = ws_stream.split();

    // Wait for snapshot
    let snapshot_start = Instant::now();
    let mut snapshot_received = false;
    let mut trade_count = 0;

    let _ = tokio::time::timeout(timeout, async {
        while let Some(msg) = read.next().await {
            if let Ok(WsMessage::Text(text)) = msg {
                if let Ok(parsed) = serde_json::from_str::<TradeWsMessage>(&text) {
                    match parsed {
                        TradeWsMessage::TradesSnapshot { trades, .. } => {
                            snapshot_received = true;
                            trade_count = trades.len();
                            break;
                        }
                        TradeWsMessage::Error { message } => {
                            println!("Error: {message}");
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }
    })
    .await;

    let snapshot_time = snapshot_start.elapsed();
    let total_time = start.elapsed();

    println!("Snapshot received: {snapshot_received}");
    println!("Trade count: {trade_count}");
    println!("Snapshot latency: {snapshot_time:?}");
    println!("Total time (connect + snapshot): {total_time:?}");

    let _ = write.send(WsMessage::Close(None)).await;

    // Measure Unified WebSocket connection time
    println!("\n--- Unified WebSocket (/ws/v1) ---");
    let unified_url = "ws://localhost:3000/ws/v1";

    let start = Instant::now();
    let (ws_stream, _) = connect_async(unified_url).await?;
    let connect_time = start.elapsed();
    println!("Connection time: {connect_time:?}");

    let (mut write, mut read) = ws_stream.split();

    // Subscribe to OHLC channel
    let channel = format!("ohlc:{token_mint}:1000");
    let subscribe_msg = serde_json::json!({
        "method": "subscribe",
        "channels": [channel],
        "id": 1
    });

    let subscribe_start = Instant::now();
    write
        .send(WsMessage::Text(subscribe_msg.to_string()))
        .await?;

    // Wait for subscription + snapshot
    let mut subscribed = false;
    let mut snapshot_received = false;

    let _ = tokio::time::timeout(timeout, async {
        while let Some(msg) = read.next().await {
            if let Ok(WsMessage::Text(text)) = msg {
                if text.contains("\"type\":\"subscribed\"") {
                    subscribed = true;
                } else if text.contains("\"type\":\"ohlc_snapshot\"") {
                    snapshot_received = true;
                    break;
                } else if text.contains("\"type\":\"error\"") {
                    println!("Error: {text}");
                    break;
                }
            }
        }
    })
    .await;

    let subscribe_time = subscribe_start.elapsed();
    let total_time = start.elapsed();

    println!("Subscribed: {subscribed}");
    println!("Snapshot received: {snapshot_received}");
    println!("Subscribe + snapshot latency: {subscribe_time:?}");
    println!("Total time: {total_time:?}");

    let _ = write.send(WsMessage::Close(None)).await;

    println!("\n=== Connection Latency Test Completed ===");
    Ok(())
}

/// Test: Buy API to WebSocket event latency
///
/// Measures the time from when a buy trade is submitted until the
/// WebSocket receives the corresponding update.
#[tokio::test]
#[ignore = "Requires local server, test user with SOL, and TEST_TOKEN_MINT"]
async fn test_buy_to_websocket_latency() -> Result<()> {
    let (username, token_mint, buy_amount) = get_test_config();

    println!("\n=== Buy API to WebSocket Latency Test ===");
    println!("Username: {username}");
    println!("Token Mint: {token_mint}");
    println!("Buy Amount: {buy_amount} SOL");

    // Step 1: Authenticate
    println!("\n--- Step 1: Authenticating ---");
    let (jwt_token, user_id) = authenticate_user(&username).await?;
    println!("Authenticated as user: {user_id}");

    let client = TestClient::new().with_auth(jwt_token);

    // Step 2: Connect to OHLC WebSocket first
    println!("\n--- Step 2: Connecting to OHLC WebSocket ---");
    let ohlc_url =
        format!("ws://localhost:3000/ws/ohlc?pair={token_mint}&interval_ms=1000&limit=10");

    let (ohlc_ws, _) = connect_async(&ohlc_url).await?;
    let (mut ohlc_write, mut ohlc_read) = ohlc_ws.split();
    println!("✓ OHLC WebSocket connected");

    // Wait for initial snapshot
    let mut initial_snapshot_received = false;
    let timeout = Duration::from_secs(5);
    let _ = tokio::time::timeout(timeout, async {
        while let Some(msg) = ohlc_read.next().await {
            if let Ok(WsMessage::Text(text)) = msg {
                if text.contains("ohlc_candles_snapshot") || text.contains("OhlcCandlesSnapshot") {
                    initial_snapshot_received = true;
                    break;
                } else if text.contains("error") {
                    println!("WebSocket error: {text}");
                    break;
                }
            }
        }
    })
    .await;

    if !initial_snapshot_received {
        println!("⚠ No initial snapshot received (cache may be empty)");
    } else {
        println!("✓ Initial snapshot received");
    }

    // Step 3: Connect to Trade WebSocket
    println!("\n--- Step 3: Connecting to Trade WebSocket ---");
    let trade_url = format!("ws://localhost:3000/ws/trades?token_mint={token_mint}&limit=10");

    let (trade_ws, _) = connect_async(&trade_url).await?;
    let (mut trade_write, mut trade_read) = trade_ws.split();
    println!("✓ Trade WebSocket connected");

    // Wait for initial snapshot
    let mut trade_snapshot_received = false;
    let _ = tokio::time::timeout(timeout, async {
        while let Some(msg) = trade_read.next().await {
            if let Ok(WsMessage::Text(text)) = msg {
                if text.contains("trades_snapshot") || text.contains("TradesSnapshot") {
                    trade_snapshot_received = true;
                    break;
                } else if text.contains("error") {
                    println!("WebSocket error: {text}");
                    break;
                }
            }
        }
    })
    .await;

    if !trade_snapshot_received {
        println!("⚠ No trade snapshot received");
    } else {
        println!("✓ Trade snapshot received");
    }

    // Step 4: Get quote
    println!("\n--- Step 4: Getting buy quote ---");
    let quote_url = format!(
        "/api/v1/trade/quote?token_mint={}&side=buy&amount={}",
        token_mint,
        (buy_amount.parse::<f64>().unwrap_or(0.001) * 1_000_000_000.0) as u64
    );

    let quote_response = client.get(&quote_url).await?;
    if !quote_response.status().is_success() {
        let text = quote_response.text().await.unwrap_or_default();
        println!("Quote failed: {text}");
        println!("\n⚠ Cannot test latency without trading service configured");

        // Clean up
        let _ = ohlc_write.send(WsMessage::Close(None)).await;
        let _ = trade_write.send(WsMessage::Close(None)).await;

        return Ok(());
    }

    let quote: QuoteResponse = quote_response.json().await?;
    println!(
        "Quote: {} SOL -> {} tokens at price {}",
        quote.input_amount, quote.output_amount, quote.price
    );

    // Step 5: Execute buy and measure latency
    println!("\n--- Step 5: Executing buy and measuring latency ---");

    // Apply 5% slippage
    let output: f64 = quote.minimum_output.parse().unwrap_or(0.0);
    let min_out = (output * 0.95) as u64;

    let buy_request = BuyRequest {
        token_mint: token_mint.clone(),
        amount_sol: ((buy_amount.parse::<f64>().unwrap_or(0.001) * 1_000_000_000.0) as u64)
            .to_string(),
        minimum_tokens_out: min_out.to_string(),
    };

    // Start timing
    let buy_start = Instant::now();

    // Execute buy
    let buy_response = client.post("/api/v1/trade/buy", &buy_request).await?;
    let api_latency = buy_start.elapsed();

    if !buy_response.status().is_success() {
        let text = buy_response.text().await.unwrap_or_default();
        println!("Buy failed: {text}");

        // Clean up
        let _ = ohlc_write.send(WsMessage::Close(None)).await;
        let _ = trade_write.send(WsMessage::Close(None)).await;

        return Ok(());
    }

    let trade: TradeResponse = buy_response.json().await?;
    println!("✓ Buy executed");
    println!("  Transaction: {}", trade.signature);
    println!("  API latency: {api_latency:?}");

    // Step 6: Wait for WebSocket events
    println!("\n--- Step 6: Waiting for WebSocket events ---");

    let wait_timeout = Duration::from_secs(30);

    // Spawn task to listen for OHLC updates
    let ohlc_start = buy_start;
    let ohlc_task = tokio::spawn(async move {
        let result = tokio::time::timeout(wait_timeout, async {
            while let Some(msg) = ohlc_read.next().await {
                if let Ok(WsMessage::Text(text)) = msg {
                    if text.contains("ohlc_candle_update") || text.contains("OhlcCandleUpdate") {
                        return Some(ohlc_start.elapsed());
                    }
                }
            }
            None
        })
        .await;
        result.unwrap_or(None)
    });

    // Spawn task to listen for Trade updates
    let trade_start = buy_start;
    let trade_task = tokio::spawn(async move {
        let result = tokio::time::timeout(wait_timeout, async {
            while let Some(msg) = trade_read.next().await {
                if let Ok(WsMessage::Text(text)) = msg {
                    if text.contains("\"type\":\"trade\"") {
                        return Some(trade_start.elapsed());
                    }
                }
            }
            None
        })
        .await;
        result.unwrap_or(None)
    });

    // Wait for both tasks
    let ohlc_event_time = ohlc_task.await.unwrap_or(None);
    let trade_event_time = trade_task.await.unwrap_or(None);

    // Step 7: Report results
    println!("\n=== Latency Results ===");
    println!("API Response Latency:      {api_latency:?}");

    if let Some(ohlc_time) = ohlc_event_time {
        println!("OHLC WebSocket Latency:    {ohlc_time:?}");
        println!("  (from buy API call to OHLC update received)");
    } else {
        println!("OHLC WebSocket Latency:    ⚠ No update received within {wait_timeout:?}",);
    }

    if let Some(trade_time) = trade_event_time {
        println!("Trade WebSocket Latency:   {trade_time:?}");
        println!("  (from buy API call to trade event received)");
    } else {
        println!("Trade WebSocket Latency:   ⚠ No update received within {wait_timeout:?}",);
    }

    // Clean up
    let _ = ohlc_write.send(WsMessage::Close(None)).await;
    let _ = trade_write.send(WsMessage::Close(None)).await;

    println!("\n=== Buy to WebSocket Latency Test Completed ===");
    Ok(())
}

/// Test: WebSocket update throughput
///
/// Connects to WebSocket and measures how many updates are received per second
#[tokio::test]
#[ignore = "Requires local server with TRADING_REDIS_HOT_STORE=true and active trading"]
async fn test_websocket_throughput() -> Result<()> {
    let (_, token_mint, _) = get_test_config();

    println!("\n=== WebSocket Throughput Test ===");
    println!("Token Mint: {token_mint}");
    println!("Monitoring for 60 seconds...");

    // Connect to OHLC WebSocket
    let ohlc_url =
        format!("ws://localhost:3000/ws/ohlc?pair={token_mint}&interval_ms=1000&limit=10");

    let (ws_stream, _) = connect_async(&ohlc_url).await?;
    let (mut write, mut read) = ws_stream.split();

    let mut message_count = 0;
    let mut update_count = 0;
    let start = Instant::now();
    let duration = Duration::from_secs(60);

    while start.elapsed() < duration {
        let timeout = Duration::from_secs(5);
        match tokio::time::timeout(timeout, read.next()).await {
            Ok(Some(Ok(WsMessage::Text(text)))) => {
                message_count += 1;
                if text.contains("ohlc_candle_update") || text.contains("OhlcCandleUpdate") {
                    update_count += 1;
                }
            }
            Ok(Some(Ok(WsMessage::Ping(_)))) => {
                let _ = write.send(WsMessage::Pong(vec![])).await;
            }
            Ok(Some(Err(e))) => {
                println!("WebSocket error: {e}");
                break;
            }
            Ok(None) => {
                println!("WebSocket closed");
                break;
            }
            Err(_) => {
                // Timeout - continue
            }
            _ => {}
        }
    }

    let elapsed = start.elapsed();
    let _ = write.send(WsMessage::Close(None)).await;

    println!("\n=== Throughput Results ===");
    println!("Duration: {elapsed:?}");
    println!("Total messages: {message_count}");
    println!("Update messages: {update_count}");
    println!(
        "Messages/second: {:.2}",
        message_count as f64 / elapsed.as_secs_f64()
    );
    println!(
        "Updates/second: {:.2}",
        update_count as f64 / elapsed.as_secs_f64()
    );

    println!("\n=== Throughput Test Completed ===");
    Ok(())
}
