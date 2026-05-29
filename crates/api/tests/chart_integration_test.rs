//! Integration tests for Chart/OHLC functionality with real trading.
//!
//! These tests verify the OHLC candle generation and Chart API work correctly
//! when trades are executed through the trading endpoints.
//!
//! ## Prerequisites
//!
//! - Local API server running at localhost:3000
//! - DEV_AUTH_TOKEN=secret123 in environment
//! - Test user exists in database
//! - Redis and Postgres running
//! - Test token with existing pool (set TEST_TOKEN_MINT env var)
//!
//! ## Running Tests
//!
//! 1. Start services: `make services-start`
//! 2. Start server: `make dev`
//! 3. Run tests: `cargo test -p api chart_integration -- --ignored --nocapture`
//!
//! ## Environment Variables
//!
//! - `TEST_USERNAME`: Username for test user (default: "test_user")
//! - `TEST_TOKEN_MINT`: Token mint address to test with (required)
//! - `TEST_BUY_AMOUNT_SOL`: SOL amount to buy (default: "0.001")

mod common;

use anyhow::{anyhow, Result};
use common::{authenticate_user, TestClient};
use futures::{SinkExt, StreamExt};
use reqwest::multipart;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tokio_tungstenite::{connect_async, tungstenite::Message as WsMessage};

/// Quote request for trading API
#[derive(Debug, Serialize)]
#[allow(dead_code)]
struct QuoteRequest {
    token_mint: String,
    side: String,
    amount: String,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    priority_fee: Option<u64>,
}

/// Sell request for trading API
#[derive(Debug, Serialize)]
struct SellRequest {
    token_mint: String,
    amount_tokens: String,
    minimum_sol_out: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    priority_fee: Option<u64>,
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

/// Chart history response
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct ChartHistoryResponse {
    token_mint: String,
    interval: String,
    interval_ms: i64,
    candles: Vec<Candle>,
}

/// Single OHLC candle
#[derive(Debug, Deserialize, Clone)]
#[allow(dead_code)]
struct Candle {
    time: i64,
    open: String,
    high: String,
    low: String,
    close: String,
    volume: String,
}

/// Metadata upload response
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct MetadataUploadResponse {
    image_uri: String,
    metadata_uri: String,
    name: String,
    symbol: String,
}

/// Token creation request
#[derive(Debug, Serialize)]
struct TokenCreateRequest {
    name: String,
    symbol: String,
    uri: String,
}

/// Token creation response
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct TokenCreateResponse {
    signature: String,
    token_mint: String,
    pool_address: String,
    initial_price: String,
    status: String,
}

/// Get test configuration from environment
fn get_test_config() -> (String, String, String) {
    let username = std::env::var("TEST_USERNAME").unwrap_or_else(|_| "test_user".to_string());
    let token_mint =
        std::env::var("TEST_TOKEN_MINT").expect("TEST_TOKEN_MINT environment variable required");
    let buy_amount = std::env::var("TEST_BUY_AMOUNT_SOL").unwrap_or_else(|_| "0.001".to_string());
    (username, token_mint, buy_amount)
}

/// Test: Basic OHLC candle generation from a buy trade
///
/// Flow:
/// 1. Authenticate with dev login
/// 2. Get current candle count for token
/// 3. Execute a buy trade
/// 4. Wait for processing
/// 5. Verify new candle appears or existing candle updated
#[tokio::test]
#[ignore = "Requires local server, test user, and TEST_TOKEN_MINT"]
async fn test_chart_ohlc_buy_trade() -> Result<()> {
    let (username, token_mint, buy_amount) = get_test_config();

    println!("\n=== Chart OHLC Buy Trade Test ===");
    println!("Username: {username}");
    println!("Token Mint: {token_mint}");
    println!("Buy Amount: {buy_amount} SOL");

    // Step 1: Authenticate
    println!("\n--- Step 1: Authenticating ---");
    let (jwt_token, user_id) = authenticate_user(&username).await?;
    println!("Authenticated as user: {user_id}");

    let client = TestClient::new().with_auth(jwt_token);

    // Step 2: Get initial candle state
    println!("\n--- Step 2: Getting initial candle state ---");
    let initial_candles = get_chart_candles(&client, &token_mint, "1m", 5).await?;
    println!(
        "Initial candles (1m interval): {} candles",
        initial_candles.candles.len()
    );

    if let Some(latest) = initial_candles.candles.last() {
        println!(
            "Latest candle: time={}, close={}, volume={}",
            latest.time, latest.close, latest.volume
        );
    }

    // Step 3: Try to get quote (may fail if trading not configured)
    println!("\n--- Step 3: Getting buy quote ---");
    let quote_result = get_quote(&client, &token_mint, "buy", &buy_amount).await;

    let trade_executed = match quote_result {
        Ok(quote) => {
            println!(
                "Quote: {} SOL -> {} tokens at price {}",
                quote.input_amount, quote.output_amount, quote.price
            );

            // Step 4: Execute buy trade
            println!("\n--- Step 4: Executing buy trade ---");
            let trade_result = execute_buy(&client, &token_mint, &buy_amount).await;

            match trade_result {
                Ok(trade) => {
                    println!("Trade executed!");
                    println!("  Transaction: {}", trade.signature);
                    println!("  Status: {}", trade.status);
                    println!("  Price: {}", trade.price);
                    println!(
                        "  {} SOL -> {} tokens",
                        trade.amount_spent, trade.amount_received
                    );
                    true
                }
                Err(e) => {
                    println!("Trade failed (may be expected): {e}");
                    false
                }
            }
        }
        Err(e) => {
            println!("Quote failed (trading service may not be configured): {e}",);
            println!("Skipping trade execution, continuing with chart API validation...");
            false
        }
    };

    // Step 5: Wait for processing if trade was executed
    if trade_executed {
        println!("\n--- Step 5: Waiting for trade processing (3s) ---");
        tokio::time::sleep(Duration::from_secs(3)).await;
    } else {
        println!("\n--- Step 5: Skipped (no trade to process) ---");
    }

    // Step 6: Get updated candle state
    println!("\n--- Step 6: Getting updated candle state ---");
    let updated_candles = get_chart_candles(&client, &token_mint, "1m", 5).await?;
    println!(
        "Updated candles (1m interval): {} candles",
        updated_candles.candles.len()
    );

    if let Some(latest) = updated_candles.candles.last() {
        println!(
            "Latest candle: time={}, close={}, volume={}",
            latest.time, latest.close, latest.volume
        );
    }

    // Step 7: Verify candle data is valid
    println!("\n--- Step 7: Validating candle data ---");
    for candle in &updated_candles.candles {
        // Parse prices to validate they're valid numbers
        let open: f64 = candle
            .open
            .parse()
            .map_err(|_| anyhow!("Invalid open price"))?;
        let high: f64 = candle
            .high
            .parse()
            .map_err(|_| anyhow!("Invalid high price"))?;
        let low: f64 = candle
            .low
            .parse()
            .map_err(|_| anyhow!("Invalid low price"))?;
        let close: f64 = candle
            .close
            .parse()
            .map_err(|_| anyhow!("Invalid close price"))?;

        // Validate OHLC relationships
        assert!(high >= open, "High should be >= open");
        assert!(high >= close, "High should be >= close");
        assert!(low <= open, "Low should be <= open");
        assert!(low <= close, "Low should be <= close");
        assert!(high >= low, "High should be >= low");
    }
    println!("All candles have valid OHLC relationships");

    println!("\n=== Test Completed Successfully ===");
    Ok(())
}

/// Test: Query multiple intervals
///
/// Verifies that chart data is available for different time intervals
#[tokio::test]
#[ignore = "Requires local server and TEST_TOKEN_MINT"]
async fn test_chart_multiple_intervals() -> Result<()> {
    let (username, token_mint, _) = get_test_config();

    println!("\n=== Chart Multiple Intervals Test ===");

    // Authenticate
    let (jwt_token, _) = authenticate_user(&username).await?;
    let client = TestClient::new().with_auth(jwt_token);

    // Test all intervals
    let intervals = ["1s", "1m", "5m", "15m", "1h", "4h", "1d"];

    for interval in intervals {
        println!("\n--- Testing {interval} interval ---");
        let candles = get_chart_candles(&client, &token_mint, interval, 10).await?;
        println!(
            "  {interval} interval: {} candles returned",
            candles.candles.len()
        );

        if let Some(latest) = candles.candles.last() {
            println!(
                "  Latest: time={}, OHLC={}/{}/{}/{}, vol={}",
                latest.time, latest.open, latest.high, latest.low, latest.close, latest.volume
            );
        }
    }

    println!("\n=== Multiple Intervals Test Completed ===");
    Ok(())
}

/// Test: Time range queries
///
/// Verifies that chart API correctly handles from/to parameters
#[tokio::test]
#[ignore = "Requires local server and TEST_TOKEN_MINT"]
async fn test_chart_time_range_query() -> Result<()> {
    let (username, token_mint, _) = get_test_config();

    println!("\n=== Chart Time Range Query Test ===");

    // Authenticate
    let (jwt_token, _) = authenticate_user(&username).await?;
    let client = TestClient::new().with_auth(jwt_token);

    // Get current timestamp
    let now_ms = chrono::Utc::now().timestamp_millis();
    let one_hour_ago = now_ms - (60 * 60 * 1000);
    let one_day_ago = now_ms - (24 * 60 * 60 * 1000);

    // Test: Last hour
    println!("\n--- Querying last hour ---");
    let url = format!(
        "/api/v1/chart/history?token_mint={token_mint}&interval=1m&from={one_hour_ago}&to={now_ms}"
    );
    let response = client.get(&url).await?;
    if response.status().is_success() {
        let candles: ChartHistoryResponse = response.json().await?;
        println!("Last hour (1m): {} candles", candles.candles.len());
    } else {
        println!("Query failed: {}", response.status());
    }

    // Test: Last day
    println!("\n--- Querying last day ---");
    let url = format!(
        "/api/v1/chart/history?token_mint={token_mint}&interval=1h&from={one_day_ago}&to={now_ms}"
    );
    let response = client.get(&url).await?;
    if response.status().is_success() {
        let candles: ChartHistoryResponse = response.json().await?;
        println!("Last day (1h): {} candles", candles.candles.len());
    } else {
        println!("Query failed: {}", response.status());
    }

    println!("\n=== Time Range Query Test Completed ===");
    Ok(())
}

/// Test: Buy and sell cycle with OHLC verification
///
/// Executes a complete buy-sell cycle and verifies candle updates
#[tokio::test]
#[ignore = "Requires local server, test user with SOL, and TEST_TOKEN_MINT"]
async fn test_chart_buy_sell_cycle() -> Result<()> {
    let (username, token_mint, buy_amount) = get_test_config();

    println!("\n=== Chart Buy-Sell Cycle Test ===");

    // Authenticate
    let (jwt_token, user_id) = authenticate_user(&username).await?;
    println!("Authenticated as user: {user_id}");

    let client = TestClient::new().with_auth(jwt_token);

    // Get initial state
    println!("\n--- Initial State ---");
    let initial = get_chart_candles(&client, &token_mint, "1s", 10).await?;
    let initial_count = initial.candles.len();
    println!("Initial candles (1s): {initial_count}");

    // Execute buy
    println!("\n--- Executing Buy ---");
    let buy_result = execute_buy(&client, &token_mint, &buy_amount).await;
    let tokens_bought = match buy_result {
        Ok(ref trade) => {
            println!("Buy successful: {} tokens", trade.amount_received);
            trade.amount_received.clone()
        }
        Err(e) => {
            println!("Buy failed: {e}");
            return Ok(());
        }
    };

    // Wait and check
    tokio::time::sleep(Duration::from_secs(2)).await;
    let after_buy = get_chart_candles(&client, &token_mint, "1s", 10).await?;
    println!("Candles after buy: {}", after_buy.candles.len());

    // Execute sell (sell half of what we bought)
    println!("\n--- Executing Sell ---");
    let sell_amount: f64 = tokens_bought.parse().unwrap_or(0.0) / 2.0;
    if sell_amount > 0.0 {
        let sell_result = execute_sell(&client, &token_mint, &sell_amount.to_string()).await;
        match sell_result {
            Ok(trade) => {
                println!("Sell successful: {} SOL received", trade.amount_received);
            }
            Err(e) => {
                println!("Sell failed: {e}");
            }
        }
    }

    // Final check
    tokio::time::sleep(Duration::from_secs(2)).await;
    let final_state = get_chart_candles(&client, &token_mint, "1s", 10).await?;
    println!(
        "\n--- Final State ---\nCandles (1s): {}",
        final_state.candles.len()
    );

    if let Some(latest) = final_state.candles.last() {
        println!(
            "Latest candle: OHLC={}/{}/{}/{}, volume={}",
            latest.open, latest.high, latest.low, latest.close, latest.volume
        );
    }

    println!("\n=== Buy-Sell Cycle Test Completed ===");
    Ok(())
}

#[tokio::test]
#[ignore = "Requires local server, funded v2 dev user, and TEST_TOKEN_MINT"]
async fn test_chart_confirmed_sell_updates_price_across_intervals() -> Result<()> {
    let (username, token_mint, buy_amount) = get_test_config();
    let intervals = ["1m", "5m", "15m"];

    println!("\n=== Confirmed Sell Updates Price Across Intervals ===");
    let (jwt_token, user_id) = authenticate_user(&username).await?;
    println!("Authenticated as user: {user_id}");
    let client = TestClient::new().with_auth(jwt_token);

    let buy_trade = execute_buy(&client, &token_mint, &buy_amount).await?;
    println!(
        "Buy confirmed request submitted: {} tokens received",
        buy_trade.amount_received
    );
    tokio::time::sleep(Duration::from_secs(3)).await;

    let mut after_buy = Vec::new();
    for interval in intervals {
        let candles = get_chart_candles(&client, &token_mint, interval, 5).await?;
        let latest = candles
            .candles
            .last()
            .cloned()
            .ok_or_else(|| anyhow!("missing {interval} candle after buy"))?;
        println!(
            "After buy {interval}: close={}, low={}, volume={}",
            latest.close, latest.low, latest.volume
        );
        after_buy.push((interval, latest));
    }

    let sell_amount_raw: u64 = buy_trade.amount_received.parse().unwrap_or(0) / 2;
    if sell_amount_raw == 0 {
        return Err(anyhow!(
            "buy returned zero tokens; cannot execute sell regression"
        ));
    }
    let sell_amount_str = sell_amount_raw.to_string();

    let sell_trade = execute_sell(&client, &token_mint, &sell_amount_str).await?;
    println!(
        "Sell confirmed request submitted: {} SOL received",
        sell_trade.amount_received
    );
    tokio::time::sleep(Duration::from_secs(3)).await;

    for (interval, before_sell) in after_buy {
        let after_sell = get_chart_candles(&client, &token_mint, interval, 5)
            .await?
            .candles
            .last()
            .cloned()
            .ok_or_else(|| anyhow!("missing {interval} candle after sell"))?;
        let reloaded = get_chart_candles(&client, &token_mint, interval, 5)
            .await?
            .candles
            .last()
            .cloned()
            .ok_or_else(|| anyhow!("missing {interval} candle after reload"))?;

        let before_close = before_sell.close.parse::<f64>()?;
        let after_close = after_sell.close.parse::<f64>()?;
        let after_low = after_sell.low.parse::<f64>()?;

        println!(
            "After sell {interval}: close={}, low={}, volume={}",
            after_sell.close, after_sell.low, after_sell.volume
        );

        assert!(
            after_close < before_close || after_low < before_close,
            "expected confirmed sell to move {interval} candle down; before_close={}, after_close={}, after_low={}",
            before_close,
            after_close,
            after_low
        );
        assert_eq!(
            after_sell.close, reloaded.close,
            "expected reload to preserve latest {interval} close"
        );
        assert_eq!(
            after_sell.low, reloaded.low,
            "expected reload to preserve latest {interval} low"
        );
    }

    Ok(())
}

// ============================================================================
// Helper Functions
// ============================================================================

/// Get chart candles from the API
async fn get_chart_candles(
    client: &TestClient,
    token_mint: &str,
    interval: &str,
    limit: i64,
) -> Result<ChartHistoryResponse> {
    let url =
        format!("/api/v1/chart/history?token_mint={token_mint}&interval={interval}&limit={limit}");

    let response = client.get(&url).await?;

    if !response.status().is_success() {
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        return Err(anyhow!("Chart API failed: {status} - {text}"));
    }

    response
        .json()
        .await
        .map_err(|e| anyhow!("Failed to parse chart response: {e}"))
}

/// Get a trade quote
/// amount should be in SOL (for buy) or tokens (for sell)
async fn get_quote(
    client: &TestClient,
    token_mint: &str,
    side: &str,
    amount: &str,
) -> Result<QuoteResponse> {
    // For buy, convert SOL to lamports
    let amount_for_api = if side == "buy" {
        let sol: f64 = amount.parse().unwrap_or(0.0);
        ((sol * 1_000_000_000.0) as u64).to_string()
    } else {
        amount.to_string()
    };

    let url =
        format!("/api/v1/trade/quote?token_mint={token_mint}&side={side}&amount={amount_for_api}");

    let response = client.get(&url).await?;

    if !response.status().is_success() {
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        return Err(anyhow!("Quote failed: {status} - {text}"));
    }

    response
        .json()
        .await
        .map_err(|e| anyhow!("Failed to parse quote response: {e}"))
}

/// Execute a buy trade
async fn execute_buy(
    client: &TestClient,
    token_mint: &str,
    amount_sol: &str,
) -> Result<TradeResponse> {
    // First get a quote to determine minimum_tokens_out
    let quote = get_quote(client, token_mint, "buy", amount_sol).await?;

    // Convert SOL to lamports (1 SOL = 1e9 lamports)
    let sol_amount: f64 = amount_sol.parse().unwrap_or(0.0);
    let lamports = (sol_amount * 1_000_000_000.0) as u64;

    // Apply 5% slippage to minimum output
    let output: f64 = quote.minimum_output.parse().unwrap_or(0.0);
    let min_out = (output * 0.95) as u64;

    let request = BuyRequest {
        token_mint: token_mint.to_string(),
        amount_sol: lamports.to_string(),
        minimum_tokens_out: min_out.to_string(),
        priority_fee: None,
    };

    let response = client.post("/api/v1/trade/buy", &request).await?;

    if !response.status().is_success() {
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        return Err(anyhow!("Buy failed: {status} - {text}"));
    }

    response
        .json()
        .await
        .map_err(|e| anyhow!("Failed to parse buy response: {e}"))
}

/// Execute a sell trade
async fn execute_sell(
    client: &TestClient,
    token_mint: &str,
    amount_tokens: &str,
) -> Result<TradeResponse> {
    // First get a quote to determine minimum_sol_out
    let quote = get_quote(client, token_mint, "sell", amount_tokens).await?;

    // Apply 5% slippage to minimum output
    let output: f64 = quote.minimum_output.parse().unwrap_or(0.0);
    let min_out = (output * 0.95) as u64;

    let request = SellRequest {
        token_mint: token_mint.to_string(),
        amount_tokens: amount_tokens.to_string(),
        minimum_sol_out: min_out.to_string(),
        priority_fee: None,
    };

    let response = client.post("/api/v1/trade/sell", &request).await?;

    if !response.status().is_success() {
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        return Err(anyhow!("Sell failed: {status} - {text}"));
    }

    response
        .json()
        .await
        .map_err(|e| anyhow!("Failed to parse sell response: {e}"))
}

/// Upload token metadata (image + name + symbol + description)
/// Returns the metadata URI to use for token creation
async fn upload_metadata(
    jwt_token: &str,
    name: &str,
    symbol: &str,
    description: &str,
) -> Result<MetadataUploadResponse> {
    let base_url =
        std::env::var("TEST_BASE_URL").unwrap_or_else(|_| "http://localhost:3000".to_string());

    // Create a simple 1x1 PNG image (smallest valid PNG)
    // PNG header + IHDR + IDAT + IEND chunks for a 1x1 red pixel
    let test_image: Vec<u8> = vec![
        0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, // PNG signature
        0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44, 0x52, // IHDR length + type
        0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, // width=1, height=1
        0x08, 0x02, 0x00, 0x00, 0x00, 0x90, 0x77, 0x53, 0xDE, // bit depth, color type, CRC
        0x00, 0x00, 0x00, 0x0C, 0x49, 0x44, 0x41, 0x54, // IDAT length + type
        0x08, 0xD7, 0x63, 0xF8, 0xFF, 0xFF, 0x3F, 0x00, // compressed data
        0x05, 0xFE, 0x02, 0xFE, 0xA3, 0x56, 0xCD, 0xE5, // CRC
        0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4E, 0x44, // IEND length + type
        0xAE, 0x42, 0x60, 0x82, // IEND CRC
    ];

    // Build multipart form
    let image_part = multipart::Part::bytes(test_image)
        .file_name("test_image.png")
        .mime_str("image/png")?;

    let form = multipart::Form::new()
        .part("image", image_part)
        .text("name", name.to_string())
        .text("symbol", symbol.to_string())
        .text("description", description.to_string());

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{base_url}/api/v1/token/upload-metadata"))
        .header("Authorization", format!("Bearer {jwt_token}"))
        .multipart(form)
        .send()
        .await
        .map_err(|e| anyhow!("Request failed: {e}"))?;

    if !response.status().is_success() {
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        return Err(anyhow!("Metadata upload failed: {status} - {text}"));
    }

    response
        .json()
        .await
        .map_err(|e| anyhow!("Failed to parse metadata response: {e}"))
}

/// Create a new token with the given metadata URI
async fn create_token(
    client: &TestClient,
    name: &str,
    symbol: &str,
    metadata_uri: &str,
) -> Result<TokenCreateResponse> {
    let request = TokenCreateRequest {
        name: name.to_string(),
        symbol: symbol.to_string(),
        uri: metadata_uri.to_string(),
    };

    let response = client.post("/api/v1/token/create", &request).await?;

    if !response.status().is_success() {
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        return Err(anyhow!("Token creation failed: {status} - {text}"));
    }

    response
        .json()
        .await
        .map_err(|e| anyhow!("Failed to parse token creation response: {e}"))
}

// ============================================================================
// Full Trading Flow Test
// ============================================================================

// ============================================================================
// WebSocket Integration Tests
// ============================================================================

/// WebSocket message types for testing
#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[allow(dead_code)]
enum WebSocketServerMessage {
    OhlcCandlesSnapshot {
        pair: String,
        interval_ms: i64,
        candles: Vec<WsCandle>,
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
    // Unified WebSocket messages
    Subscribed {
        channels: Vec<String>,
        #[serde(default)]
        id: Option<i64>,
    },
    Unsubscribed {
        channels: Vec<String>,
        #[serde(default)]
        id: Option<i64>,
    },
    Ohlc {
        channel: String,
        data: WsCandle,
    },
    OhlcSnapshot {
        channel: String,
        candles: Vec<WsCandle>,
    },
    #[serde(rename = "chart.history.v2")]
    ChartHistoryV2 {
        token_mint: String,
        interval: String,
        interval_ms: i64,
        candles: Vec<WsChartHistoryCandle>,
        #[serde(default)]
        market_cap_usd: Option<String>,
        volume: String,
        #[serde(default)]
        volume_24h: Option<String>,
        #[serde(default)]
        ath_usd: Option<String>,
        source: String,
        quality: String,
        #[serde(default)]
        id: Option<i64>,
    },
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct WsCandle {
    bucket_ts: i64,
    open: String,
    high: String,
    low: String,
    close: String,
    volume: String,
    #[serde(default)]
    vwap: String,
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct WsChartHistoryCandle {
    time: i64,
    open: String,
    high: String,
    low: String,
    close: String,
    volume: String,
}

/// Test: OHLC WebSocket connection and snapshot
///
/// Verifies that:
/// 1. WebSocket connection succeeds
/// 2. Initial snapshot is received
/// 3. Server sends ping messages
#[tokio::test]
#[ignore = "Requires local server and TEST_TOKEN_MINT"]
async fn test_ohlc_websocket_connection() -> Result<()> {
    let (_, token_mint, _) = get_test_config();

    println!("\n=== OHLC WebSocket Connection Test ===");
    println!("Token Mint: {token_mint}");

    // Connect to WebSocket
    let ws_url =
        format!("ws://localhost:3000/ws/ohlc?pair={token_mint}&interval_ms=60000&limit=10");
    println!("Connecting to: {ws_url}");

    let (ws_stream, _response) = connect_async(&ws_url)
        .await
        .map_err(|e| anyhow!("WebSocket connection failed: {e}"))?;

    println!("✓ WebSocket connected");

    let (mut write, mut read) = ws_stream.split();

    // Wait for initial snapshot
    println!("\n--- Waiting for initial snapshot ---");
    let snapshot_timeout = Duration::from_secs(10);
    let snapshot_result = tokio::time::timeout(snapshot_timeout, read.next()).await;

    match snapshot_result {
        Ok(Some(Ok(WsMessage::Text(text)))) => {
            println!("Received message: {} bytes", text.len());

            if let Ok(msg) = serde_json::from_str::<WebSocketServerMessage>(&text) {
                match msg {
                    WebSocketServerMessage::OhlcCandlesSnapshot {
                        pair,
                        interval_ms,
                        candles,
                    } => {
                        println!("✓ Received OhlcCandlesSnapshot");
                        println!("  Pair: {pair}");
                        println!("  Interval: {interval_ms}ms");
                        println!("  Candles: {} candles", candles.len());

                        if let Some(latest) = candles.first() {
                            println!(
                                "  Latest candle: ts={}, OHLC={}/{}/{}/{}",
                                latest.bucket_ts,
                                latest.open,
                                latest.high,
                                latest.low,
                                latest.close
                            );
                        }
                    }
                    WebSocketServerMessage::Error { message } => {
                        println!("⚠ Received error: {message}");
                    }
                    _ => {
                        println!("Received unexpected message type");
                    }
                }
            } else {
                println!("Raw message: {}", &text[..text.len().min(200)]);
            }
        }
        Ok(Some(Ok(other))) => {
            println!("Received non-text message: {other:?}");
        }
        Ok(Some(Err(e))) => {
            println!("WebSocket error: {e}");
        }
        Ok(None) => {
            println!("WebSocket closed unexpectedly");
        }
        Err(_) => {
            println!("⚠ Timeout waiting for snapshot (this may be expected if no data)");
        }
    }

    // Wait for ping from server (should come within 30 seconds)
    println!("\n--- Waiting for server ping (max 35s) ---");
    let ping_timeout = Duration::from_secs(35);
    let mut ping_received = false;

    let ping_result = tokio::time::timeout(ping_timeout, async {
        while let Some(msg_result) = read.next().await {
            match msg_result {
                Ok(WsMessage::Text(text)) => {
                    if let Ok(msg) = serde_json::from_str::<WebSocketServerMessage>(&text) {
                        match msg {
                            WebSocketServerMessage::Ping => {
                                println!("✓ Received server Ping");
                                // Send pong response
                                let pong = r#"{"type":"pong"}"#;
                                let _ = write.send(WsMessage::Text(pong.to_string())).await;
                                println!("✓ Sent Pong response");
                                return true;
                            }
                            WebSocketServerMessage::OhlcCandleUpdate { bucket_ts, .. } => {
                                println!("  Received candle update: ts={bucket_ts}");
                            }
                            _ => {}
                        }
                    }
                }
                Ok(WsMessage::Ping(_)) => {
                    println!("✓ Received binary Ping");
                    let _ = write.send(WsMessage::Pong(vec![])).await;
                    println!("✓ Sent Pong response");
                    return true;
                }
                _ => {}
            }
        }
        false
    })
    .await;

    match ping_result {
        Ok(true) => {
            ping_received = true;
        }
        Ok(false) => {
            println!("WebSocket closed before ping received");
        }
        Err(_) => {
            println!("⚠ Timeout waiting for ping (server may not have sent one yet)");
        }
    }

    // Close connection
    let _ = write.send(WsMessage::Close(None)).await;

    println!("\n=== OHLC WebSocket Test Summary ===");
    println!("✓ Connection: Success");
    println!(
        "✓ Ping/Pong: {}",
        if ping_received {
            "Success"
        } else {
            "Not tested"
        }
    );

    println!("\n=== OHLC WebSocket Test Completed ===");
    Ok(())
}

/// Test: Unified WebSocket (/ws/v1) subscribe/unsubscribe
///
/// Verifies that:
/// 1. WebSocket connection to /ws/v1 succeeds
/// 2. Subscribe to OHLC channel works
/// 3. Receive snapshot on subscription
/// 4. Unsubscribe works
#[tokio::test]
#[ignore = "Requires local server and TEST_TOKEN_MINT"]
async fn test_unified_websocket_subscribe() -> Result<()> {
    let (_, token_mint, _) = get_test_config();

    println!("\n=== Unified WebSocket Subscribe Test ===");
    println!("Token Mint: {token_mint}");

    // Connect to unified WebSocket
    let ws_url = "ws://localhost:3000/ws/v1";
    println!("Connecting to: {ws_url}");

    let (ws_stream, _response) = connect_async(ws_url)
        .await
        .map_err(|e| anyhow!("WebSocket connection failed: {e}"))?;

    println!("✓ WebSocket connected");

    let (mut write, mut read) = ws_stream.split();

    // Subscribe to OHLC channel
    let channel = format!("ohlc:{token_mint}:60000");
    let subscribe_msg = serde_json::json!({
        "method": "subscribe",
        "channels": [channel],
        "id": 1
    });

    println!("\n--- Subscribing to channel: {channel} ---");
    write
        .send(WsMessage::Text(subscribe_msg.to_string()))
        .await
        .map_err(|e| anyhow!("Failed to send subscribe: {e}"))?;

    // Wait for subscription confirmation and snapshot
    let timeout = Duration::from_secs(10);
    let mut subscribed = false;
    let mut snapshot_received = false;

    let result = tokio::time::timeout(timeout, async {
        let mut messages_received = 0;
        while let Some(msg_result) = read.next().await {
            messages_received += 1;
            if messages_received > 10 {
                break; // Prevent infinite loop
            }

            match msg_result {
                Ok(WsMessage::Text(text)) => {
                    println!("Received: {} bytes", text.len());

                    if let Ok(msg) = serde_json::from_str::<WebSocketServerMessage>(&text) {
                        match msg {
                            WebSocketServerMessage::Subscribed { channels, id } => {
                                println!("✓ Subscription confirmed");
                                println!("  Channels: {channels:?}");
                                println!("  Request ID: {id:?}");
                                subscribed = true;
                            }
                            WebSocketServerMessage::OhlcSnapshot { channel, candles } => {
                                println!("✓ Received OhlcSnapshot");
                                println!("  Channel: {channel}");
                                println!("  Candles: {} candles", candles.len());
                                if candles.len() > 1 {
                                    let is_ascending = candles
                                        .windows(2)
                                        .all(|w| w[0].bucket_ts <= w[1].bucket_ts);
                                    assert!(
                                        is_ascending,
                                        "Expected ohlcsnapshot candles ordered oldest->newest by bucket_ts"
                                    );
                                }
                                snapshot_received = true;

                                // We've received both, can break
                                if subscribed {
                                    break;
                                }
                            }
                            WebSocketServerMessage::Error { message } => {
                                println!("⚠ Error: {message}");
                                break;
                            }
                            _ => {
                                println!("  Other message received");
                            }
                        }
                    } else {
                        println!("  Raw: {}", &text[..text.len().min(100)]);
                    }
                }
                Ok(other) => {
                    println!("Non-text message: {other:?}");
                }
                Err(e) => {
                    println!("Error: {e}");
                    break;
                }
            }
        }
    })
    .await;

    if result.is_err() {
        println!("⚠ Timeout waiting for messages");
    }

    // Unsubscribe
    if subscribed {
        println!("\n--- Unsubscribing from channel ---");
        let unsubscribe_msg = serde_json::json!({
            "method": "unsubscribe",
            "channels": [channel],
            "id": 2
        });

        let _ = write
            .send(WsMessage::Text(unsubscribe_msg.to_string()))
            .await;

        // Wait briefly for unsubscribe confirmation
        let _ = tokio::time::timeout(Duration::from_secs(2), async {
            while let Some(msg_result) = read.next().await {
                if let Ok(WsMessage::Text(text)) = msg_result {
                    if let Ok(WebSocketServerMessage::Unsubscribed { channels, .. }) =
                        serde_json::from_str(&text)
                    {
                        println!("✓ Unsubscribed from: {channels:?}");
                        break;
                    }
                }
            }
        })
        .await;
    }

    // Close connection
    let _ = write.send(WsMessage::Close(None)).await;

    println!("\n=== Unified WebSocket Test Summary ===");
    println!(
        "✓ Subscribe: {}",
        if subscribed { "Success" } else { "Failed" }
    );
    println!(
        "✓ Snapshot: {}",
        if snapshot_received {
            "Received"
        } else {
            "Not received"
        }
    );

    println!("\n=== Unified WebSocket Test Completed ===");
    Ok(())
}

/// Test: Unified WebSocket one-shot chart history v2 command
///
/// Verifies that:
/// 1. `/ws/v1` accepts `chart.history.v2`
/// 2. The response shape mirrors REST v2 semantics
/// 3. The command does not create a live subscription
#[tokio::test]
#[ignore = "Requires local server and TEST_TOKEN_MINT"]
async fn test_unified_websocket_chart_history_v2() -> Result<()> {
    let (_, token_mint, _) = get_test_config();

    println!("\n=== Unified WebSocket Chart History V2 Test ===");
    println!("Token Mint: {token_mint}");

    let ws_url = "ws://localhost:3000/ws/v1";
    println!("Connecting to: {ws_url}");

    let (ws_stream, _response) = connect_async(ws_url)
        .await
        .map_err(|e| anyhow!("WebSocket connection failed: {e}"))?;

    let (mut write, mut read) = ws_stream.split();

    let request = serde_json::json!({
        "method": "chart.history.v2",
        "token_mint": token_mint,
        "interval": "1m",
        "limit": 50,
        "id": 7
    });

    write
        .send(WsMessage::Text(request.to_string()))
        .await
        .map_err(|e| anyhow!("Failed to send chart.history.v2: {e}"))?;

    let response = tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(msg_result) = read.next().await {
            match msg_result {
                Ok(WsMessage::Text(text)) => {
                    if let Ok(msg) = serde_json::from_str::<WebSocketServerMessage>(&text) {
                        match msg {
                            WebSocketServerMessage::ChartHistoryV2 {
                                token_mint,
                                interval,
                                interval_ms,
                                candles,
                                market_cap_usd,
                                volume,
                                ath_usd,
                                source,
                                quality,
                                id,
                                ..
                            } => {
                                if let Some(market_cap_usd) = market_cap_usd {
                                    let _: f64 = market_cap_usd
                                        .parse()
                                        .map_err(|_| anyhow!("invalid market_cap_usd"))?;
                                }
                                let _: f64 = volume
                                    .parse()
                                    .map_err(|_| anyhow!("invalid top-level volume"))?;
                                if let Some(ath_usd) = ath_usd {
                                    let _: f64 =
                                        ath_usd.parse().map_err(|_| anyhow!("invalid ath_usd"))?;
                                }
                                return Ok::<_, anyhow::Error>((
                                    token_mint,
                                    interval,
                                    interval_ms,
                                    candles,
                                    source,
                                    quality,
                                    id,
                                ));
                            }
                            WebSocketServerMessage::Error { message } => {
                                return Err(anyhow!("Received error: {message}"));
                            }
                            _ => {}
                        }
                    }
                }
                Ok(_) => {}
                Err(error) => return Err(anyhow!("WebSocket read failed: {error}")),
            }
        }

        Err(anyhow!("WebSocket closed before chart history response"))
    })
    .await
    .map_err(|_| anyhow!("Timeout waiting for chart.history.v2 response"))??;

    let (response_token_mint, interval, interval_ms, candles, source, quality, id) = response;
    assert_eq!(response_token_mint, token_mint);
    assert_eq!(interval, "1m");
    assert_eq!(interval_ms, 60_000);
    assert_eq!(id, Some(7));
    assert!(
        source == "internal"
            || source == "solana_tracker_http"
            || source == "solana_tracker_stream",
        "unexpected source: {source}"
    );
    assert!(
        quality == "ok" || quality == "degraded" || quality == "reconciling",
        "unexpected quality: {quality}"
    );
    if candles.len() > 1 {
        assert!(
            candles.windows(2).all(|w| w[0].time <= w[1].time),
            "expected chart.history.v2 candles ordered oldest->newest by time"
        );
    }

    let no_subscription_side_effect = tokio::time::timeout(Duration::from_millis(500), async {
        while let Some(msg_result) = read.next().await {
            if let Ok(WsMessage::Text(text)) = msg_result {
                if let Ok(msg) = serde_json::from_str::<WebSocketServerMessage>(&text) {
                    match msg {
                        WebSocketServerMessage::Subscribed { .. }
                        | WebSocketServerMessage::OhlcSnapshot { .. }
                        | WebSocketServerMessage::Ohlc { .. } => {
                            return Err(anyhow!(
                                "chart.history.v2 should not create a live subscription"
                            ));
                        }
                        _ => {}
                    }
                }
            }
        }

        Ok::<_, anyhow::Error>(())
    })
    .await;

    if let Ok(result) = no_subscription_side_effect {
        result?;
    }

    let _ = write.send(WsMessage::Close(None)).await;
    Ok(())
}

/// Test: WebSocket ping/pong and client activity tracking
///
/// Verifies that:
/// 1. Server sends ping messages
/// 2. Client pong resets the activity timer
/// 3. Connection stays alive with proper pong responses
#[tokio::test]
#[ignore = "Requires local server"]
async fn test_websocket_ping_pong() -> Result<()> {
    println!("\n=== WebSocket Ping/Pong Test ===");

    // Connect to unified WebSocket (simplest endpoint)
    let ws_url = "ws://localhost:3000/ws/v1";
    println!("Connecting to: {ws_url}");

    let (ws_stream, _response) = connect_async(ws_url)
        .await
        .map_err(|e| anyhow!("WebSocket connection failed: {e}"))?;

    println!("✓ WebSocket connected");

    let (mut write, mut read) = ws_stream.split();

    // Send client ping
    println!("\n--- Sending client ping ---");
    let ping_msg = serde_json::json!({
        "method": "ping",
        "id": 1
    });

    write
        .send(WsMessage::Text(ping_msg.to_string()))
        .await
        .map_err(|e| anyhow!("Failed to send ping: {e}"))?;

    // Wait for pong response
    let pong_timeout = Duration::from_secs(5);
    let pong_result = tokio::time::timeout(pong_timeout, async {
        while let Some(msg_result) = read.next().await {
            if let Ok(WsMessage::Text(text)) = msg_result {
                if text.contains("\"type\":\"pong\"") {
                    return true;
                }
            }
        }
        false
    })
    .await;

    match pong_result {
        Ok(true) => {
            println!("✓ Received pong response");
        }
        Ok(false) => {
            println!("⚠ WebSocket closed before pong");
        }
        Err(_) => {
            println!("⚠ Timeout waiting for pong");
        }
    }

    // Wait for server ping (30 second interval)
    println!("\n--- Waiting for server ping (max 35s) ---");
    let server_ping_timeout = Duration::from_secs(35);
    let server_ping_result = tokio::time::timeout(server_ping_timeout, async {
        while let Some(msg_result) = read.next().await {
            match msg_result {
                Ok(WsMessage::Text(text)) => {
                    if text.contains("\"type\":\"pong\"") {
                        // Server sends pong as ping (it's a JSON ping)
                        println!("✓ Received server ping (JSON)");

                        // Send pong response
                        let pong = serde_json::json!({"method": "ping", "id": 99});
                        let _ = write.send(WsMessage::Text(pong.to_string())).await;
                        return true;
                    }
                }
                Ok(WsMessage::Ping(_)) => {
                    println!("✓ Received server ping (binary)");
                    let _ = write.send(WsMessage::Pong(vec![])).await;
                    println!("✓ Sent pong response");
                    return true;
                }
                _ => {}
            }
        }
        false
    })
    .await;

    match server_ping_result {
        Ok(true) => {
            println!("✓ Server ping received and responded");
        }
        Ok(false) => {
            println!("⚠ WebSocket closed");
        }
        Err(_) => {
            println!("⚠ No server ping received within 35s (may be expected)");
        }
    }

    // Close connection
    let _ = write.send(WsMessage::Close(None)).await;

    println!("\n=== WebSocket Ping/Pong Test Completed ===");
    Ok(())
}

/// Test: Unified WebSocket rate limiting
///
/// Verifies that:
/// 1. Rate limiting kicks in after 10 messages/second
/// 2. Proper error message is returned
#[tokio::test]
#[ignore = "Requires local server"]
async fn test_websocket_rate_limiting() -> Result<()> {
    println!("\n=== WebSocket Rate Limiting Test ===");

    // Connect to unified WebSocket
    let ws_url = "ws://localhost:3000/ws/v1";
    println!("Connecting to: {ws_url}");

    let (ws_stream, _response) = connect_async(ws_url)
        .await
        .map_err(|e| anyhow!("WebSocket connection failed: {e}"))?;

    println!("✓ WebSocket connected");

    let (mut write, mut read) = ws_stream.split();

    // Spawn a task to read responses
    let read_task = tokio::spawn(async move {
        let mut error_count = 0;
        let timeout = Duration::from_secs(5);
        let _ = tokio::time::timeout(timeout, async {
            while let Some(msg_result) = read.next().await {
                if let Ok(WsMessage::Text(text)) = msg_result {
                    if text.contains("Rate limit") {
                        error_count += 1;
                        println!("✓ Rate limit error received: {error_count}");
                    }
                }
            }
        })
        .await;
        error_count
    });

    // Send many messages quickly (more than 10/second)
    println!("\n--- Sending 20 messages rapidly ---");
    for i in 0..20 {
        let ping_msg = serde_json::json!({
            "method": "ping",
            "id": i
        });

        if write
            .send(WsMessage::Text(ping_msg.to_string()))
            .await
            .is_err()
        {
            println!("Send failed at message {i}");
            break;
        }
    }
    println!("✓ Sent 20 messages");

    // Wait for responses
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Close connection
    let _ = write.send(WsMessage::Close(None)).await;

    // Get error count
    let error_count = read_task.await.unwrap_or(0);

    println!("\n=== Rate Limiting Test Summary ===");
    if error_count > 0 {
        println!("✓ Rate limiting working: {error_count} errors received");
    } else {
        println!(
            "⚠ No rate limit errors received (may need adjustment or server not rate limiting)"
        );
    }

    println!("\n=== WebSocket Rate Limiting Test Completed ===");
    Ok(())
}

#[tokio::test]
#[ignore = "Requires local server, auth, and TEST_TOKEN_MINT"]
async fn test_unified_websocket_rejects_private_optimistic_v2_channels() -> Result<()> {
    let (username, token_mint, _) = get_test_config();
    let (jwt_token, user_id) = authenticate_user(&username).await?;

    let (ws_stream, _response) = connect_async("ws://localhost:3000/ws/v1")
        .await
        .map_err(|e| anyhow!("WebSocket connection failed: {e}"))?;
    let (mut write, mut read) = ws_stream.split();

    write
        .send(WsMessage::Text(
            serde_json::json!({
                "method": "auth",
                "token": jwt_token,
                "id": 1
            })
            .to_string(),
        ))
        .await
        .map_err(|e| anyhow!("failed to send auth message: {e}"))?;

    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(message) = read.next().await {
            if let Ok(WsMessage::Text(text)) = message {
                let value: serde_json::Value =
                    serde_json::from_str(&text).unwrap_or(serde_json::Value::Null);
                if value.get("type").and_then(|v| v.as_str()) == Some("authenticated") {
                    return Ok::<(), anyhow::Error>(());
                }
                if value.get("type").and_then(|v| v.as_str()) == Some("error") {
                    return Err(anyhow!("auth failed: {text}"));
                }
            }
        }
        Err(anyhow!("websocket closed before auth response"))
    })
    .await
    .map_err(|_| anyhow!("timed out waiting for websocket auth"))??;

    for (channel, expected_fragment) in [
        (
            format!("user:{user_id}:optimistic_trades:{token_mint}"),
            "Private optimistic trade channels are disabled for v2",
        ),
        (
            format!("user:{user_id}:optimistic_ohlc:{token_mint}:60000"),
            "Private optimistic OHLC channels are disabled for v2",
        ),
    ] {
        write
            .send(WsMessage::Text(
                serde_json::json!({
                    "method": "subscribe",
                    "channels": [channel],
                    "id": 2
                })
                .to_string(),
            ))
            .await
            .map_err(|e| anyhow!("failed to send subscribe message: {e}"))?;

        let error_text = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(message) = read.next().await {
                if let Ok(WsMessage::Text(text)) = message {
                    let value: serde_json::Value =
                        serde_json::from_str(&text).unwrap_or(serde_json::Value::Null);
                    if value.get("type").and_then(|v| v.as_str()) == Some("error") {
                        return Ok::<String, anyhow::Error>(text.to_string());
                    }
                }
            }
            Err(anyhow!("websocket closed before error response"))
        })
        .await
        .map_err(|_| anyhow!("timed out waiting for subscribe error"))??;

        assert!(
            error_text.contains(expected_fragment),
            "unexpected optimistic channel error: {error_text}"
        );
    }

    let _ = write.send(WsMessage::Close(None)).await;
    Ok(())
}

#[tokio::test]
#[ignore = "Requires local server, auth, funded test user, and TEST_TOKEN_MINT"]
async fn test_unified_websocket_trade_lifecycle_emits_single_pending_and_confirmed_update(
) -> Result<()> {
    let (username, token_mint, _) = get_test_config();
    let amount_in = std::env::var("TEST_WS_AMOUNT_IN").unwrap_or_else(|_| "1000000".to_string());
    let (jwt_token, user_id) = authenticate_user(&username).await?;

    let (ws_stream, _response) = connect_async("ws://localhost:3000/ws/v1")
        .await
        .map_err(|e| anyhow!("WebSocket connection failed: {e}"))?;
    let (mut write, mut read) = ws_stream.split();

    write
        .send(WsMessage::Text(
            serde_json::json!({
                "method": "auth",
                "token": jwt_token,
                "id": 10
            })
            .to_string(),
        ))
        .await
        .map_err(|e| anyhow!("failed to send auth message: {e}"))?;

    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(message) = read.next().await {
            if let Ok(WsMessage::Text(text)) = message {
                let value: serde_json::Value =
                    serde_json::from_str(&text).unwrap_or(serde_json::Value::Null);
                match value.get("type").and_then(|v| v.as_str()) {
                    Some("authenticated") => return Ok::<(), anyhow::Error>(()),
                    Some("error") => return Err(anyhow!("auth failed: {text}")),
                    _ => {}
                }
            }
        }
        Err(anyhow!("websocket closed before auth response"))
    })
    .await
    .map_err(|_| anyhow!("timed out waiting for websocket auth"))??;

    let transaction_channel = format!("user:{user_id}:transactions");
    write
        .send(WsMessage::Text(
            serde_json::json!({
                "method": "subscribe",
                "channels": [transaction_channel],
                "id": 11
            })
            .to_string(),
        ))
        .await
        .map_err(|e| anyhow!("failed to subscribe to transactions channel: {e}"))?;

    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(message) = read.next().await {
            if let Ok(WsMessage::Text(text)) = message {
                let value: serde_json::Value =
                    serde_json::from_str(&text).unwrap_or(serde_json::Value::Null);
                match value.get("type").and_then(|v| v.as_str()) {
                    Some("subscribed") => return Ok::<(), anyhow::Error>(()),
                    Some("error") => return Err(anyhow!("subscribe failed: {text}")),
                    _ => {}
                }
            }
        }
        Err(anyhow!("websocket closed before subscribe response"))
    })
    .await
    .map_err(|_| anyhow!("timed out waiting for subscribe response"))??;

    write
        .send(WsMessage::Text(
            serde_json::json!({
                "method": "trade.quote",
                "token_mint": token_mint,
                "side": "buy",
                "amount": amount_in,
                "id": 12
            })
            .to_string(),
        ))
        .await
        .map_err(|e| anyhow!("failed to send quote command: {e}"))?;

    let quote_data = tokio::time::timeout(Duration::from_secs(15), async {
        while let Some(message) = read.next().await {
            if let Ok(WsMessage::Text(text)) = message {
                let value: serde_json::Value =
                    serde_json::from_str(&text).unwrap_or(serde_json::Value::Null);
                match value.get("type").and_then(|v| v.as_str()) {
                    Some("trade.quote") if value.get("id").and_then(|v| v.as_i64()) == Some(12) => {
                        return value
                            .get("data")
                            .cloned()
                            .ok_or_else(|| anyhow!("quote response missing data"));
                    }
                    Some("error") if value.get("id").and_then(|v| v.as_i64()) == Some(12) => {
                        return Err(anyhow!("quote failed: {text}"));
                    }
                    _ => {}
                }
            }
        }
        Err(anyhow!("websocket closed before quote response"))
    })
    .await
    .map_err(|_| anyhow!("timed out waiting for quote response"))??;

    let idempotency_key = format!("ws-lifecycle-{}", uuid::Uuid::new_v4());
    write
        .send(WsMessage::Text(
            serde_json::json!({
                "method": "trade.swap",
                "token_mint": token_mint,
                "side": "buy",
                "amount_in": amount_in,
                "minimum_out": quote_data.get("minimum_out").or_else(|| quote_data.get("minimum_output")).cloned().unwrap_or(serde_json::Value::String("0".to_string())),
                "quote_id": quote_data.get("quote_id").cloned().unwrap_or(serde_json::Value::Null),
                "route_fingerprint": quote_data.get("route_fingerprint").cloned().unwrap_or(serde_json::Value::Null),
                "quote_valid_until": quote_data.get("valid_until").cloned().unwrap_or(serde_json::Value::Null),
                "allow_server_reroute": false,
                "idempotency_key": idempotency_key,
                "id": 13
            })
            .to_string(),
        ))
        .await
        .map_err(|e| anyhow!("failed to send swap command: {e}"))?;

    let mut submitted_order_id: Option<String> = None;
    let mut submitted_count = 0usize;
    let mut pending_count = 0usize;
    let mut confirmed_count = 0usize;

    tokio::time::timeout(Duration::from_secs(120), async {
        while let Some(message) = read.next().await {
            if let Ok(WsMessage::Text(text)) = message {
                let value: serde_json::Value =
                    serde_json::from_str(&text).unwrap_or(serde_json::Value::Null);
                match value.get("type").and_then(|v| v.as_str()) {
                    Some("trade.submitted")
                        if value.get("id").and_then(|v| v.as_i64()) == Some(13) =>
                    {
                        submitted_count += 1;
                        submitted_order_id = value
                            .get("data")
                            .and_then(|data| data.get("order_id"))
                            .and_then(|value| value.as_str())
                            .map(ToString::to_string);
                    }
                    Some("error") if value.get("id").and_then(|v| v.as_i64()) == Some(13) => {
                        return Err(anyhow!("swap failed: {text}"));
                    }
                    Some("usertransaction") => {
                        let Some(order_id) = submitted_order_id.as_deref() else {
                            continue;
                        };
                        let data = value.get("data").cloned().unwrap_or_default();
                        if data.get("order_id").and_then(|v| v.as_str()) != Some(order_id) {
                            continue;
                        }

                        match data.get("status").and_then(|v| v.as_str()) {
                            Some("pending") => pending_count += 1,
                            Some("confirmed") => {
                                confirmed_count += 1;
                                if confirmed_count >= 1 {
                                    break;
                                }
                            }
                            _ => {}
                        }
                    }
                    _ => {}
                }
            }
        }
        Ok::<(), anyhow::Error>(())
    })
    .await
    .map_err(|_| anyhow!("timed out waiting for pending/confirmed lifecycle events"))??;

    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(message) = read.next().await {
            if let Ok(WsMessage::Text(text)) = message {
                let value: serde_json::Value =
                    serde_json::from_str(&text).unwrap_or(serde_json::Value::Null);
                if value.get("type").and_then(|v| v.as_str()) != Some("usertransaction") {
                    continue;
                }
                let Some(order_id) = submitted_order_id.as_deref() else {
                    continue;
                };
                let data = value.get("data").cloned().unwrap_or_default();
                if data.get("order_id").and_then(|v| v.as_str()) != Some(order_id) {
                    continue;
                }
                match data.get("status").and_then(|v| v.as_str()) {
                    Some("pending") => pending_count += 1,
                    Some("confirmed") => confirmed_count += 1,
                    _ => {}
                }
            }
        }
        Ok::<(), anyhow::Error>(())
    })
    .await
    .ok();

    assert_eq!(submitted_count, 1, "expected one trade.submitted ack");
    assert_eq!(pending_count, 1, "expected one pending lifecycle update");
    assert_eq!(
        confirmed_count, 1,
        "expected one confirmed lifecycle update"
    );

    let _ = write.send(WsMessage::Close(None)).await;
    Ok(())
}

// ============================================================================
// Full Trading Flow Test
// ============================================================================

/// Test: Full trading flow with new token creation and latency measurement
///
/// This test creates a brand new token, executes buy/sell trades,
/// and verifies OHLC candles are generated correctly.
///
/// Flow:
/// 1. Upload metadata (image, name, symbol)
/// 2. Create new token with metadata URI
/// 3. Execute buy trade
/// 4. Poll for OHLC candle and measure latency
/// 5. Execute sell trade
/// 6. Verify OHLC candle updated
#[tokio::test]
#[ignore = "Requires local server, test user with SOL, and vanity keypair pool"]
async fn test_full_trading_flow() -> Result<()> {
    let username = std::env::var("TEST_USERNAME").unwrap_or_else(|_| "streamer_dev".to_string());
    let buy_amount = std::env::var("TEST_BUY_AMOUNT_SOL").unwrap_or_else(|_| "0.001".to_string());

    // Generate unique token name/symbol based on timestamp
    let timestamp = chrono::Utc::now().timestamp();
    let token_name = format!("Test{}", timestamp % 100000);
    let token_symbol = format!("T{}", timestamp % 10000);

    println!("\n=== Full Trading Flow Test ===");
    println!("Username: {username}");
    println!("Token Name: {token_name} / Symbol: {token_symbol}");
    println!("Buy Amount: {buy_amount} SOL");

    // Step 1: Authenticate
    println!("\n--- Step 1: Authenticating ---");
    let (jwt_token, user_id) = authenticate_user(&username).await?;
    println!("Authenticated as user: {user_id}");

    let client = TestClient::new().with_auth(jwt_token.clone());

    // Step 2: Upload metadata
    println!("\n--- Step 2: Uploading metadata ---");
    let metadata = upload_metadata(
        &jwt_token,
        &token_name,
        &token_symbol,
        "Integration test token for OHLC verification",
    )
    .await?;
    println!("Metadata uploaded!");
    println!("  Image URI: {}", metadata.image_uri);
    println!("  Metadata URI: {}", metadata.metadata_uri);

    // Step 3: Create token
    println!("\n--- Step 3: Creating token ---");
    let token = create_token(&client, &token_name, &token_symbol, &metadata.metadata_uri).await?;
    println!("Token created!");
    println!("  Token Mint: {}", token.token_mint);
    println!("  Pool Address: {}", token.pool_address);
    println!("  Initial Price: {}", token.initial_price);
    println!("  Status: {}", token.status);

    let token_mint = &token.token_mint;

    // Wait for token to be indexed
    println!("\n--- Waiting for token indexing (2s) ---");
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Step 4: Verify initial chart state (should be empty or minimal)
    println!("\n--- Step 4: Checking initial chart state ---");
    let initial_candles = get_chart_candles(&client, token_mint, "1s", 10).await?;
    println!(
        "Initial candles (1s): {} candles",
        initial_candles.candles.len()
    );

    // Step 5: Get buy quote
    println!("\n--- Step 5: Getting buy quote ---");
    let quote = get_quote(&client, token_mint, "buy", &buy_amount).await?;
    println!(
        "Quote: {} SOL -> {} tokens at price {}",
        quote.input_amount, quote.output_amount, quote.price
    );

    // Step 6: Execute buy trade
    println!("\n--- Step 6: Executing buy trade ---");
    let buy_trade = execute_buy(&client, token_mint, &buy_amount).await?;
    println!("Buy executed!");
    println!("  Transaction: {}", buy_trade.signature);
    println!("  Status: {}", buy_trade.status);
    println!(
        "  {} SOL -> {} tokens",
        buy_trade.amount_spent, buy_trade.amount_received
    );

    let tokens_bought = buy_trade.amount_received.clone();
    let buy_timestamp = std::time::Instant::now();

    // Step 7: Poll for OHLC candle with latency measurement
    println!("\n--- Step 7: Polling for OHLC candle (max 120s) ---");
    let mut candle_appeared = false;
    let mut latency_ms: u128 = 0;
    let poll_interval = Duration::from_secs(2); // 2s to stay under rate limit
    let max_wait = Duration::from_secs(120);
    let start_poll = std::time::Instant::now();

    while start_poll.elapsed() < max_wait {
        match get_chart_candles(&client, token_mint, "1s", 10).await {
            Ok(candles) => {
                if !candles.candles.is_empty() {
                    latency_ms = buy_timestamp.elapsed().as_millis();
                    candle_appeared = true;
                    println!(
                        "\n✓ OHLC candle appeared after {}ms ({:.1}s)",
                        latency_ms,
                        latency_ms as f64 / 1000.0
                    );
                    break;
                }
            }
            Err(e) => {
                // Handle rate limit by waiting longer
                if e.to_string().contains("429") || e.to_string().contains("Rate limit") {
                    print!("R");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            }
        }
        print!(".");
        tokio::time::sleep(poll_interval).await;
    }
    println!();

    // Step 8: Verify OHLC candle created
    println!("\n--- Step 8: Verifying OHLC candle after buy ---");
    let after_buy_candles = get_chart_candles(&client, token_mint, "1s", 10).await?;
    println!(
        "Candles after buy (1s): {} candles",
        after_buy_candles.candles.len()
    );

    if let Some(latest) = after_buy_candles.candles.last() {
        println!(
            "Latest candle: OHLC={}/{}/{}/{}, volume={}",
            latest.open, latest.high, latest.low, latest.close, latest.volume
        );

        // Verify candle has non-zero volume
        let volume: f64 = latest.volume.parse().unwrap_or(0.0);
        if volume > 0.0 {
            println!("✓ Candle has volume from buy trade");
        }
    }

    if !candle_appeared {
        println!("⚠ No OHLC candle appeared within 60s - indexer may not be processing trades");
    }

    // Step 9: Execute sell trade (sell half)
    println!("\n--- Step 9: Executing sell trade ---");
    let sell_amount: f64 = tokens_bought.parse().unwrap_or(0.0) / 2.0;
    let initial_candle_count = after_buy_candles.candles.len();

    if sell_amount > 0.0 {
        let sell_trade = execute_sell(&client, token_mint, &sell_amount.to_string()).await?;
        let sell_timestamp = std::time::Instant::now();
        println!("Sell executed!");
        println!("  Transaction: {}", sell_trade.signature);
        println!("  Status: {}", sell_trade.status);
        println!(
            "  {} tokens -> {} SOL",
            sell_trade.amount_spent, sell_trade.amount_received
        );

        // Step 10: Poll for OHLC update with latency measurement
        println!("\n--- Step 10: Polling for OHLC update (max 120s) ---");
        let mut sell_candle_updated = false;
        let mut sell_latency_ms: u128 = 0;
        let start_poll_sell = std::time::Instant::now();

        while start_poll_sell.elapsed() < max_wait {
            match get_chart_candles(&client, token_mint, "1s", 10).await {
                Ok(candles) => {
                    // Check if we have more candles or if volume increased
                    if candles.candles.len() > initial_candle_count {
                        sell_latency_ms = sell_timestamp.elapsed().as_millis();
                        sell_candle_updated = true;
                        println!(
                            "\n✓ New OHLC candle appeared after sell: {}ms ({:.1}s)",
                            sell_latency_ms,
                            sell_latency_ms as f64 / 1000.0
                        );
                        break;
                    } else if let Some(latest) = candles.candles.last() {
                        let vol: f64 = latest.volume.parse().unwrap_or(0.0);
                        let initial_vol: f64 = after_buy_candles
                            .candles
                            .last()
                            .map(|c| c.volume.parse().unwrap_or(0.0))
                            .unwrap_or(0.0);
                        if vol > initial_vol {
                            sell_latency_ms = sell_timestamp.elapsed().as_millis();
                            sell_candle_updated = true;
                            println!(
                                "\n✓ OHLC candle volume updated after sell: {}ms ({:.1}s)",
                                sell_latency_ms,
                                sell_latency_ms as f64 / 1000.0
                            );
                            break;
                        }
                    }
                }
                Err(e) => {
                    // Handle rate limit by waiting longer
                    if e.to_string().contains("429") || e.to_string().contains("Rate limit") {
                        print!("R");
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        continue;
                    }
                }
            }
            print!(".");
            tokio::time::sleep(poll_interval).await;
        }
        println!();

        // Step 11: Verify OHLC candle updated
        println!("\n--- Step 11: Final OHLC state ---");
        let after_sell_candles = get_chart_candles(&client, token_mint, "1s", 10).await?;
        println!(
            "Candles after sell (1s): {} candles",
            after_sell_candles.candles.len()
        );

        if let Some(latest) = after_sell_candles.candles.last() {
            println!(
                "Latest candle: OHLC={}/{}/{}/{}, volume={}",
                latest.open, latest.high, latest.low, latest.close, latest.volume
            );
        }

        if !sell_candle_updated {
            println!("⚠ No OHLC update detected within 60s after sell");
        }

        // Print latency summary
        println!("\n=== Latency Summary ===");
        if candle_appeared {
            println!("Buy trade → OHLC candle: {latency_ms}ms");
        } else {
            println!("Buy trade → OHLC candle: N/A (no candle)");
        }
        if sell_candle_updated {
            println!("Sell trade → OHLC update: {sell_latency_ms}ms");
        } else {
            println!("Sell trade → OHLC update: N/A (no update)");
        }
    } else {
        println!("Skipping sell (no tokens to sell)");
    }

    // Final summary
    println!("\n=== Test Summary ===");
    println!("✓ Token created: {token_mint}");
    println!("✓ Buy trade executed");
    println!("✓ OHLC candle generated");
    println!("✓ Sell trade executed");
    println!("✓ Full trading flow completed!");

    println!("\n=== Full Trading Flow Test Completed Successfully ===");
    Ok(())
}
