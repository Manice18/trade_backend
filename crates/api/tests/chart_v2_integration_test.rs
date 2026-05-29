//! Integration tests for chart v2 endpoint (`/api/v2/chart/history`).
//!
//! These tests are intentionally ignored because they require a running local API server
//! plus prepared token policy/data fixtures.
//!
//! ## Prerequisites
//! - Local API server running at `localhost:3000`
//! - Postgres + Redis running
//! - Token policy fixtures populated for test tokens (`is_hot=true/false`)
//! - Optional fallback scenario: server configured so Solana Tracker is unavailable
//!
//! ## Environment variables
//! - `TEST_HOT_TOKEN_MINT`: hot token mint (expects internal source)
//! - `TEST_COLD_TOKEN_MINT`: cold token mint (expects solana_tracker source)
//! - `TEST_COLD_FALLBACK_TOKEN_MINT`: cold token mint with internal candles available

mod common;

use anyhow::{anyhow, Result};
use common::TestClient;
use rust_decimal::Decimal;
use serde::Deserialize;
use std::str::FromStr;

#[derive(Debug, Deserialize)]
struct ChartHistoryResponseV2 {
    token_mint: String,
    interval: String,
    interval_ms: i64,
    candles: Vec<Candle>,
    market_cap_usd: Option<String>,
    volume: String,
    volume_24h: Option<String>,
    ath_usd: Option<String>,
    source: String,
    as_of_ts: i64,
    freshness_ms: i64,
    stale: bool,
    quality: String,
}

#[derive(Debug, Deserialize)]
struct Candle {
    time: i64,
    open: String,
    high: String,
    low: String,
    close: String,
    volume: String,
}

#[derive(Debug, Deserialize)]
struct StreamNativeFixture {
    #[serde(rename = "rawTrades")]
    raw_trades: Vec<FixtureTrade>,
}

#[derive(Debug, Deserialize)]
struct FixtureTrade {
    side: String,
    #[serde(rename = "chartBefore")]
    chart_before: FixtureChart,
    #[serde(rename = "chartAfter")]
    chart_after: FixtureChart,
}

#[derive(Debug, Deserialize)]
struct FixtureChart {
    candles: Vec<Candle>,
}

async fn fetch_chart_v2(client: &TestClient, token_mint: &str) -> Result<ChartHistoryResponseV2> {
    let path = format!("/api/v2/chart/history?token_mint={token_mint}&interval=1m&limit=50");
    let response = client.get(&path).await?;
    if !response.status().is_success() {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(anyhow!("chart v2 request failed: {status} body={body}"));
    }

    let payload = response
        .json::<ChartHistoryResponseV2>()
        .await
        .map_err(|e| anyhow!("failed to parse chart v2 response: {e}"))?;

    if payload.source != "internal"
        && payload.source != "solana_tracker"
        && payload.source != "solana_tracker_http"
        && payload.source != "solana_tracker_stream"
    {
        return Err(anyhow!("unexpected source value: {}", payload.source));
    }
    if payload.quality != "ok" && payload.quality != "degraded" && payload.quality != "reconciling"
    {
        return Err(anyhow!("unexpected quality value: {}", payload.quality));
    }

    Ok(payload)
}

#[tokio::test]
#[ignore = "Requires local server and prepared hot token policy/data"]
async fn chart_v2_hot_token_prefers_internal_source() -> Result<()> {
    let token_mint = std::env::var("TEST_HOT_TOKEN_MINT")
        .map_err(|_| anyhow!("TEST_HOT_TOKEN_MINT must be set"))?;

    let client = TestClient::new();
    let payload = fetch_chart_v2(&client, &token_mint).await?;

    assert_eq!(payload.token_mint, token_mint);
    assert_eq!(payload.interval, "1m");
    assert_eq!(payload.interval_ms, 60_000);
    assert_eq!(payload.source, "internal");
    assert!(payload.as_of_ts > 0);
    assert!(payload.freshness_ms >= 0);
    let _: f64 = payload
        .volume
        .parse()
        .map_err(|_| anyhow!("invalid top-level volume"))?;
    if let Some(market_cap_usd) = &payload.market_cap_usd {
        let _: f64 = market_cap_usd
            .parse()
            .map_err(|_| anyhow!("invalid market_cap_usd"))?;
    }
    if let Some(ath_usd) = &payload.ath_usd {
        let _: f64 = ath_usd.parse().map_err(|_| anyhow!("invalid ath_usd"))?;
    }

    for candle in payload.candles {
        let _: f64 = candle.open.parse().map_err(|_| anyhow!("invalid open"))?;
        let _: f64 = candle.high.parse().map_err(|_| anyhow!("invalid high"))?;
        let _: f64 = candle.low.parse().map_err(|_| anyhow!("invalid low"))?;
        let _: f64 = candle.close.parse().map_err(|_| anyhow!("invalid close"))?;
        let _: f64 = candle
            .volume
            .parse()
            .map_err(|_| anyhow!("invalid volume"))?;
        assert!(candle.time > 0);
    }

    Ok(())
}

#[tokio::test]
#[ignore = "Requires local server and prepared cold token policy/data"]
async fn chart_v2_cold_token_prefers_solana_tracker_source() -> Result<()> {
    let token_mint = std::env::var("TEST_COLD_TOKEN_MINT")
        .map_err(|_| anyhow!("TEST_COLD_TOKEN_MINT must be set"))?;

    let client = TestClient::new();
    let payload = fetch_chart_v2(&client, &token_mint).await?;

    assert_eq!(payload.token_mint, token_mint);
    assert!(
        payload.source == "solana_tracker"
            || payload.source == "solana_tracker_http"
            || payload.source == "solana_tracker_stream"
    );

    Ok(())
}

#[tokio::test]
#[ignore = "Requires local server with Solana Tracker unavailable and cold token internal backup data"]
async fn chart_v2_cold_tracker_failure_falls_back_to_internal_degraded() -> Result<()> {
    let token_mint = std::env::var("TEST_COLD_FALLBACK_TOKEN_MINT")
        .map_err(|_| anyhow!("TEST_COLD_FALLBACK_TOKEN_MINT must be set"))?;

    let client = TestClient::new();
    let payload = fetch_chart_v2(&client, &token_mint).await?;

    assert_eq!(payload.token_mint, token_mint);
    assert_eq!(payload.source, "internal");
    assert!(payload.stale, "fallback response must be marked stale");
    assert_eq!(payload.quality, "degraded");

    Ok(())
}

#[test]
fn stream_native_buy_fixture_does_not_reverse_canonical_close() -> Result<()> {
    let fixture_path = format!(
        "{}/../../tests/load/ws_matrix_stm_devnet_fresh_5hff_20260324.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let fixture = std::fs::read_to_string(&fixture_path)
        .map_err(|e| anyhow!("failed to read fixture {fixture_path}: {e}"))?;
    let payload: StreamNativeFixture = serde_json::from_str(&fixture)
        .map_err(|e| anyhow!("failed to parse fixture {fixture_path}: {e}"))?;

    let mut checked_buys = 0usize;
    for trade in payload
        .raw_trades
        .iter()
        .filter(|trade| trade.side == "buy")
    {
        let before = trade
            .chart_before
            .candles
            .last()
            .ok_or_else(|| anyhow!("fixture buy trade missing chartBefore candle"))?;
        let after = trade
            .chart_after
            .candles
            .last()
            .ok_or_else(|| anyhow!("fixture buy trade missing chartAfter candle"))?;

        let before_close = Decimal::from_str(&before.close)
            .map_err(|e| anyhow!("invalid chartBefore close {}: {e}", before.close))?;
        let after_close = Decimal::from_str(&after.close)
            .map_err(|e| anyhow!("invalid chartAfter close {}: {e}", after.close))?;

        assert!(
            after_close >= before_close,
            "fixture buy close regressed: before={} after={}",
            before_close,
            after_close
        );
        checked_buys += 1;
    }

    assert!(checked_buys > 0, "fixture did not contain any buy trades");

    Ok(())
}

#[tokio::test]
#[ignore = "Requires local server, stream-native token fixture, and expected close env vars"]
async fn chart_v2_stream_native_latest_close_matches_expected_trade_price() -> Result<()> {
    let token_mint = std::env::var("TEST_STREAM_NATIVE_TOKEN_MINT")
        .map_err(|_| anyhow!("TEST_STREAM_NATIVE_TOKEN_MINT must be set"))?;
    let expected_close = Decimal::from_str(
        &std::env::var("TEST_STREAM_NATIVE_EXPECTED_LAST_CLOSE")
            .map_err(|_| anyhow!("TEST_STREAM_NATIVE_EXPECTED_LAST_CLOSE must be set"))?,
    )
    .map_err(|e| anyhow!("invalid TEST_STREAM_NATIVE_EXPECTED_LAST_CLOSE: {e}"))?;

    let client = TestClient::new();
    let payload = fetch_chart_v2(&client, &token_mint).await?;

    assert_eq!(payload.source, "internal");
    let latest = payload
        .candles
        .last()
        .ok_or_else(|| anyhow!("expected at least one candle"))?;
    let latest_close = Decimal::from_str(&latest.close)
        .map_err(|e| anyhow!("invalid latest close {}: {e}", latest.close))?;

    assert_eq!(latest_close, expected_close);

    Ok(())
}
