use shared::types::{WalletPortfolioChartCandle, WalletPortfolioChartData, WalletPortfolioData};
use shared::{AppError, Result};
use uuid::Uuid;

use crate::services::asset_mints::USDC_DECIMALS;
use crate::services::clickhouse::{ClickHouseClient, UserPortfolioSnapshotV2Row};

pub const WALLET_PORTFOLIO_WINDOWS: [&str; 5] = ["24h", "1W", "1M", "6M", "ALL"];

pub fn is_supported_wallet_portfolio_window(window: &str) -> bool {
    WALLET_PORTFOLIO_WINDOWS.contains(&window)
}

pub async fn fetch_wallet_portfolio_snapshot_data(
    clickhouse: &ClickHouseClient,
    user_id: Uuid,
) -> Result<Option<WalletPortfolioData>> {
    let latest = clickhouse
        .fetch_user_latest_portfolio_snapshot(user_id)
        .await?;
    Ok(latest.map(wallet_portfolio_data_from_snapshot))
}

pub async fn fetch_wallet_portfolio_chart_data(
    clickhouse: &ClickHouseClient,
    user_id: Uuid,
    window: &str,
) -> Result<Option<WalletPortfolioChartData>> {
    let latest = match clickhouse
        .fetch_user_latest_portfolio_snapshot(user_id)
        .await?
    {
        Some(latest) => latest,
        None => return Ok(None),
    };

    let from_bucket_ts = ClickHouseClient::portfolio_window_range_ms(latest.bucket_ts, window)
        .ok_or_else(|| {
            AppError::BadRequest(format!("Unsupported wallet portfolio window: {window}"))
        })?;

    let rows = clickhouse
        .fetch_user_portfolio_snapshots_in_range(user_id, from_bucket_ts, latest.bucket_ts)
        .await?;

    Ok(Some(build_wallet_portfolio_chart_data(
        window.to_string(),
        latest.bucket_ts,
        rows,
    )))
}

pub fn wallet_portfolio_data_from_snapshot(
    snapshot: UserPortfolioSnapshotV2Row,
) -> WalletPortfolioData {
    WalletPortfolioData {
        portfolio_value_usd: format!("{:.2}", snapshot.portfolio_value_usd),
        sol_holding_usd: format!("{:.2}", snapshot.sol_value_usd),
        token_holding_usd: format!("{:.2}", snapshot.token_value_usd),
        usdc_balance: format!("{:.*}", usize::from(USDC_DECIMALS), snapshot.usdc_balance),
        as_of_bucket_ts_ms: snapshot.bucket_ts,
    }
}

pub fn build_wallet_portfolio_chart_data(
    window: String,
    as_of_bucket_ts: i64,
    rows: Vec<UserPortfolioSnapshotV2Row>,
) -> WalletPortfolioChartData {
    let mut candles = Vec::with_capacity(rows.len());
    let mut prev_close: Option<f64> = None;
    let usdc_balance = rows.last().map(|row| row.usdc_balance).unwrap_or_default();

    for row in rows {
        let close = row.portfolio_value_usd;
        let (open, high, low) = if let Some(previous_close) = prev_close {
            (
                previous_close,
                previous_close.max(close),
                previous_close.min(close),
            )
        } else {
            (close, close, close)
        };

        prev_close = Some(close);
        candles.push(WalletPortfolioChartCandle {
            bucket_ts: row.bucket_ts,
            open: format!("{:.2}", open),
            high: format!("{:.2}", high),
            low: format!("{:.2}", low),
            close: format!("{:.2}", close),
        });
    }

    WalletPortfolioChartData {
        window,
        usdc_balance: format!("{:.*}", usize::from(USDC_DECIMALS), usdc_balance),
        as_of_bucket_ts,
        series_start_bucket_ts: candles.first().map(|candle| candle.bucket_ts),
        candles,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(bucket_ts: i64, portfolio_value_usd: f64) -> UserPortfolioSnapshotV2Row {
        UserPortfolioSnapshotV2Row {
            user_id: Uuid::nil(),
            wallet_address: "wallet".to_string(),
            bucket_ts,
            portfolio_value_usd,
            sol_usd_price: 120.0,
            sol_value_usd: 20.0,
            token_value_usd: 10.0,
            usdc_balance: 12.345678,
            source: "test".to_string(),
            ingest_ts_ms: bucket_ts + 1,
        }
    }

    #[test]
    fn builds_empty_chart_series() {
        let data = build_wallet_portfolio_chart_data("24h".to_string(), 123, Vec::new());
        assert_eq!(data.window, "24h");
        assert_eq!(data.usdc_balance, "0.000000");
        assert_eq!(data.as_of_bucket_ts, 123);
        assert_eq!(data.series_start_bucket_ts, None);
        assert!(data.candles.is_empty());
    }

    #[test]
    fn builds_single_candle_from_single_snapshot() {
        let data =
            build_wallet_portfolio_chart_data("24h".to_string(), 1000, vec![row(1000, 42.5)]);
        assert_eq!(data.usdc_balance, "12.345678");
        assert_eq!(data.series_start_bucket_ts, Some(1000));
        assert_eq!(data.candles.len(), 1);
        assert_eq!(data.candles[0].bucket_ts, 1000);
        assert_eq!(data.candles[0].open, "42.50");
        assert_eq!(data.candles[0].high, "42.50");
        assert_eq!(data.candles[0].low, "42.50");
        assert_eq!(data.candles[0].close, "42.50");
    }

    #[test]
    fn builds_ordered_hourly_chart_candles_from_snapshot_series() {
        let data = build_wallet_portfolio_chart_data(
            "24h".to_string(),
            3000,
            vec![row(1000, 10.0), row(2000, 14.0), row(3000, 12.0)],
        );

        assert_eq!(data.usdc_balance, "12.345678");
        assert_eq!(data.series_start_bucket_ts, Some(1000));
        assert_eq!(data.candles.len(), 3);
        assert_eq!(data.candles[0].bucket_ts, 1000);
        assert_eq!(data.candles[0].open, "10.00");
        assert_eq!(data.candles[1].bucket_ts, 2000);
        assert_eq!(data.candles[1].open, "10.00");
        assert_eq!(data.candles[1].high, "14.00");
        assert_eq!(data.candles[1].low, "10.00");
        assert_eq!(data.candles[1].close, "14.00");
        assert_eq!(data.candles[2].bucket_ts, 3000);
        assert_eq!(data.candles[2].open, "14.00");
        assert_eq!(data.candles[2].high, "14.00");
        assert_eq!(data.candles[2].low, "12.00");
        assert_eq!(data.candles[2].close, "12.00");
    }

    #[test]
    fn validates_supported_windows() {
        assert!(is_supported_wallet_portfolio_window("24h"));
        assert!(is_supported_wallet_portfolio_window("1W"));
        assert!(is_supported_wallet_portfolio_window("1M"));
        assert!(is_supported_wallet_portfolio_window("6M"));
        assert!(is_supported_wallet_portfolio_window("ALL"));
        assert!(!is_supported_wallet_portfolio_window("7D"));
    }

    #[test]
    fn wallet_portfolio_snapshot_formats_usdc_balance() {
        let data = wallet_portfolio_data_from_snapshot(row(1000, 42.5));
        assert_eq!(data.usdc_balance, "12.345678");
    }
}
