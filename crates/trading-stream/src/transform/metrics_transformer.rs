use crate::schema::trade_event::TradeEvent;
use cache::modules::aggregation_cache::{AggregationCache, CachedTokenMetrics};
use rust_decimal::Decimal;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::instrument;

/// Rolling window accumulator
#[derive(Debug, Clone, Default)]
struct WindowAccumulator {
    volume: Decimal,
    first_price: Option<Decimal>,
    last_price: Decimal,
    trade_count: u32,
}

pub struct MetricsTransformer {
    aggregation_cache: AggregationCache,
    /// (token_mint) -> { window_name -> accumulator }
    windows: Arc<RwLock<HashMap<String, HashMap<String, WindowAccumulator>>>>,
    sol_usd_price: Arc<RwLock<f64>>,
}

impl MetricsTransformer {
    pub fn new(aggregation_cache: AggregationCache) -> Self {
        Self {
            aggregation_cache,
            windows: Arc::new(RwLock::new(HashMap::new())),
            sol_usd_price: Arc::new(RwLock::new(140.0)), // Default
        }
    }

    pub async fn set_sol_usd_price(&self, price: f64) {
        *self.sol_usd_price.write().await = price;
    }

    #[instrument(skip(self, event), fields(token_mint = %event.token_mint))]
    pub async fn process(&self, event: &TradeEvent) -> anyhow::Result<CachedTokenMetrics> {
        let mut windows = self.windows.write().await;
        let token_windows = windows.entry(event.token_mint.clone()).or_default();

        // Update all windows
        for window in ["5m", "1h", "6h", "24h"] {
            let acc = token_windows.entry(window.to_string()).or_default();

            acc.volume += event.amount_sol;
            if acc.first_price.is_none() {
                acc.first_price = Some(event.price_sol);
            }
            acc.last_price = event.price_sol;
            acc.trade_count += 1;
        }

        // Calculate metrics
        let sol_usd = *self.sol_usd_price.read().await;

        let price_usd = event.price_sol.to_string().parse::<f64>().unwrap_or(0.0) * sol_usd;

        let metrics = CachedTokenMetrics {
            price_sol: event.price_sol.to_string(),
            price_usd: price_usd.to_string(),
            vol_5m: token_windows
                .get("5m")
                .map(|a| a.volume.to_string())
                .unwrap_or_default(),
            vol_1h: token_windows
                .get("1h")
                .map(|a| a.volume.to_string())
                .unwrap_or_default(),
            vol_6h: token_windows
                .get("6h")
                .map(|a| a.volume.to_string())
                .unwrap_or_default(),
            vol_24h: token_windows
                .get("24h")
                .map(|a| a.volume.to_string())
                .unwrap_or_default(),
            pnl_5m: self.calculate_pnl(token_windows.get("5m")),
            pnl_1h: self.calculate_pnl(token_windows.get("1h")),
            pnl_6h: self.calculate_pnl(token_windows.get("6h")),
            pnl_24h: self.calculate_pnl(token_windows.get("24h")),
            holders: 0, // Updated separately
            market_cap: event.market_cap.to_string(),
            bonding_progress: event.bonding_curve_progress.to_string(),
            updated_at: event.timestamp_ms,
        };

        drop(windows);

        self.aggregation_cache
            .set_token_metrics(&event.token_mint, &metrics)
            .await?;

        Ok(metrics)
    }

    fn calculate_pnl(&self, acc: Option<&WindowAccumulator>) -> String {
        match acc {
            Some(a) if a.first_price.is_some() => {
                let first = a.first_price.unwrap();
                if first.is_zero() {
                    "0".to_string()
                } else {
                    ((a.last_price - first) / first * Decimal::from(100)).to_string()
                }
            }
            _ => "0".to_string(),
        }
    }

    /// Reset windows periodically (call from scheduler)
    pub async fn reset_window(&self, window: &str) {
        let mut windows = self.windows.write().await;
        for token_windows in windows.values_mut() {
            token_windows.remove(window);
        }
    }
}
