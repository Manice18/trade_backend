use crate::schema::trade_event::TradeEvent;
use cache::modules::aggregation_cache::AggregationCache;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::instrument;

pub struct TrendingTransformer {
    aggregation_cache: AggregationCache,
    /// (timeframe) -> { token_mint -> volume_usd }
    volumes: Arc<RwLock<HashMap<String, HashMap<String, f64>>>>,
    sol_usd_price: Arc<RwLock<f64>>,
}

impl TrendingTransformer {
    pub fn new(aggregation_cache: AggregationCache) -> Self {
        Self {
            aggregation_cache,
            volumes: Arc::new(RwLock::new(HashMap::new())),
            sol_usd_price: Arc::new(RwLock::new(140.0)),
        }
    }

    pub async fn set_sol_usd_price(&self, price: f64) {
        *self.sol_usd_price.write().await = price;
    }

    #[instrument(skip(self, event), fields(token_mint = %event.token_mint))]
    pub async fn process(&self, event: &TradeEvent) -> anyhow::Result<()> {
        let sol_usd = *self.sol_usd_price.read().await;
        let volume_usd = event.amount_sol.to_string().parse::<f64>().unwrap_or(0.0) * sol_usd;

        let mut volumes = self.volumes.write().await;

        // Update all timeframes
        for timeframe in ["1h", "6h", "24h"] {
            let tf_volumes = volumes.entry(timeframe.to_string()).or_default();

            *tf_volumes.entry(event.token_mint.clone()).or_insert(0.0) += volume_usd;
        }

        drop(volumes);

        // Batch flush to Redis (debounced in production)
        self.flush_trending().await?;

        Ok(())
    }

    /// Flush all trending data to Redis
    pub async fn flush_trending(&self) -> anyhow::Result<()> {
        let volumes = self.volumes.read().await;

        for (timeframe, tf_volumes) in volumes.iter() {
            let updates: Vec<(String, f64)> =
                tf_volumes.iter().map(|(k, v)| (k.clone(), *v)).collect();

            self.aggregation_cache
                .batch_update_trending(timeframe, &updates)
                .await?;
        }

        Ok(())
    }

    /// Reset a timeframe (call from scheduler)
    pub async fn reset_timeframe(&self, timeframe: &str) {
        let mut volumes = self.volumes.write().await;
        volumes.remove(timeframe);
    }
}
