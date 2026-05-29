use std::{collections::HashMap, sync::Arc};

use cache::{modules::aggregation_cache::CachedTokenMetrics, CacheClient, TradingCache};
use reqwest::Client;
use rust_decimal::prelude::ToPrimitive;

use crate::{
    services::{
        sol_price::get_sol_price_usd,
        solana_tracker_tokens::{
            fetch_exact_tracker_token, fetch_tracker_token_ath, SolanaTrackerAthRecord,
            SolanaTrackerTokenRecord,
        },
    },
    state::AppState,
};

#[derive(Debug, Clone, Copy)]
pub(crate) struct LatestTradeSnapshot {
    pub price_usd: Option<f64>,
    pub market_cap: Option<f64>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ResolvedMarketCap {
    pub market_cap: Option<f64>,
    pub market_cap_usd: Option<f64>,
    pub source: &'static str,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct LiveTokenDetailsOverride {
    pub price_sol: Option<f64>,
    pub price_usd: Option<f64>,
    pub market_cap_usd: Option<f64>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ChartSnapshotStats {
    pub market_cap_usd: Option<String>,
    pub ath_usd: Option<String>,
    pub volume_24h: Option<String>,
}

const TRACKER_TOKEN_LOOKUP_TIMEOUT_SECS: u64 = 4;

#[derive(Clone)]
pub(crate) struct TokenStatsResolver {
    cache_client: Option<Arc<CacheClient>>,
    trading_cache: Option<Arc<TradingCache>>,
    trade_indexing_queries: Option<db::TradeIndexingQueries>,
}

impl TokenStatsResolver {
    pub(crate) fn from_state(state: &AppState) -> Self {
        Self::from_parts(
            state.cache_client.clone(),
            state.trading_cache.clone(),
            Some(state.trade_indexing_queries.clone()),
        )
    }

    pub(crate) fn from_parts(
        cache_client: Option<Arc<CacheClient>>,
        trading_cache: Option<Arc<TradingCache>>,
        trade_indexing_queries: Option<db::TradeIndexingQueries>,
    ) -> Self {
        Self {
            cache_client,
            trading_cache,
            trade_indexing_queries,
        }
    }

    pub(crate) async fn get_sol_usd_price(&self, source: &str) -> f64 {
        get_sol_price_usd(self.cache_client.as_deref(), source).await
    }

    pub(crate) async fn load_live_token_details_override(
        &self,
        token_mint: &str,
    ) -> Option<LiveTokenDetailsOverride> {
        let trading_cache = self.trading_cache.as_ref()?;
        let details = trading_cache
            .get_token_details(token_mint)
            .await
            .ok()
            .flatten()?;
        let market_cap_usd = details.market_cap_usd.parse::<f64>().ok();

        Some(LiveTokenDetailsOverride {
            price_sol: details.price_sol.parse::<f64>().ok(),
            price_usd: details.price_usd.parse::<f64>().ok(),
            market_cap_usd,
        })
    }

    pub(crate) async fn load_latest_trade_snapshots(
        &self,
        token_mints: &[String],
        sol_usd_price: f64,
    ) -> HashMap<String, LatestTradeSnapshot> {
        let Some(trade_indexing_queries) = self.trade_indexing_queries.as_ref() else {
            return HashMap::new();
        };

        match trade_indexing_queries
            .get_latest_prices_batch(token_mints, sol_usd_price)
            .await
        {
            Ok(latest_prices) => latest_prices
                .into_iter()
                .map(|(token_mint, (_, price_usd, market_cap))| {
                    (
                        token_mint,
                        LatestTradeSnapshot {
                            price_usd: price_usd.to_f64(),
                            market_cap: market_cap.to_f64(),
                        },
                    )
                })
                .collect(),
            Err(error) => {
                tracing::warn!(error = %error, "Failed to load latest trade snapshots");
                HashMap::new()
            }
        }
    }

    async fn load_hot_store_token_metrics(&self, token_mint: &str) -> Option<CachedTokenMetrics> {
        let trading_cache = self.trading_cache.as_ref()?;
        match trading_cache.get_token_metrics(token_mint).await {
            Ok(metrics) => metrics,
            Err(error) => {
                tracing::warn!(token_mint = %token_mint, error = %error, "Failed to read hot-store token metrics");
                None
            }
        }
    }

    pub(crate) async fn get_hot_store_market_cap(&self, token_mint: &str) -> Option<f64> {
        let cached_metrics = self.load_hot_store_token_metrics(token_mint).await?;
        cached_metrics.market_cap.parse::<f64>().ok()
    }

    fn volume_24h_from_hot_store(cached_metrics: &CachedTokenMetrics) -> Option<String> {
        if cached_metrics.vol_24h.is_empty() {
            None
        } else {
            Some(cached_metrics.vol_24h.clone())
        }
    }

    async fn load_db_ath_usd(&self, token_mint: &str) -> Option<f64> {
        let trade_indexing_queries = self.trade_indexing_queries.as_ref()?;
        match trade_indexing_queries
            .get_token_details_metrics(token_mint)
            .await
        {
            Ok(metrics) => metrics.ath_usd.and_then(|value| value.to_f64()),
            Err(error) => {
                tracing::warn!(token_mint = %token_mint, error = %error, "Failed to load ATH USD");
                None
            }
        }
    }

    async fn load_tracker_token_ath(&self, token_mint: &str) -> Option<SolanaTrackerAthRecord> {
        let client = Client::builder()
            .timeout(std::time::Duration::from_secs(
                TRACKER_TOKEN_LOOKUP_TIMEOUT_SECS,
            ))
            .build()
            .ok()?;
        fetch_tracker_token_ath(&client, self.cache_client.as_deref(), token_mint).await
    }

    pub(crate) async fn get_ath_usd(
        &self,
        token_mint: &str,
        allow_tracker_fallback: bool,
    ) -> Option<f64> {
        if let Some(ath_usd) = self.load_db_ath_usd(token_mint).await {
            return Some(ath_usd);
        }

        if !allow_tracker_fallback {
            return None;
        }

        self.load_tracker_token_ath(token_mint)
            .await
            .and_then(|ath| ath.highest_price)
    }

    pub(crate) async fn get_headline_market_cap(&self, token_mint: &str) -> Option<f64> {
        let trade_indexing_queries = self.trade_indexing_queries.as_ref()?;
        match trade_indexing_queries
            .get_token_headline_metrics(&[token_mint.to_string()])
            .await
        {
            Ok(metrics) => metrics
                .into_iter()
                .next()
                .and_then(|metric| metric.market_cap.and_then(|value| value.to_f64())),
            Err(error) => {
                tracing::warn!(
                    token_mint = %token_mint,
                    error = %error,
                    "Failed to load headline market cap"
                );
                None
            }
        }
    }

    async fn load_tracker_token_lookup(
        &self,
        token_mint: &str,
    ) -> Option<SolanaTrackerTokenRecord> {
        let client = Client::builder()
            .timeout(std::time::Duration::from_secs(
                TRACKER_TOKEN_LOOKUP_TIMEOUT_SECS,
            ))
            .build()
            .ok()?;
        fetch_exact_tracker_token(&client, self.cache_client.as_deref(), token_mint).await
    }

    pub(crate) async fn resolve_chart_snapshot_stats(
        &self,
        token_mint: &str,
        sol_price_source: &str,
        allow_tracker_fallback: bool,
    ) -> ChartSnapshotStats {
        let sol_usd_price = self.get_sol_usd_price(sol_price_source).await;
        let headline_market_cap = self.get_headline_market_cap(token_mint).await;
        let latest_trade_market_cap = self
            .load_latest_trade_snapshots(&[token_mint.to_string()], sol_usd_price)
            .await
            .get(token_mint)
            .and_then(|snapshot| snapshot.market_cap);
        let hot_store_metrics = self.load_hot_store_token_metrics(token_mint).await;
        let hot_store_market_cap = hot_store_metrics
            .as_ref()
            .and_then(|metrics| metrics.market_cap.parse::<f64>().ok());
        let live_details = self.load_live_token_details_override(token_mint).await;
        let should_query_tracker = allow_tracker_fallback
            && normalize_market_cap_candidate(
                live_details.and_then(|details| details.market_cap_usd),
            )
            .is_none()
            && normalize_market_cap_candidate(headline_market_cap).is_none()
            && normalize_market_cap_candidate(latest_trade_market_cap).is_none()
            && normalize_market_cap_candidate(hot_store_market_cap).is_none();
        let tracker_market_cap_usd = if should_query_tracker {
            self.load_tracker_token_lookup(token_mint)
                .await
                .and_then(|token| token.market_cap_usd)
        } else {
            None
        };
        let resolved_market_cap = resolve_chart_snapshot_market_cap(
            live_details.and_then(|details| details.market_cap_usd),
            headline_market_cap,
            latest_trade_market_cap,
            hot_store_market_cap,
            tracker_market_cap_usd,
            sol_usd_price,
        );
        if allow_tracker_fallback
            && resolved_market_cap.market_cap_usd.is_none()
            && tracker_market_cap_usd.is_none()
        {
            tracing::debug!(
                token_mint = %token_mint,
                "External chart snapshot market cap unavailable after tracker fallback"
            );
        }

        ChartSnapshotStats {
            market_cap_usd: resolved_market_cap
                .market_cap_usd
                .map(|value| value.to_string()),
            ath_usd: self
                .get_ath_usd(token_mint, allow_tracker_fallback)
                .await
                .map(|value| value.to_string()),
            volume_24h: hot_store_metrics
                .as_ref()
                .and_then(Self::volume_24h_from_hot_store),
        }
    }
}

fn normalize_market_cap_candidate(value: Option<f64>) -> Option<f64> {
    value.filter(|v| v.is_finite() && *v > 0.0)
}

fn derive_market_cap_from_usd(value: Option<f64>, sol_usd_price: f64) -> Option<f64> {
    let value = normalize_market_cap_candidate(value)?;
    if !sol_usd_price.is_finite() || sol_usd_price <= 0.0 {
        return None;
    }

    Some(value / sol_usd_price)
}

pub(crate) fn resolve_market_cap(
    live_market_cap_usd: Option<f64>,
    headline_market_cap: Option<f64>,
    latest_trade_market_cap: Option<f64>,
    hot_store_market_cap: Option<f64>,
    sol_usd_price: f64,
) -> ResolvedMarketCap {
    if let Some(market_cap_usd) = normalize_market_cap_candidate(live_market_cap_usd) {
        return ResolvedMarketCap {
            market_cap: derive_market_cap_from_usd(Some(market_cap_usd), sol_usd_price),
            market_cap_usd: Some(market_cap_usd),
            source: "live_cache",
        };
    }

    let (market_cap, source) =
        if let Some(value) = normalize_market_cap_candidate(headline_market_cap) {
            (Some(value), "headline")
        } else if let Some(value) = normalize_market_cap_candidate(latest_trade_market_cap) {
            (Some(value), "latest_trade")
        } else if let Some(value) = normalize_market_cap_candidate(hot_store_market_cap) {
            (Some(value), "hot_store")
        } else {
            (None, "none")
        };

    ResolvedMarketCap {
        market_cap,
        market_cap_usd: market_cap.map(|mcap| mcap * sol_usd_price),
        source,
    }
}

pub(crate) fn resolve_chart_snapshot_market_cap(
    live_market_cap_usd: Option<f64>,
    headline_market_cap: Option<f64>,
    latest_trade_market_cap: Option<f64>,
    hot_store_market_cap: Option<f64>,
    tracker_market_cap_usd: Option<f64>,
    sol_usd_price: f64,
) -> ResolvedMarketCap {
    let resolved = resolve_market_cap(
        live_market_cap_usd,
        headline_market_cap,
        latest_trade_market_cap,
        hot_store_market_cap,
        sol_usd_price,
    );
    if resolved.market_cap_usd.is_some() {
        return resolved;
    }

    if let Some(market_cap_usd) = normalize_market_cap_candidate(tracker_market_cap_usd) {
        return ResolvedMarketCap {
            market_cap: derive_market_cap_from_usd(Some(market_cap_usd), sol_usd_price),
            market_cap_usd: Some(market_cap_usd),
            source: "tracker_lookup",
        };
    }

    resolved
}

#[cfg(test)]
mod tests {
    use super::{resolve_chart_snapshot_market_cap, resolve_market_cap};

    #[test]
    fn resolve_chart_snapshot_market_cap_prefers_tracker_when_local_sources_missing() {
        let resolved =
            resolve_chart_snapshot_market_cap(None, None, None, None, Some(1_725_000_000.0), 150.0);

        assert_eq!(resolved.market_cap_usd, Some(1_725_000_000.0));
        assert_eq!(resolved.market_cap, Some(11_500_000.0));
        assert_eq!(resolved.source, "tracker_lookup");
    }

    #[test]
    fn resolve_chart_snapshot_market_cap_keeps_local_precedence_over_tracker() {
        let resolved = resolve_chart_snapshot_market_cap(
            Some(1_250.0),
            Some(10.0),
            Some(20.0),
            Some(30.0),
            Some(1_725_000_000.0),
            100.0,
        );

        assert_eq!(resolved.market_cap_usd, Some(1_250.0));
        assert_eq!(resolved.market_cap, Some(12.5));
        assert_eq!(resolved.source, "live_cache");
    }

    #[test]
    fn resolve_chart_snapshot_market_cap_does_not_invent_tracker_market_cap() {
        let resolved = resolve_chart_snapshot_market_cap(None, None, None, None, None, 150.0);

        assert_eq!(resolved.market_cap_usd, None);
        assert_eq!(resolved.market_cap, None);
        assert_eq!(resolved.source, "none");
    }

    #[test]
    fn resolve_market_cap_uses_live_cache_before_derived_sources() {
        let resolved = resolve_market_cap(Some(900.0), Some(10.0), Some(20.0), Some(30.0), 100.0);

        assert_eq!(resolved.market_cap_usd, Some(900.0));
        assert_eq!(resolved.market_cap, Some(9.0));
        assert_eq!(resolved.source, "live_cache");
    }
}
