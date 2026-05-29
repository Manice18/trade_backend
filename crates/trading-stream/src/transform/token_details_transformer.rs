//! Token Details Transformer
//!
//! Batched transformer that coalesces token detail updates and publishes
//! them at most every 500ms per token. This prevents high-frequency floods
//! while keeping clients up-to-date with price, market cap, and 24h change.

use crate::schema::trade_event::TradeEvent;
use cache::modules::token_details_cache::{CachedTokenDetails, TokenDetailsCache};
use rust_decimal::Decimal;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::RwLock;
use tracing::{debug, info, instrument, warn};

/// Flush interval for fallback/public token details updates.
pub const TOKEN_DETAILS_FLUSH_INTERVAL_MS: u64 = 100;

/// In-memory accumulator for pending token details
#[derive(Debug, Clone)]
struct PendingTokenDetails {
    price_sol: Decimal,
    market_cap: Decimal,
    is_dirty: bool,
    last_update: Instant,
}

/// Cached 24h reference price (in-memory)
#[derive(Debug, Clone)]
struct PriceReference {
    price_sol_24h_ago: Decimal,
    fetched_at: Instant,
}

/// Token details transformer that batches updates for efficient publishing
pub struct TokenDetailsTransformer {
    token_details_cache: TokenDetailsCache,
    /// Current SOL/USD price (stored as Decimal to preserve precision)
    sol_usd_price: Arc<RwLock<Decimal>>,
    /// In-memory accumulator: token_mint -> latest details (dirty flag)
    pending_updates: HashMap<String, PendingTokenDetails>,
    /// Cached 24h reference prices (in-memory, refreshed from Redis)
    price_references: HashMap<String, PriceReference>,
    /// Cached ATH in USD by token, used to keep ATH monotonic in live updates.
    ath_usd_highs: HashMap<String, Decimal>,
}

impl TokenDetailsTransformer {
    pub fn new(token_details_cache: TokenDetailsCache) -> Self {
        Self {
            token_details_cache,
            sol_usd_price: Arc::new(RwLock::new(Decimal::from(140))), // Default SOL price
            pending_updates: HashMap::new(),
            price_references: HashMap::new(),
            ath_usd_highs: HashMap::new(),
        }
    }

    /// Set the current SOL/USD price (accepts Decimal for precision)
    pub async fn set_sol_usd_price(&self, price: Decimal) {
        *self.sol_usd_price.write().await = price;
    }

    /// Get the SOL/USD price lock for external updates
    pub fn sol_usd_price(&self) -> Arc<RwLock<Decimal>> {
        self.sol_usd_price.clone()
    }

    /// Process a trade event - updates in-memory accumulators without immediate publish
    #[instrument(skip(self, event), fields(token_mint = %event.token_mint))]
    pub fn process_trade(&mut self, event: &TradeEvent) {
        let entry = self
            .pending_updates
            .entry(event.token_mint.clone())
            .or_insert_with(|| PendingTokenDetails {
                price_sol: event.price_sol,
                market_cap: event.market_cap,
                is_dirty: false,
                last_update: Instant::now(),
            });

        // Update with latest price and market cap
        entry.price_sol = event.price_sol;
        entry.market_cap = event.market_cap;
        entry.is_dirty = true;
        entry.last_update = Instant::now();

        debug!(
            token_mint = %event.token_mint,
            price_sol = %event.price_sol,
            "Updated pending token details"
        );
    }

    /// Get or fetch 24h reference price from in-memory cache or Redis
    async fn get_or_fetch_price_reference(&mut self, token_mint: &str) -> Option<Decimal> {
        // Check in-memory cache first
        if let Some(reference) = self.price_references.get(token_mint) {
            // If not stale (< 60s old), use it
            if reference.fetched_at.elapsed().as_secs() < 60 {
                return Some(reference.price_sol_24h_ago);
            }
        }

        // Fetch from Redis
        match self
            .token_details_cache
            .get_price_reference(token_mint)
            .await
        {
            Ok(Some(redis_ref)) => {
                let price = redis_ref.price_sol_24h_ago.parse::<Decimal>().ok()?;
                // Cache in memory
                self.price_references.insert(
                    token_mint.to_string(),
                    PriceReference {
                        price_sol_24h_ago: price,
                        fetched_at: Instant::now(),
                    },
                );
                Some(price)
            }
            Ok(None) => {
                debug!(token_mint = %token_mint, "No 24h price reference found");
                None
            }
            Err(e) => {
                warn!(error = %e, token_mint = %token_mint, "Failed to fetch 24h price reference");
                None
            }
        }
    }

    /// Calculate price change percentage
    fn calculate_price_change_pct(current: Decimal, reference: Option<Decimal>) -> String {
        match reference {
            Some(ref_price) if !ref_price.is_zero() => {
                let change = ((current - ref_price) / ref_price) * Decimal::from(100);
                // Avoid "10.00" style strings for integer values (normalize removes trailing zeros).
                change.normalize().to_string()
            }
            _ => "0".to_string(),
        }
    }

    fn parse_cached_ath_usd(details: &CachedTokenDetails) -> Option<Decimal> {
        details
            .ath_usd
            .as_ref()
            .and_then(|value| value.parse::<Decimal>().ok())
            .filter(|value| *value > Decimal::ZERO)
    }

    fn resolve_next_ath_usd(previous_ath: Option<Decimal>, current_price_usd: Decimal) -> Decimal {
        match previous_ath {
            Some(previous) if previous > current_price_usd => previous,
            _ => current_price_usd,
        }
    }

    async fn get_or_fetch_ath_usd_baseline(&mut self, token_mint: &str) -> Option<Decimal> {
        if let Some(existing) = self.ath_usd_highs.get(token_mint) {
            return Some(*existing);
        }

        match self.token_details_cache.get(token_mint).await {
            Ok(Some(cached)) => {
                let parsed = Self::parse_cached_ath_usd(&cached);
                if let Some(value) = parsed {
                    self.ath_usd_highs.insert(token_mint.to_string(), value);
                }
                parsed
            }
            Ok(None) => None,
            Err(e) => {
                warn!(error = %e, token_mint = %token_mint, "Failed to fetch cached ATH baseline");
                None
            }
        }
    }

    /// Count of dirty token details pending flush
    pub fn pending_count(&self) -> usize {
        self.pending_updates.values().filter(|p| p.is_dirty).count()
    }

    /// Total accumulator count
    pub fn accumulator_count(&self) -> usize {
        self.pending_updates.len()
    }

    /// Flush all dirty token details to Redis and publish updates
    ///
    /// Returns the number of token details flushed
    pub async fn flush(&mut self) -> anyhow::Result<usize> {
        let start = Instant::now();
        let mut flushed = 0;

        let sol_usd = *self.sol_usd_price.read().await;

        // Collect dirty tokens
        let dirty_tokens: Vec<String> = self
            .pending_updates
            .iter()
            .filter(|(_, pending)| pending.is_dirty)
            .map(|(token_mint, _)| token_mint.clone())
            .collect();

        for token_mint in dirty_tokens {
            // Get the pending details
            let pending = match self.pending_updates.get(&token_mint) {
                Some(p) => p.clone(),
                None => continue,
            };

            // Get 24h reference price
            let price_ref = self.get_or_fetch_price_reference(&token_mint).await;

            // Calculate USD values (using Decimal for precision)
            let price_usd = pending.price_sol * sol_usd;
            let market_cap_usd = pending.market_cap * sol_usd;
            let baseline_ath = self.get_or_fetch_ath_usd_baseline(&token_mint).await;
            let ath_usd = Self::resolve_next_ath_usd(baseline_ath, price_usd);
            self.ath_usd_highs.insert(token_mint.clone(), ath_usd);

            // Calculate 24h price change
            let price_change_pct = Self::calculate_price_change_pct(pending.price_sol, price_ref);

            // Create cached details
            let details = CachedTokenDetails {
                token_mint: token_mint.clone(),
                price_sol: pending.price_sol.to_string(),
                price_usd: price_usd.to_string(),
                market_cap_usd: market_cap_usd.to_string(),
                ath_usd: Some(ath_usd.to_string()),
                price_change_pct_24h: price_change_pct,
                updated_at: chrono::Utc::now().timestamp_millis(),
            };

            // Publish to Redis and WebSocket subscribers
            if let Err(e) = self.token_details_cache.set_and_publish(&details).await {
                warn!(
                    error = %e,
                    token_mint = %token_mint,
                    "Failed to publish token details"
                );
                continue;
            }

            // Mark as clean
            if let Some(entry) = self.pending_updates.get_mut(&token_mint) {
                entry.is_dirty = false;
            }

            flushed += 1;
        }

        let elapsed = start.elapsed();
        if flushed > 0 {
            debug!(
                flushed,
                elapsed_ms = elapsed.as_millis(),
                "Flushed token details to Redis"
            );

            // Log metrics for observability
            tracing::info!(
                target: "token_details_metrics",
                flush_latency_ms = elapsed.as_millis() as u64,
                tokens_flushed = flushed,
                "token_details.batch_flush"
            );
        }

        Ok(flushed)
    }

    /// Periodic cleanup of stale token details (for tokens with no recent activity)
    pub fn cleanup_stale(&mut self, max_age_secs: u64) {
        let before = self.pending_updates.len();
        self.pending_updates
            .retain(|_, pending| pending.last_update.elapsed().as_secs() < max_age_secs);
        let after = self.pending_updates.len();
        self.ath_usd_highs
            .retain(|token_mint, _| self.pending_updates.contains_key(token_mint));

        if before != after {
            info!(
                removed = before - after,
                remaining = after,
                "Cleaned up stale token details accumulators"
            );
        }
    }

    /// Clean up stale price references
    pub fn cleanup_price_references(&mut self, max_age_secs: u64) {
        let before = self.price_references.len();
        self.price_references
            .retain(|_, reference| reference.fetched_at.elapsed().as_secs() < max_age_secs);
        let after = self.price_references.len();

        if before != after {
            debug!(
                removed = before - after,
                remaining = after,
                "Cleaned up stale price references"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn test_calculate_price_change_pct() {
        // 10% increase
        let result =
            TokenDetailsTransformer::calculate_price_change_pct(dec!(1.1), Some(dec!(1.0)));
        assert_eq!(result, "10");

        // 50% decrease
        let result =
            TokenDetailsTransformer::calculate_price_change_pct(dec!(0.5), Some(dec!(1.0)));
        assert_eq!(result, "-50");

        // No reference
        let result = TokenDetailsTransformer::calculate_price_change_pct(dec!(1.0), None);
        assert_eq!(result, "0");

        // Zero reference
        let result = TokenDetailsTransformer::calculate_price_change_pct(dec!(1.0), Some(dec!(0)));
        assert_eq!(result, "0");
    }

    #[test]
    fn ath_initializes_from_current_when_no_baseline() {
        let current = dec!(1.23);
        let ath = TokenDetailsTransformer::resolve_next_ath_usd(None, current);
        assert_eq!(ath, dec!(1.23));
    }

    #[test]
    fn ath_is_monotonic_across_updates() {
        let first = TokenDetailsTransformer::resolve_next_ath_usd(None, dec!(1.20));
        let second = TokenDetailsTransformer::resolve_next_ath_usd(Some(first), dec!(1.15));
        let third = TokenDetailsTransformer::resolve_next_ath_usd(Some(second), dec!(1.35));
        assert_eq!(first, dec!(1.20));
        assert_eq!(second, dec!(1.20));
        assert_eq!(third, dec!(1.35));
    }

    #[test]
    fn ath_does_not_decrease_when_price_drops() {
        let ath = TokenDetailsTransformer::resolve_next_ath_usd(Some(dec!(2.50)), dec!(2.10));
        assert_eq!(ath, dec!(2.50));
    }

    #[test]
    fn ath_baseline_from_cached_payload_is_respected() {
        let cached = CachedTokenDetails {
            token_mint: "mint".to_string(),
            price_sol: "0.001".to_string(),
            price_usd: "0.2".to_string(),
            market_cap_usd: "2000".to_string(),
            ath_usd: Some("0.75".to_string()),
            price_change_pct_24h: "0".to_string(),
            updated_at: 123,
        };
        let baseline = TokenDetailsTransformer::parse_cached_ath_usd(&cached);
        let ath = TokenDetailsTransformer::resolve_next_ath_usd(baseline, dec!(0.70));
        assert_eq!(ath, dec!(0.75));
    }
}
