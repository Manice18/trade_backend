use cache::CacheClient;

use crate::metrics::{sol_price_metrics, SolPriceMetrics};
use crate::runtime_config::runtime_config;

const SOL_PRICE_CACHE_KEY: &str = "solana:price";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SolPriceReadOutcome {
    Hit,
    Miss,
    ParseError,
    CacheError,
    CacheUnavailable,
}

fn classify_error(error: &str) -> SolPriceReadOutcome {
    let normalized = error.to_ascii_lowercase();
    if normalized.contains("invalid")
        || normalized.contains("expected")
        || normalized.contains("serde")
        || normalized.contains("json")
    {
        SolPriceReadOutcome::ParseError
    } else {
        SolPriceReadOutcome::CacheError
    }
}

fn fallback_reason(outcome: SolPriceReadOutcome) -> Option<&'static str> {
    match outcome {
        SolPriceReadOutcome::Hit => None,
        SolPriceReadOutcome::Miss => Some("cache_miss"),
        SolPriceReadOutcome::ParseError => Some("parse_error"),
        SolPriceReadOutcome::CacheError => Some("cache_error"),
        SolPriceReadOutcome::CacheUnavailable => Some("cache_unavailable"),
    }
}

fn resolve_price(
    outcome: SolPriceReadOutcome,
    value: Option<f64>,
    fallback_usd: f64,
    context: &str,
    metrics: &SolPriceMetrics,
    error: Option<&str>,
) -> f64 {
    metrics.record_read();

    if matches!(outcome, SolPriceReadOutcome::Hit) {
        metrics.record_cache_hit();
        return value.unwrap_or(fallback_usd);
    }

    let reason = fallback_reason(outcome).unwrap_or("cache_error");
    metrics.record_fallback_reason(reason);

    match error {
        Some(err) => tracing::warn!(
            reason = reason,
            context = context,
            fallback_price = fallback_usd,
            error = %err,
            "SOL/USD fallback used"
        ),
        None => tracing::warn!(
            reason = reason,
            context = context,
            fallback_price = fallback_usd,
            "SOL/USD fallback used"
        ),
    }

    fallback_usd
}

pub async fn get_sol_price_usd(cache_client: Option<&CacheClient>, context: &str) -> f64 {
    let fallback_usd = runtime_config().sol_price.fallback_usd;
    let metrics = sol_price_metrics();

    let Some(cache) = cache_client else {
        return resolve_price(
            SolPriceReadOutcome::CacheUnavailable,
            None,
            fallback_usd,
            context,
            metrics,
            None,
        );
    };

    match cache.get::<f64>(SOL_PRICE_CACHE_KEY).await {
        Ok(Some(price)) => resolve_price(
            SolPriceReadOutcome::Hit,
            Some(price),
            fallback_usd,
            context,
            metrics,
            None,
        ),
        Ok(None) => resolve_price(
            SolPriceReadOutcome::Miss,
            None,
            fallback_usd,
            context,
            metrics,
            None,
        ),
        Err(error) => {
            let message = error.to_string();
            let outcome = classify_error(&message);
            resolve_price(
                outcome,
                None,
                fallback_usd,
                context,
                metrics,
                Some(&message),
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{resolve_price, SolPriceReadOutcome};
    use crate::metrics::SolPriceMetrics;

    #[test]
    fn cache_hit_returns_cached_value() {
        let metrics = SolPriceMetrics::new();
        let price = resolve_price(
            SolPriceReadOutcome::Hit,
            Some(152.25),
            140.0,
            "test",
            &metrics,
            None,
        );

        assert_eq!(price, 152.25);
        assert_eq!(metrics.fallback_reason_count("cache_miss"), 0);
        assert_eq!(metrics.fallback_reason_count("cache_error"), 0);
        assert_eq!(metrics.fallback_reason_count("parse_error"), 0);
        assert_eq!(metrics.fallback_reason_count("cache_unavailable"), 0);
    }

    #[test]
    fn cache_miss_uses_fallback_and_tracks_reason() {
        let metrics = SolPriceMetrics::new();
        let price = resolve_price(
            SolPriceReadOutcome::Miss,
            None,
            140.0,
            "test",
            &metrics,
            None,
        );

        assert_eq!(price, 140.0);
        assert_eq!(metrics.fallback_reason_count("cache_miss"), 1);
    }

    #[test]
    fn parse_error_uses_fallback_and_tracks_reason() {
        let metrics = SolPriceMetrics::new();
        let price = resolve_price(
            SolPriceReadOutcome::ParseError,
            None,
            140.0,
            "test",
            &metrics,
            Some("invalid type: string"),
        );

        assert_eq!(price, 140.0);
        assert_eq!(metrics.fallback_reason_count("parse_error"), 1);
    }

    #[test]
    fn cache_error_uses_fallback_and_tracks_reason() {
        let metrics = SolPriceMetrics::new();
        let price = resolve_price(
            SolPriceReadOutcome::CacheError,
            None,
            140.0,
            "test",
            &metrics,
            Some("connection refused"),
        );

        assert_eq!(price, 140.0);
        assert_eq!(metrics.fallback_reason_count("cache_error"), 1);
    }

    #[test]
    fn cache_unavailable_uses_fallback_and_tracks_reason() {
        let metrics = SolPriceMetrics::new();
        let price = resolve_price(
            SolPriceReadOutcome::CacheUnavailable,
            None,
            140.0,
            "test",
            &metrics,
            None,
        );

        assert_eq!(price, 140.0);
        assert_eq!(metrics.fallback_reason_count("cache_unavailable"), 1);
    }
}
