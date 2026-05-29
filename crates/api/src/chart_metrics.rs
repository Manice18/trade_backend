//! Chart API metrics for Prometheus monitoring
//!
//! Provides metrics for chart queries, WebSocket connections, and latency tracking.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::RwLock;

/// Maximum number of latency samples to keep for percentile calculation
const MAX_LATENCY_SAMPLES: usize = 1000;

/// Chart API metrics collector
#[derive(Default)]
pub struct ChartMetrics {
    // Query metrics
    queries_total: AtomicU64,
    queries_by_interval: RwLock<HashMap<String, u64>>,
    cache_hits: AtomicU64,
    cache_misses: AtomicU64,
    query_errors: AtomicU64,
    candles_returned_total: AtomicU64,

    // WebSocket metrics
    websocket_connections_active: AtomicU64,
    websocket_connections_opened: AtomicU64,
    websocket_connections_closed: AtomicU64,
    websocket_messages_sent: AtomicU64,

    // Latency samples for percentile calculation
    query_latencies_ms: RwLock<Vec<f64>>,

    // v2 chart source and quality metrics
    v2_source_responses: RwLock<HashMap<String, u64>>,
    v2_quality_responses: RwLock<HashMap<String, u64>>,
    v2_source_errors: RwLock<HashMap<String, u64>>,
    v2_source_error_classes: RwLock<HashMap<String, u64>>,
    v2_source_fallbacks: RwLock<HashMap<String, u64>>,
    v2_internal_history_sources: RwLock<HashMap<String, u64>>,
    v2_stale_responses: AtomicU64,
    v2_drift_detections: AtomicU64,
    v2_last_freshness_age_ms: AtomicU64,
    external_live_tokens: AtomicU64,
    external_pinned_majors: AtomicU64,
    external_dynamic_cap_usage: AtomicU64,
    external_live_messages_total: AtomicU64,
    external_live_sessions_started_total: AtomicU64,
    external_live_immediate_closes_total: AtomicU64,
}

impl ChartMetrics {
    /// Create a new ChartMetrics instance
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a chart query
    pub async fn record_query(
        &self,
        interval: &str,
        cache_hit: bool,
        latency_ms: f64,
        candles_count: usize,
    ) {
        self.queries_total.fetch_add(1, Ordering::Relaxed);

        // Track by interval
        {
            let mut by_interval = self.queries_by_interval.write().await;
            *by_interval.entry(interval.to_string()).or_insert(0) += 1;
        }

        // Track cache status
        if cache_hit {
            self.cache_hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.cache_misses.fetch_add(1, Ordering::Relaxed);
        }

        // Track candles returned
        self.candles_returned_total
            .fetch_add(candles_count as u64, Ordering::Relaxed);

        // Record latency sample
        {
            let mut latencies = self.query_latencies_ms.write().await;
            if latencies.len() >= MAX_LATENCY_SAMPLES {
                latencies.remove(0);
            }
            latencies.push(latency_ms);
        }
    }

    /// Record a query error
    pub fn record_query_error(&self) {
        self.query_errors.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a WebSocket connection opened
    pub fn record_websocket_opened(&self) -> u64 {
        self.websocket_connections_opened
            .fetch_add(1, Ordering::Relaxed);
        self.websocket_connections_active
            .fetch_add(1, Ordering::Relaxed)
            + 1
    }

    /// Record a WebSocket connection closed
    pub fn record_websocket_closed(&self) -> u64 {
        self.websocket_connections_closed
            .fetch_add(1, Ordering::Relaxed);
        self.websocket_connections_active
            .fetch_sub(1, Ordering::Relaxed)
            .saturating_sub(1)
    }

    /// Record a WebSocket message sent
    pub fn record_websocket_message_sent(&self) {
        self.websocket_messages_sent.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_v2_stale_response(&self) {
        self.v2_stale_responses.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_v2_drift_detection(&self) {
        self.v2_drift_detections.fetch_add(1, Ordering::Relaxed);
    }

    pub fn set_v2_freshness_age_ms(&self, value: u64) {
        self.v2_last_freshness_age_ms
            .store(value, Ordering::Relaxed);
    }

    pub fn set_external_live_token_count(&self, value: u64) {
        self.external_live_tokens.store(value, Ordering::Relaxed);
    }

    pub fn set_external_pinned_major_count(&self, value: u64) {
        self.external_pinned_majors.store(value, Ordering::Relaxed);
    }

    pub fn set_external_dynamic_cap_usage(&self, value: u64) {
        self.external_dynamic_cap_usage
            .store(value, Ordering::Relaxed);
    }

    pub fn record_external_live_message(&self) {
        self.external_live_messages_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_external_live_session_started(&self) {
        self.external_live_sessions_started_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_external_live_immediate_close(&self) {
        self.external_live_immediate_closes_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub async fn record_v2_source_error(&self, source: &str) {
        let mut errors = self.v2_source_errors.write().await;
        *errors.entry(source.to_string()).or_insert(0) += 1;
    }

    pub async fn record_v2_source_error_class(&self, source: &str, class: &str) {
        let mut errors = self.v2_source_error_classes.write().await;
        let key = format!("{source}:{class}");
        *errors.entry(key).or_insert(0) += 1;
    }

    pub async fn record_v2_source_fallback(&self, primary: &str, fallback: &str) {
        let key = format!("{primary}->{fallback}");
        let mut fallbacks = self.v2_source_fallbacks.write().await;
        *fallbacks.entry(key).or_insert(0) += 1;
    }

    pub async fn record_v2_internal_history_source(&self, source: &str) {
        let mut history_sources = self.v2_internal_history_sources.write().await;
        *history_sources.entry(source.to_string()).or_insert(0) += 1;
    }

    pub async fn record_v2_source_response(&self, source: &str, quality: &str) {
        {
            let mut by_source = self.v2_source_responses.write().await;
            *by_source.entry(source.to_string()).or_insert(0) += 1;
        }
        let mut by_quality = self.v2_quality_responses.write().await;
        *by_quality.entry(quality.to_string()).or_insert(0) += 1;
    }

    /// Get current active WebSocket connections
    #[cfg(test)]
    pub fn get_active_websocket_connections(&self) -> u64 {
        self.websocket_connections_active.load(Ordering::Relaxed)
    }

    /// Calculate latency percentiles
    async fn calculate_percentiles(&self) -> (f64, f64, f64) {
        let latencies = self.query_latencies_ms.read().await;
        if latencies.is_empty() {
            return (0.0, 0.0, 0.0);
        }

        let mut sorted: Vec<f64> = latencies.clone();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));

        let len = sorted.len();
        let p50 = sorted[len * 50 / 100];
        let p95 = sorted[len * 95 / 100];
        let p99 = sorted[len * 99 / 100];

        (p50, p95, p99)
    }

    /// Export metrics in Prometheus format
    pub async fn export_prometheus(&self) -> String {
        let mut output = String::new();

        // Chart query metrics
        output.push_str("\n# HELP chart_queries_total Total number of chart API queries\n");
        output.push_str("# TYPE chart_queries_total counter\n");
        output.push_str(&format!(
            "chart_queries_total {}\n",
            self.queries_total.load(Ordering::Relaxed)
        ));

        // Queries by interval
        output.push_str("\n# HELP chart_queries_by_interval Chart queries by interval\n");
        output.push_str("# TYPE chart_queries_by_interval counter\n");
        {
            let by_interval = self.queries_by_interval.read().await;
            for (interval, count) in by_interval.iter() {
                output.push_str(&format!(
                    "chart_queries_by_interval{{interval=\"{interval}\"}} {count}\n"
                ));
            }
        }

        // Cache metrics
        output.push_str("\n# HELP chart_cache_hits Total cache hits\n");
        output.push_str("# TYPE chart_cache_hits counter\n");
        output.push_str(&format!(
            "chart_cache_hits {}\n",
            self.cache_hits.load(Ordering::Relaxed)
        ));

        output.push_str("\n# HELP chart_cache_misses Total cache misses\n");
        output.push_str("# TYPE chart_cache_misses counter\n");
        output.push_str(&format!(
            "chart_cache_misses {}\n",
            self.cache_misses.load(Ordering::Relaxed)
        ));

        // Query errors
        output.push_str("\n# HELP chart_query_errors Total query errors\n");
        output.push_str("# TYPE chart_query_errors counter\n");
        output.push_str(&format!(
            "chart_query_errors {}\n",
            self.query_errors.load(Ordering::Relaxed)
        ));

        // Candles returned
        output.push_str("\n# HELP chart_candles_returned_total Total candles returned\n");
        output.push_str("# TYPE chart_candles_returned_total counter\n");
        output.push_str(&format!(
            "chart_candles_returned_total {}\n",
            self.candles_returned_total.load(Ordering::Relaxed)
        ));

        // Latency percentiles
        let (p50, p95, p99) = self.calculate_percentiles().await;
        output.push_str("\n# HELP chart_query_latency_ms Query latency in milliseconds\n");
        output.push_str("# TYPE chart_query_latency_ms gauge\n");
        output.push_str(&format!(
            "chart_query_latency_ms{{quantile=\"0.5\"}} {p50:.2}\n"
        ));
        output.push_str(&format!(
            "chart_query_latency_ms{{quantile=\"0.95\"}} {p95:.2}\n"
        ));
        output.push_str(&format!(
            "chart_query_latency_ms{{quantile=\"0.99\"}} {p99:.2}\n"
        ));

        output.push_str("\n# HELP chart_v2_freshness_age_ms Freshness age of the most recent v2 chart response in milliseconds\n");
        output.push_str("# TYPE chart_v2_freshness_age_ms gauge\n");
        output.push_str(&format!(
            "chart_v2_freshness_age_ms {}\n",
            self.v2_last_freshness_age_ms.load(Ordering::Relaxed)
        ));

        // WebSocket metrics
        output
            .push_str("\n# HELP chart_websocket_connections_active Active WebSocket connections\n");
        output.push_str("# TYPE chart_websocket_connections_active gauge\n");
        output.push_str(&format!(
            "chart_websocket_connections_active {}\n",
            self.websocket_connections_active.load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP chart_websocket_connections_opened Total WebSocket connections opened\n",
        );
        output.push_str("# TYPE chart_websocket_connections_opened counter\n");
        output.push_str(&format!(
            "chart_websocket_connections_opened {}\n",
            self.websocket_connections_opened.load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP chart_websocket_connections_closed Total WebSocket connections closed\n",
        );
        output.push_str("# TYPE chart_websocket_connections_closed counter\n");
        output.push_str(&format!(
            "chart_websocket_connections_closed {}\n",
            self.websocket_connections_closed.load(Ordering::Relaxed)
        ));

        output.push_str("\n# HELP chart_websocket_messages_sent Total WebSocket messages sent\n");
        output.push_str("# TYPE chart_websocket_messages_sent counter\n");
        output.push_str(&format!(
            "chart_websocket_messages_sent {}\n",
            self.websocket_messages_sent.load(Ordering::Relaxed)
        ));

        output.push_str("\n# HELP chart_v2_source_responses_total Chart v2 responses by source\n");
        output.push_str("# TYPE chart_v2_source_responses_total counter\n");
        {
            let by_source = self.v2_source_responses.read().await;
            for (source, count) in by_source.iter() {
                output.push_str(&format!(
                    "chart_v2_source_responses_total{{source=\"{source}\"}} {count}\n"
                ));
            }
        }

        output
            .push_str("\n# HELP chart_v2_quality_responses_total Chart v2 responses by quality\n");
        output.push_str("# TYPE chart_v2_quality_responses_total counter\n");
        {
            let by_quality = self.v2_quality_responses.read().await;
            for (quality, count) in by_quality.iter() {
                output.push_str(&format!(
                    "chart_v2_quality_responses_total{{quality=\"{quality}\"}} {count}\n"
                ));
            }
        }

        output.push_str("\n# HELP chart_v2_source_errors_total Chart v2 source errors by source\n");
        output.push_str("# TYPE chart_v2_source_errors_total counter\n");
        {
            let by_source_error = self.v2_source_errors.read().await;
            for (source, count) in by_source_error.iter() {
                output.push_str(&format!(
                    "chart_v2_source_errors_total{{source=\"{source}\"}} {count}\n"
                ));
            }
        }

        output.push_str(
            "\n# HELP chart_v2_source_error_classes_total Chart v2 source errors by source and class\n",
        );
        output.push_str("# TYPE chart_v2_source_error_classes_total counter\n");
        {
            let by_source_error_class = self.v2_source_error_classes.read().await;
            for (key, count) in by_source_error_class.iter() {
                if let Some((source, class)) = key.split_once(':') {
                    output.push_str(&format!(
                        "chart_v2_source_error_classes_total{{source=\"{source}\",class=\"{class}\"}} {count}\n"
                    ));
                }
            }
        }

        output
            .push_str("\n# HELP chart_v2_source_fallbacks_total Chart v2 fallback count by path\n");
        output.push_str("# TYPE chart_v2_source_fallbacks_total counter\n");
        {
            let fallbacks = self.v2_source_fallbacks.read().await;
            for (path, count) in fallbacks.iter() {
                output.push_str(&format!(
                    "chart_v2_source_fallbacks_total{{path=\"{path}\"}} {count}\n"
                ));
            }
        }

        output.push_str(
            "\n# HELP chart_v2_internal_history_source_total Internal chart history source usage totals\n",
        );
        output.push_str("# TYPE chart_v2_internal_history_source_total counter\n");
        {
            let history_sources = self.v2_internal_history_sources.read().await;
            for (source, count) in history_sources.iter() {
                output.push_str(&format!(
                    "chart_v2_internal_history_source_total{{source=\"{source}\"}} {count}\n"
                ));
            }
        }

        output.push_str("\n# HELP chart_v2_stale_responses_total Chart v2 stale responses\n");
        output.push_str("# TYPE chart_v2_stale_responses_total counter\n");
        output.push_str(&format!(
            "chart_v2_stale_responses_total {}\n",
            self.v2_stale_responses.load(Ordering::Relaxed)
        ));

        output.push_str("\n# HELP chart_v2_drift_detections_total Chart v2 drift detections\n");
        output.push_str("# TYPE chart_v2_drift_detections_total counter\n");
        output.push_str(&format!(
            "chart_v2_drift_detections_total {}\n",
            self.v2_drift_detections.load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP chart_external_live_tokens Active external tokens with shared live feeds\n",
        );
        output.push_str("# TYPE chart_external_live_tokens gauge\n");
        output.push_str(&format!(
            "chart_external_live_tokens {}\n",
            self.external_live_tokens.load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP chart_external_pinned_majors Pinned external major tokens kept live regardless of viewers\n",
        );
        output.push_str("# TYPE chart_external_pinned_majors gauge\n");
        output.push_str(&format!(
            "chart_external_pinned_majors {}\n",
            self.external_pinned_majors.load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP chart_external_dynamic_cap_usage Active non-major external live feeds currently consuming dynamic capacity\n",
        );
        output.push_str("# TYPE chart_external_dynamic_cap_usage gauge\n");
        output.push_str(&format!(
            "chart_external_dynamic_cap_usage {}\n",
            self.external_dynamic_cap_usage.load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP chart_external_live_messages_total Total live external feed messages processed\n",
        );
        output.push_str("# TYPE chart_external_live_messages_total counter\n");
        output.push_str(&format!(
            "chart_external_live_messages_total {}\n",
            self.external_live_messages_total.load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP chart_external_live_sessions_started_total Total external datastream sessions opened\n",
        );
        output.push_str("# TYPE chart_external_live_sessions_started_total counter\n");
        output.push_str(&format!(
            "chart_external_live_sessions_started_total {}\n",
            self.external_live_sessions_started_total
                .load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP chart_external_live_immediate_closes_total Total external datastream sessions closed before any joined/message frame\n",
        );
        output.push_str("# TYPE chart_external_live_immediate_closes_total counter\n");
        output.push_str(&format!(
            "chart_external_live_immediate_closes_total {}\n",
            self.external_live_immediate_closes_total
                .load(Ordering::Relaxed)
        ));

        output
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_record_query() {
        let metrics = ChartMetrics::new();

        metrics.record_query("1s", true, 5.5, 100).await;
        metrics.record_query("1m", false, 10.2, 50).await;

        assert_eq!(metrics.queries_total.load(Ordering::Relaxed), 2);
        assert_eq!(metrics.cache_hits.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.cache_misses.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.candles_returned_total.load(Ordering::Relaxed), 150);
    }

    #[test]
    fn test_websocket_connections() {
        let metrics = ChartMetrics::new();

        let count = metrics.record_websocket_opened();
        assert_eq!(count, 1);

        let count = metrics.record_websocket_opened();
        assert_eq!(count, 2);

        let count = metrics.record_websocket_closed();
        assert_eq!(count, 1);

        assert_eq!(metrics.get_active_websocket_connections(), 1);
    }
}
