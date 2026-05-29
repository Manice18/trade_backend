use anyhow::Result;
use cache::DistributedCacheService;
use chrono::{DateTime, Utc};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::RwLock;

type ProcessingRateState = HashMap<String, (i64, DateTime<Utc>)>;

/// Job queue metrics for observability
#[derive(Debug, Clone)]
pub struct JobQueueMetrics {
    pub queue_name: String,
    pub queue_depth: i64,
    pub processing_rate: f64,
}

/// Worker pool metrics for observability
#[derive(Debug, Clone)]
pub struct WorkerPoolMetrics {
    pub total_workers: usize,
    pub active_jobs: usize,
    #[allow(dead_code)]
    pub max_concurrent_jobs: usize,
    pub utilization_percent: f64,
}

/// Snapshot of metrics with timestamp
#[derive(Debug, Clone)]
struct MetricsSnapshot {
    queue_metrics: Vec<JobQueueMetrics>,
    worker_metrics: Option<WorkerPoolMetrics>,
    timestamp: DateTime<Utc>,
}

/// Service for collecting and exporting job metrics
#[derive(Clone)]
pub struct JobMetricsService {
    cache_service: Arc<DistributedCacheService>,
    metrics_cache: Arc<RwLock<Option<MetricsSnapshot>>>,
    processing_rate_state: Arc<RwLock<ProcessingRateState>>,
}

impl JobMetricsService {
    pub fn new(cache_service: Arc<DistributedCacheService>) -> Self {
        Self {
            cache_service,
            metrics_cache: Arc::new(RwLock::new(None)),
            processing_rate_state: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Get queue depth for a specific queue
    pub async fn get_queue_depth(&self, queue_name: &str) -> Result<i64> {
        let depth = self
            .cache_service
            .job_queue
            .get_queue_depth(queue_name)
            .await?;
        Ok(depth)
    }

    /// Get metrics for all job queues
    pub async fn get_all_queue_metrics(&self) -> Result<Vec<JobQueueMetrics>> {
        let queue_names = vec![
            "jobs:notifications",
            "jobs:analytics",
            "jobs:cache",
            "jobs:cleanup",
            "jobs:maintenance",
            "jobs:backup",
            "jobs:user_metrics",
            "jobs:external",
            "jobs:trading",
            "jobs:trading_submit_hot",
            "jobs:trading_submit_cold",
            "jobs:trading_confirm_flush",
            "jobs:trading_submit",
        ];

        let mut metrics = Vec::new();
        for queue_name in queue_names {
            let depth = self.get_queue_depth(queue_name).await.unwrap_or(0);
            let processing_rate = self.calculate_processing_rate(queue_name).await;

            metrics.push(JobQueueMetrics {
                queue_name: queue_name.to_string(),
                queue_depth: depth,
                processing_rate,
            });
        }

        Ok(metrics)
    }

    /// Calculate processing rate for a queue (jobs per minute)
    async fn calculate_processing_rate(&self, queue_name: &str) -> f64 {
        let counter_key = format!("job_stats:{queue_name}:completed");

        // Get current count from Redis
        let current_count = match self
            .cache_service
            .get_str(&counter_key)
            .await
            .ok()
            .flatten()
            .and_then(|s| s.parse::<i64>().ok())
        {
            Some(count) => count,
            None => return 0.0,
        };

        let now = Utc::now();

        // Get previous state
        let mut state = self.processing_rate_state.write().await;

        let rate = if let Some((prev_count, prev_time)) = state.get(queue_name) {
            let elapsed = (now - *prev_time).num_seconds() as f64;
            if elapsed > 0.0 {
                let jobs_completed = current_count - prev_count;
                // Convert to jobs per minute
                (jobs_completed as f64 / elapsed) * 60.0
            } else {
                0.0
            }
        } else {
            0.0
        };

        // Update state
        state.insert(queue_name.to_string(), (current_count, now));

        rate.max(0.0) // Ensure non-negative
    }

    /// Start background metrics collection task
    pub async fn start_metrics_collection(&self, interval_secs: u64) {
        let mut interval = tokio::time::interval(Duration::from_secs(interval_secs));

        loop {
            interval.tick().await;

            match self.collect_and_cache_metrics().await {
                Ok(_) => {
                    tracing::debug!("Metrics collected and cached successfully");
                }
                Err(e) => {
                    tracing::error!(error = %e, "Failed to collect metrics");
                }
            }
        }
    }

    /// Collect all metrics and cache them
    async fn collect_and_cache_metrics(&self) -> Result<()> {
        let queue_metrics = self.get_all_queue_metrics().await?;

        // Worker metrics will be added when we wire in WorkerPool
        let worker_metrics = None;

        let snapshot = MetricsSnapshot {
            queue_metrics,
            worker_metrics,
            timestamp: Utc::now(),
        };

        let mut cache = self.metrics_cache.write().await;
        *cache = Some(snapshot);

        Ok(())
    }

    /// Get cached metrics snapshot
    async fn get_cached_metrics(&self) -> Option<MetricsSnapshot> {
        let cache = self.metrics_cache.read().await;
        cache.clone()
    }

    /// Export metrics in Prometheus format
    pub async fn export_prometheus_metrics(&self) -> Result<String> {
        // Try to use cached metrics first (30s TTL)
        let snapshot = match self.get_cached_metrics().await {
            Some(snapshot) => {
                let age = Utc::now() - snapshot.timestamp;
                if age.num_seconds() < 30 {
                    snapshot
                } else {
                    // Cache expired, collect new metrics
                    self.collect_and_cache_metrics().await?;
                    self.get_cached_metrics()
                        .await
                        .ok_or_else(|| anyhow::anyhow!("Failed to get cached metrics"))?
                }
            }
            None => {
                // No cache yet, collect metrics
                self.collect_and_cache_metrics().await?;
                self.get_cached_metrics()
                    .await
                    .ok_or_else(|| anyhow::anyhow!("Failed to get cached metrics"))?
            }
        };

        let mut output = String::new();

        // Queue depth metrics
        output.push_str("# HELP job_queue_depth Number of jobs waiting in each queue\n");
        output.push_str("# TYPE job_queue_depth gauge\n");
        for metric in &snapshot.queue_metrics {
            output.push_str(&format!(
                "job_queue_depth{{queue=\"{}\"}} {}\n",
                metric.queue_name, metric.queue_depth
            ));
        }

        // Processing rate metrics
        output.push_str("\n# HELP job_processing_rate Jobs processed per minute\n");
        output.push_str("# TYPE job_processing_rate gauge\n");
        for metric in &snapshot.queue_metrics {
            output.push_str(&format!(
                "job_processing_rate{{queue=\"{}\"}} {:.2}\n",
                metric.queue_name, metric.processing_rate
            ));
        }

        // Total queue depth
        let total_depth: i64 = snapshot.queue_metrics.iter().map(|m| m.queue_depth).sum();
        output.push_str(
            "\n# HELP job_queue_total_depth Total number of jobs waiting across all queues\n",
        );
        output.push_str("# TYPE job_queue_total_depth gauge\n");
        output.push_str(&format!("job_queue_total_depth {total_depth}\n"));

        // Worker metrics (if available)
        if let Some(worker_metrics) = &snapshot.worker_metrics {
            output.push_str(
                "\n# HELP worker_pool_active_jobs Number of jobs currently being processed\n",
            );
            output.push_str("# TYPE worker_pool_active_jobs gauge\n");
            output.push_str(&format!(
                "worker_pool_active_jobs {}\n",
                worker_metrics.active_jobs
            ));

            output.push_str(
                "\n# HELP worker_pool_total_workers Total number of workers in the pool\n",
            );
            output.push_str("# TYPE worker_pool_total_workers gauge\n");
            output.push_str(&format!(
                "worker_pool_total_workers {}\n",
                worker_metrics.total_workers
            ));

            output.push_str(
                "\n# HELP worker_pool_utilization_percent Worker pool utilization percentage\n",
            );
            output.push_str("# TYPE worker_pool_utilization_percent gauge\n");
            output.push_str(&format!(
                "worker_pool_utilization_percent {:.2}\n",
                worker_metrics.utilization_percent
            ));
        }

        // Add alert thresholds as info metrics
        let thresholds = AlertThresholds::from_env();
        output.push_str("\n# HELP job_queue_alert_threshold Alert threshold for queue depth\n");
        output.push_str("# TYPE job_queue_alert_threshold gauge\n");
        output.push_str(&format!(
            "job_queue_alert_threshold {}\n",
            thresholds.max_queue_depth
        ));

        output.push_str(
            "\n# HELP worker_utilization_min_threshold Minimum worker utilization threshold\n",
        );
        output.push_str("# TYPE worker_utilization_min_threshold gauge\n");
        output.push_str(&format!(
            "worker_utilization_min_threshold {:.2}\n",
            thresholds.min_worker_utilization_percent
        ));

        output.push_str(
            "\n# HELP worker_utilization_max_threshold Maximum worker utilization threshold\n",
        );
        output.push_str("# TYPE worker_utilization_max_threshold gauge\n");
        output.push_str(&format!(
            "worker_utilization_max_threshold {:.2}\n",
            thresholds.max_worker_utilization_percent
        ));

        Ok(output)
    }
}

/// In-memory trading protection metrics for overload guardrails.
#[derive(Debug, Default)]
pub struct TradingProtectionMetrics {
    queue_rejections_total: AtomicU64,
    write_fail_closed_total: AtomicU64,
    queue_oldest_age_seconds: AtomicU64,
    hot_submit_queue_oldest_age_ms: AtomicU64,
    cold_submit_queue_oldest_age_ms: AtomicU64,
    family_submit_queue_oldest_age_ms: Mutex<HashMap<String, u64>>,
    cache_write_oom_total: AtomicU64,
}

impl TradingProtectionMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn increment_queue_rejections(&self) {
        self.queue_rejections_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn increment_write_fail_closed(&self) {
        self.write_fail_closed_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn set_queue_oldest_age_seconds(&self, value: u64) {
        self.queue_oldest_age_seconds
            .store(value, Ordering::Relaxed);
    }

    pub fn set_submit_queue_oldest_ages_ms(&self, hot: u64, cold: u64) {
        self.hot_submit_queue_oldest_age_ms
            .store(hot, Ordering::Relaxed);
        self.cold_submit_queue_oldest_age_ms
            .store(cold, Ordering::Relaxed);
    }

    pub fn set_family_submit_queue_oldest_age_ms(&self, family: &str, age_ms: u64) {
        if let Ok(mut guard) = self.family_submit_queue_oldest_age_ms.lock() {
            guard.insert(family.to_string(), age_ms);
        }
    }

    pub fn increment_cache_write_oom(&self) {
        self.cache_write_oom_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn export_prometheus(&self) -> String {
        let mut output = String::new();

        output.push_str(
            "\n# HELP trading_queue_rejections_total Total trade requests rejected by queue/inflight guard\n",
        );
        output.push_str("# TYPE trading_queue_rejections_total counter\n");
        output.push_str(&format!(
            "trading_queue_rejections_total {}\n",
            self.queue_rejections_total.load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP trade_write_fail_closed_total Total trade writes blocked because protection dependencies were unavailable\n",
        );
        output.push_str("# TYPE trade_write_fail_closed_total counter\n");
        output.push_str(&format!(
            "trade_write_fail_closed_total {}\n",
            self.write_fail_closed_total.load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP trading_queue_oldest_age_seconds Age of oldest pending trade marker in seconds\n",
        );
        output.push_str("# TYPE trading_queue_oldest_age_seconds gauge\n");
        output.push_str(&format!(
            "trading_queue_oldest_age_seconds {}\n",
            self.queue_oldest_age_seconds.load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP trading_submit_queue_oldest_age_ms Age of oldest queued submit job in ms by queue\n",
        );
        output.push_str("# TYPE trading_submit_queue_oldest_age_ms gauge\n");
        output.push_str(&format!(
            "trading_submit_queue_oldest_age_ms{{queue=\"hot\"}} {}\n",
            self.hot_submit_queue_oldest_age_ms.load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "trading_submit_queue_oldest_age_ms{{queue=\"cold\"}} {}\n",
            self.cold_submit_queue_oldest_age_ms.load(Ordering::Relaxed)
        ));
        if let Ok(guard) = self.family_submit_queue_oldest_age_ms.lock() {
            for (family, age_ms) in guard.iter() {
                output.push_str(&format!(
                    "trading_submit_queue_oldest_age_ms{{queue=\"family\",family=\"{}\"}} {}\n",
                    family, age_ms
                ));
            }
        }

        output.push_str(
            "\n# HELP trading_cache_write_oom_total Total Redis maxmemory/OOM events ignored on cache-plane writes\n",
        );
        output.push_str("# TYPE trading_cache_write_oom_total counter\n");
        output.push_str(&format!(
            "trading_cache_write_oom_total {}\n",
            self.cache_write_oom_total.load(Ordering::Relaxed)
        ));

        output
    }
}

static TRADING_PROTECTION_METRICS: std::sync::OnceLock<TradingProtectionMetrics> =
    std::sync::OnceLock::new();

pub fn trading_protection_metrics() -> &'static TradingProtectionMetrics {
    TRADING_PROTECTION_METRICS.get_or_init(TradingProtectionMetrics::new)
}

/// In-memory trading lifecycle metrics for WS v2 throughput analysis.
#[derive(Debug, Default)]
pub struct TradingLifecycleMetrics {
    trade_submit_ack_latency_ms_sum: AtomicU64,
    trade_submit_ack_latency_ms_count: AtomicU64,
    trade_submit_build_latency_ms_sum: AtomicU64,
    trade_submit_build_latency_ms_count: AtomicU64,
    trade_submit_sign_latency_ms_sum: AtomicU64,
    trade_submit_sign_latency_ms_count: AtomicU64,
    trade_submit_rpc_latency_ms_sum: AtomicU64,
    trade_submit_rpc_latency_ms_count: AtomicU64,
    trade_enqueue_latency_ms_sum: AtomicU64,
    trade_enqueue_latency_ms_count: AtomicU64,
    trade_queue_wait_ms_sum: AtomicU64,
    trade_queue_wait_ms_count: AtomicU64,
    trade_confirm_latency_ms_sum: AtomicU64,
    trade_confirm_latency_ms_count: AtomicU64,
    trade_submit_start_delay_ms_sum: AtomicU64,
    trade_submit_start_delay_ms_count: AtomicU64,
    trade_pending_submit_lag_ms: AtomicU64,
    trade_submit_relay_lag_ms_sum: AtomicU64,
    trade_submit_relay_lag_ms_count: AtomicU64,
    trade_submit_fast_lane_total: AtomicU64,
    trade_submit_fast_lane_fallback_total: AtomicU64,
    trade_submit_source_fast_lane_total: AtomicU64,
    trade_submit_source_outbox_relay_total: AtomicU64,
    trade_submit_source_retry_total: AtomicU64,
    trade_confirmed_raw_trade_published_total: AtomicU64,
    trade_confirmed_to_snapshot_ms_sum: AtomicU64,
    trade_confirmed_to_snapshot_ms_count: AtomicU64,
    trade_confirm_batch_size_sum: AtomicU64,
    trade_confirm_batch_size_count: AtomicU64,
    trade_confirm_batch_rpc_ms_sum: AtomicU64,
    trade_confirm_batch_rpc_ms_count: AtomicU64,
    trade_confirm_rpc_fallback_total: AtomicU64,
    yellowstone_stream_healthy: AtomicU64,
    trade_confirm_poll_interval_ms_config: AtomicU64,
    trade_confirm_fallback_delay_ms_config: AtomicU64,
    trade_pending_confirm_lag_ms: AtomicU64,
    trade_stale_pending_registry_depth: AtomicU64,
    trade_pending_registry_depth: AtomicU64,
    trade_queued_registry_depth: AtomicU64,
    trade_submit_hot_queue_depth: AtomicU64,
    trade_submit_cold_queue_depth: AtomicU64,
    trade_signer_inflight: AtomicU64,
    trade_replay_batch_size_sum: AtomicU64,
    trade_replay_batch_size_count: AtomicU64,
    trade_replay_duration_ms_sum: AtomicU64,
    trade_replay_duration_ms_count: AtomicU64,
    trade_replay_gap_total: AtomicU64,
    trade_live_publish_lag_ms_sum: AtomicU64,
    trade_live_publish_lag_ms_count: AtomicU64,
    trade_delivery_seq_regression_total: AtomicU64,
    trade_user_attach_ms_sum: AtomicU64,
    trade_user_attach_ms_count: AtomicU64,
    trade_stage_latency_ms: Mutex<HashMap<(String, String), (u64, u64)>>,
    projection_batch_stats: Mutex<HashMap<(String, String), (u64, u64)>>,
    projection_flush_latency_ms: Mutex<HashMap<(String, String), (u64, u64)>>,
    status_missing_projected_row_total: AtomicU64,
    terminal_cleanup_without_order_row_total: AtomicU64,
    synthetic_pending_status_served_total: AtomicU64,
    synthetic_terminal_status_served_total: AtomicU64,
    trade_projection_pending_role_owner: AtomicU64,
    trade_projection_execution_role_owner: AtomicU64,
    trade_projection_completed_role_owner: AtomicU64,
    confirmation_shard_owned_count: AtomicU64,
    confirmation_shard_lease_acquired_total: AtomicU64,
    confirmation_shard_lease_renewed_total: AtomicU64,
    confirmation_shard_lease_lost_total: AtomicU64,
    confirmation_shard_lease_stolen_total: AtomicU64,
    jupiter_mode_manual_unexpected_total: AtomicU64,
    lifecycle_queued_pending_total: AtomicU64,
    lifecycle_pending_confirmed_total: AtomicU64,
    lifecycle_pending_failed_total: AtomicU64,
    lifecycle_queued_failed_total: AtomicU64,
}

impl TradingLifecycleMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_submit_ack_latency_ms(&self, value: u64) {
        self.trade_submit_ack_latency_ms_sum
            .fetch_add(value, Ordering::Relaxed);
        self.trade_submit_ack_latency_ms_count
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_submit_build_latency_ms(&self, value: u64) {
        self.trade_submit_build_latency_ms_sum
            .fetch_add(value, Ordering::Relaxed);
        self.trade_submit_build_latency_ms_count
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_submit_sign_latency_ms(&self, value: u64) {
        self.trade_submit_sign_latency_ms_sum
            .fetch_add(value, Ordering::Relaxed);
        self.trade_submit_sign_latency_ms_count
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_submit_rpc_latency_ms(&self, value: u64) {
        self.trade_submit_rpc_latency_ms_sum
            .fetch_add(value, Ordering::Relaxed);
        self.trade_submit_rpc_latency_ms_count
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_enqueue_latency_ms(&self, value: u64) {
        self.trade_enqueue_latency_ms_sum
            .fetch_add(value, Ordering::Relaxed);
        self.trade_enqueue_latency_ms_count
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_trade_queue_wait_ms(&self, value: u64) {
        self.trade_queue_wait_ms_sum
            .fetch_add(value, Ordering::Relaxed);
        self.trade_queue_wait_ms_count
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_submit_start_delay_ms(&self, value: u64) {
        self.trade_submit_start_delay_ms_sum
            .fetch_add(value, Ordering::Relaxed);
        self.trade_submit_start_delay_ms_count
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn set_pending_submit_lag_ms(&self, value: u64) {
        self.trade_pending_submit_lag_ms
            .store(value, Ordering::Relaxed);
    }

    pub fn record_submit_relay_lag_ms(&self, value: u64) {
        self.trade_submit_relay_lag_ms_sum
            .fetch_add(value, Ordering::Relaxed);
        self.trade_submit_relay_lag_ms_count
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn increment_fast_lane_total(&self) {
        self.trade_submit_fast_lane_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn increment_fast_lane_fallback_total(&self) {
        self.trade_submit_fast_lane_fallback_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_submit_source(&self, submit_source: &str) {
        match submit_source {
            "fast_lane" => {
                self.trade_submit_source_fast_lane_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            "retry" => {
                self.trade_submit_source_retry_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            _ => {
                self.trade_submit_source_outbox_relay_total
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    pub fn record_confirmed_raw_trade_published(&self) {
        self.trade_confirmed_raw_trade_published_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_confirmed_trade_to_snapshot_ms(&self, value: u64) {
        self.trade_confirmed_to_snapshot_ms_sum
            .fetch_add(value, Ordering::Relaxed);
        self.trade_confirmed_to_snapshot_ms_count
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_trade_confirm_latency_ms(&self, value: u64) {
        self.trade_confirm_latency_ms_sum
            .fetch_add(value, Ordering::Relaxed);
        self.trade_confirm_latency_ms_count
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_trade_confirm_batch(&self, batch_size: u64, rpc_latency_ms: u64) {
        self.trade_confirm_batch_size_sum
            .fetch_add(batch_size, Ordering::Relaxed);
        self.trade_confirm_batch_size_count
            .fetch_add(1, Ordering::Relaxed);
        self.trade_confirm_batch_rpc_ms_sum
            .fetch_add(rpc_latency_ms, Ordering::Relaxed);
        self.trade_confirm_batch_rpc_ms_count
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn increment_confirm_rpc_fallback_total(&self, count: u64) {
        self.trade_confirm_rpc_fallback_total
            .fetch_add(count.max(1), Ordering::Relaxed);
    }

    pub fn set_yellowstone_stream_healthy(&self, healthy: bool) {
        self.yellowstone_stream_healthy
            .store(u64::from(healthy), Ordering::Relaxed);
    }

    pub fn set_confirm_config(&self, poll_interval_ms: u64, fallback_delay_ms: u64) {
        self.trade_confirm_poll_interval_ms_config
            .store(poll_interval_ms, Ordering::Relaxed);
        self.trade_confirm_fallback_delay_ms_config
            .store(fallback_delay_ms, Ordering::Relaxed);
    }

    pub fn set_pending_confirm_lag_ms(&self, value: u64) {
        self.trade_pending_confirm_lag_ms
            .store(value, Ordering::Relaxed);
    }

    pub fn set_stale_pending_registry_depth(&self, value: u64) {
        self.trade_stale_pending_registry_depth
            .store(value, Ordering::Relaxed);
    }

    pub fn set_pending_registry_depth(&self, depth: u64) {
        self.trade_pending_registry_depth
            .store(depth, Ordering::Relaxed);
    }

    pub fn set_queued_registry_depth(&self, depth: u64) {
        self.trade_queued_registry_depth
            .store(depth, Ordering::Relaxed);
    }

    pub fn set_submit_queue_depths(&self, hot: u64, cold: u64) {
        self.trade_submit_hot_queue_depth
            .store(hot, Ordering::Relaxed);
        self.trade_submit_cold_queue_depth
            .store(cold, Ordering::Relaxed);
    }

    pub fn signer_inflight_add(&self, delta: u64) {
        self.trade_signer_inflight
            .fetch_add(delta.max(1), Ordering::Relaxed);
    }

    pub fn signer_inflight_sub(&self, delta: u64) {
        let delta = delta.max(1);
        let _ = self.trade_signer_inflight.fetch_update(
            Ordering::Relaxed,
            Ordering::Relaxed,
            |current| Some(current.saturating_sub(delta)),
        );
    }

    pub fn record_replay_batch(&self, batch_size: u64, duration_ms: u64) {
        self.trade_replay_batch_size_sum
            .fetch_add(batch_size, Ordering::Relaxed);
        self.trade_replay_batch_size_count
            .fetch_add(1, Ordering::Relaxed);
        self.trade_replay_duration_ms_sum
            .fetch_add(duration_ms, Ordering::Relaxed);
        self.trade_replay_duration_ms_count
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_replay_gap(&self) {
        self.trade_replay_gap_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_live_publish_lag_ms(&self, value: u64) {
        self.trade_live_publish_lag_ms_sum
            .fetch_add(value, Ordering::Relaxed);
        self.trade_live_publish_lag_ms_count
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_delivery_seq_regression(&self) {
        self.trade_delivery_seq_regression_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_user_attach_ms(&self, value: u64) {
        self.trade_user_attach_ms_sum
            .fetch_add(value, Ordering::Relaxed);
        self.trade_user_attach_ms_count
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_status_missing_projected_row(&self) {
        self.status_missing_projected_row_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_terminal_cleanup_without_order_row(&self) {
        self.terminal_cleanup_without_order_row_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_synthetic_pending_status_served(&self) {
        self.synthetic_pending_status_served_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_synthetic_terminal_status_served(&self) {
        self.synthetic_terminal_status_served_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn set_trade_projection_role_owner(&self, projection: &str, owns_role: bool) {
        let value = u64::from(owns_role);
        match projection {
            "pending" => self
                .trade_projection_pending_role_owner
                .store(value, Ordering::Relaxed),
            "execution" => self
                .trade_projection_execution_role_owner
                .store(value, Ordering::Relaxed),
            "completed" => self
                .trade_projection_completed_role_owner
                .store(value, Ordering::Relaxed),
            _ => {}
        }
    }

    pub fn record_stage_latency_ms(&self, pipeline: &str, stage: &str, value: u64) {
        if let Ok(mut guard) = self.trade_stage_latency_ms.lock() {
            let entry = guard
                .entry((pipeline.to_string(), stage.to_string()))
                .or_insert((0, 0));
            entry.0 = entry.0.saturating_add(value);
            entry.1 = entry.1.saturating_add(1);
        }
    }

    pub fn record_projection_batch(
        &self,
        pipeline: &str,
        family: &str,
        batch_size: u64,
        flush_latency_ms: u64,
    ) {
        if let Ok(mut guard) = self.projection_batch_stats.lock() {
            let entry = guard
                .entry((pipeline.to_string(), family.to_string()))
                .or_insert((0, 0));
            entry.0 = entry.0.saturating_add(batch_size);
            entry.1 = entry.1.saturating_add(1);
        }
        if let Ok(mut guard) = self.projection_flush_latency_ms.lock() {
            let entry = guard
                .entry((pipeline.to_string(), family.to_string()))
                .or_insert((0, 0));
            entry.0 = entry.0.saturating_add(flush_latency_ms);
            entry.1 = entry.1.saturating_add(1);
        }
    }

    pub fn set_confirmation_shard_owned_count(&self, count: u64) {
        self.confirmation_shard_owned_count
            .store(count, Ordering::Relaxed);
    }

    pub fn record_confirmation_shard_lease_acquired(&self) {
        self.confirmation_shard_lease_acquired_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_confirmation_shard_lease_renewed(&self) {
        self.confirmation_shard_lease_renewed_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_confirmation_shard_lease_lost(&self) {
        self.confirmation_shard_lease_lost_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_confirmation_shard_lease_stolen(&self) {
        self.confirmation_shard_lease_stolen_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn increment_jupiter_mode_manual_unexpected_total(&self) {
        self.jupiter_mode_manual_unexpected_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_lifecycle_transition(&self, from: &str, to: &str) {
        match (from, to) {
            ("queued", "pending") => {
                self.lifecycle_queued_pending_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            ("pending", "confirmed") => {
                self.lifecycle_pending_confirmed_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            ("pending", "failed") => {
                self.lifecycle_pending_failed_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            ("queued", "failed") => {
                self.lifecycle_queued_failed_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
    }

    pub fn export_prometheus(&self) -> String {
        let mut output = String::new();

        output.push_str(
            "\n# HELP trade_submit_ack_latency_ms_sum Sum of WS trade submit ACK latencies in ms\n",
        );
        output.push_str("# TYPE trade_submit_ack_latency_ms_sum counter\n");
        output.push_str(&format!(
            "trade_submit_ack_latency_ms_sum {}\n",
            self.trade_submit_ack_latency_ms_sum.load(Ordering::Relaxed)
        ));
        output.push_str("# HELP trade_submit_ack_latency_ms_count Count of WS trade submit ACK latency samples\n");
        output.push_str("# TYPE trade_submit_ack_latency_ms_count counter\n");
        output.push_str(&format!(
            "trade_submit_ack_latency_ms_count {}\n",
            self.trade_submit_ack_latency_ms_count
                .load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP trade_submit_build_latency_ms_sum Sum of unsigned/build stage latencies in ms\n",
        );
        output.push_str("# TYPE trade_submit_build_latency_ms_sum counter\n");
        output.push_str(&format!(
            "trade_submit_build_latency_ms_sum {}\n",
            self.trade_submit_build_latency_ms_sum
                .load(Ordering::Relaxed)
        ));
        output.push_str(
            "# HELP trade_submit_build_latency_ms_count Count of unsigned/build stage latency samples\n",
        );
        output.push_str("# TYPE trade_submit_build_latency_ms_count counter\n");
        output.push_str(&format!(
            "trade_submit_build_latency_ms_count {}\n",
            self.trade_submit_build_latency_ms_count
                .load(Ordering::Relaxed)
        ));
        output
            .push_str("\n# HELP trade_submit_sign_latency_ms_sum Sum of signer latencies in ms\n");
        output.push_str("# TYPE trade_submit_sign_latency_ms_sum counter\n");
        output.push_str(&format!(
            "trade_submit_sign_latency_ms_sum {}\n",
            self.trade_submit_sign_latency_ms_sum
                .load(Ordering::Relaxed)
        ));
        output.push_str(
            "# HELP trade_submit_sign_latency_ms_count Count of signer latency samples\n",
        );
        output.push_str("# TYPE trade_submit_sign_latency_ms_count counter\n");
        output.push_str(&format!(
            "trade_submit_sign_latency_ms_count {}\n",
            self.trade_submit_sign_latency_ms_count
                .load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP trade_submit_rpc_latency_ms_sum Sum of submit RPC latencies in ms\n",
        );
        output.push_str("# TYPE trade_submit_rpc_latency_ms_sum counter\n");
        output.push_str(&format!(
            "trade_submit_rpc_latency_ms_sum {}\n",
            self.trade_submit_rpc_latency_ms_sum.load(Ordering::Relaxed)
        ));
        output.push_str(
            "# HELP trade_submit_rpc_latency_ms_count Count of submit RPC latency samples\n",
        );
        output.push_str("# TYPE trade_submit_rpc_latency_ms_count counter\n");
        output.push_str(&format!(
            "trade_submit_rpc_latency_ms_count {}\n",
            self.trade_submit_rpc_latency_ms_count
                .load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP trade_enqueue_latency_ms_sum Sum of trade enqueue latencies in ms\n",
        );
        output.push_str("# TYPE trade_enqueue_latency_ms_sum counter\n");
        output.push_str(&format!(
            "trade_enqueue_latency_ms_sum {}\n",
            self.trade_enqueue_latency_ms_sum.load(Ordering::Relaxed)
        ));
        output.push_str(
            "# HELP trade_enqueue_latency_ms_count Count of trade enqueue latency samples\n",
        );
        output.push_str("# TYPE trade_enqueue_latency_ms_count counter\n");
        output.push_str(&format!(
            "trade_enqueue_latency_ms_count {}\n",
            self.trade_enqueue_latency_ms_count.load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP trade_queue_wait_ms_sum Sum of queued->pending wait latencies in ms\n",
        );
        output.push_str("# TYPE trade_queue_wait_ms_sum counter\n");
        output.push_str(&format!(
            "trade_queue_wait_ms_sum {}\n",
            self.trade_queue_wait_ms_sum.load(Ordering::Relaxed)
        ));
        output.push_str(
            "# HELP trade_queue_wait_ms_count Count of queued->pending wait latency samples\n",
        );
        output.push_str("# TYPE trade_queue_wait_ms_count counter\n");
        output.push_str(&format!(
            "trade_queue_wait_ms_count {}\n",
            self.trade_queue_wait_ms_count.load(Ordering::Relaxed)
        ));

        output.push_str("\n# HELP trade_confirm_latency_ms_sum Sum of rpc-sent to confirmation-detected latencies in ms\n");
        output.push_str("# TYPE trade_confirm_latency_ms_sum counter\n");
        output.push_str(&format!(
            "trade_confirm_latency_ms_sum {}\n",
            self.trade_confirm_latency_ms_sum.load(Ordering::Relaxed)
        ));
        output.push_str("# HELP trade_confirm_latency_ms_count Count of rpc-sent to confirmation-detected latency samples\n");
        output.push_str("# TYPE trade_confirm_latency_ms_count counter\n");
        output.push_str(&format!(
            "trade_confirm_latency_ms_count {}\n",
            self.trade_confirm_latency_ms_count.load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP trade_submit_start_delay_ms_sum Sum of trade submit start delays in ms\n",
        );
        output.push_str("# TYPE trade_submit_start_delay_ms_sum counter\n");
        output.push_str(&format!(
            "trade_submit_start_delay_ms_sum {}\n",
            self.trade_submit_start_delay_ms_sum.load(Ordering::Relaxed)
        ));
        output.push_str(
            "# HELP trade_submit_start_delay_ms_count Count of trade submit start delay samples\n",
        );
        output.push_str("# TYPE trade_submit_start_delay_ms_count counter\n");
        output.push_str(&format!(
            "trade_submit_start_delay_ms_count {}\n",
            self.trade_submit_start_delay_ms_count
                .load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP trade_pending_submit_lag_ms Latest queued->submit worker lag in ms\n",
        );
        output.push_str("# TYPE trade_pending_submit_lag_ms gauge\n");
        output.push_str(&format!(
            "trade_pending_submit_lag_ms {}\n",
            self.trade_pending_submit_lag_ms.load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP trade_submit_relay_lag_ms_sum Sum of submit outbox->Redpanda relay lag in ms\n",
        );
        output.push_str("# TYPE trade_submit_relay_lag_ms_sum counter\n");
        output.push_str(&format!(
            "trade_submit_relay_lag_ms_sum {}\n",
            self.trade_submit_relay_lag_ms_sum.load(Ordering::Relaxed)
        ));
        output.push_str(
            "# HELP trade_submit_relay_lag_ms_count Count of submit outbox relay lag samples\n",
        );
        output.push_str("# TYPE trade_submit_relay_lag_ms_count counter\n");
        output.push_str(&format!(
            "trade_submit_relay_lag_ms_count {}\n",
            self.trade_submit_relay_lag_ms_count.load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP trade_submit_fast_lane_total Total hot STM orders dispatched directly to submit consumer\n",
        );
        output.push_str("# TYPE trade_submit_fast_lane_total counter\n");
        output.push_str(&format!(
            "trade_submit_fast_lane_total {}\n",
            self.trade_submit_fast_lane_total.load(Ordering::Relaxed)
        ));
        output.push_str(
            "# HELP trade_submit_fast_lane_fallback_total Total hot STM orders that fell back to outbox relay after fast-lane publish failure\n",
        );
        output.push_str("# TYPE trade_submit_fast_lane_fallback_total counter\n");
        output.push_str(&format!(
            "trade_submit_fast_lane_fallback_total {}\n",
            self.trade_submit_fast_lane_fallback_total
                .load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP trade_submit_source_total Total submit attempts by dispatch source\n",
        );
        output.push_str("# TYPE trade_submit_source_total counter\n");
        output.push_str(&format!(
            "trade_submit_source_total{{source=\"fast_lane\"}} {}\n",
            self.trade_submit_source_fast_lane_total
                .load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "trade_submit_source_total{{source=\"outbox_relay\"}} {}\n",
            self.trade_submit_source_outbox_relay_total
                .load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "trade_submit_source_total{{source=\"retry\"}} {}\n",
            self.trade_submit_source_retry_total.load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP trade_confirmed_raw_trade_published_total Total confirmed STM raw trade events published to Redpanda\n",
        );
        output.push_str("# TYPE trade_confirmed_raw_trade_published_total counter\n");
        output.push_str(&format!(
            "trade_confirmed_raw_trade_published_total {}\n",
            self.trade_confirmed_raw_trade_published_total
                .load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP trade_confirmed_to_snapshot_ms_sum Sum of confirmed-trade to snapshot propagation latencies in ms\n",
        );
        output.push_str("# TYPE trade_confirmed_to_snapshot_ms_sum counter\n");
        output.push_str(&format!(
            "trade_confirmed_to_snapshot_ms_sum {}\n",
            self.trade_confirmed_to_snapshot_ms_sum
                .load(Ordering::Relaxed)
        ));
        output.push_str(
            "# HELP trade_confirmed_to_snapshot_ms_count Count of confirmed-trade to snapshot propagation latency samples\n",
        );
        output.push_str("# TYPE trade_confirmed_to_snapshot_ms_count counter\n");
        output.push_str(&format!(
            "trade_confirmed_to_snapshot_ms_count {}\n",
            self.trade_confirmed_to_snapshot_ms_count
                .load(Ordering::Relaxed)
        ));

        output.push_str("\n# HELP trade_confirm_batch_size_sum Sum of confirmation batch sizes\n");
        output.push_str("# TYPE trade_confirm_batch_size_sum counter\n");
        output.push_str(&format!(
            "trade_confirm_batch_size_sum {}\n",
            self.trade_confirm_batch_size_sum.load(Ordering::Relaxed)
        ));
        output.push_str("# HELP trade_confirm_batch_size_count Count of confirmation batches\n");
        output.push_str("# TYPE trade_confirm_batch_size_count counter\n");
        output.push_str(&format!(
            "trade_confirm_batch_size_count {}\n",
            self.trade_confirm_batch_size_count.load(Ordering::Relaxed)
        ));

        output.push_str("\n# HELP trade_confirm_batch_rpc_ms_sum Sum of confirmation batch RPC latencies in ms\n");
        output.push_str("# TYPE trade_confirm_batch_rpc_ms_sum counter\n");
        output.push_str(&format!(
            "trade_confirm_batch_rpc_ms_sum {}\n",
            self.trade_confirm_batch_rpc_ms_sum.load(Ordering::Relaxed)
        ));
        output.push_str("# HELP trade_confirm_batch_rpc_ms_count Count of confirmation batch RPC latency samples\n");
        output.push_str("# TYPE trade_confirm_batch_rpc_ms_count counter\n");
        output.push_str(&format!(
            "trade_confirm_batch_rpc_ms_count {}\n",
            self.trade_confirm_batch_rpc_ms_count
                .load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP trade_confirm_rpc_fallback_total Total signatures resolved via RPC fallback\n",
        );
        output.push_str("# TYPE trade_confirm_rpc_fallback_total counter\n");
        output.push_str(&format!(
            "trade_confirm_rpc_fallback_total {}\n",
            self.trade_confirm_rpc_fallback_total
                .load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP yellowstone_stream_healthy Whether the Yellowstone confirmation stream is healthy\n",
        );
        output.push_str("# TYPE yellowstone_stream_healthy gauge\n");
        output.push_str(&format!(
            "yellowstone_stream_healthy {}\n",
            self.yellowstone_stream_healthy.load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP trade_confirm_poll_interval_ms_config Effective confirmation poll interval in ms\n",
        );
        output.push_str("# TYPE trade_confirm_poll_interval_ms_config gauge\n");
        output.push_str(&format!(
            "trade_confirm_poll_interval_ms_config {}\n",
            self.trade_confirm_poll_interval_ms_config
                .load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP trade_confirm_fallback_delay_ms_config Effective confirmation fallback delay in ms\n",
        );
        output.push_str("# TYPE trade_confirm_fallback_delay_ms_config gauge\n");
        output.push_str(&format!(
            "trade_confirm_fallback_delay_ms_config {}\n",
            self.trade_confirm_fallback_delay_ms_config
                .load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP trade_pending_confirm_lag_ms Max age of pending signatures in ms for the current sweep\n",
        );
        output.push_str("# TYPE trade_pending_confirm_lag_ms gauge\n");
        output.push_str(&format!(
            "trade_pending_confirm_lag_ms {}\n",
            self.trade_pending_confirm_lag_ms.load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP trade_stale_pending_registry_depth Pending signatures older than fallback delay\n",
        );
        output.push_str("# TYPE trade_stale_pending_registry_depth gauge\n");
        output.push_str(&format!(
            "trade_stale_pending_registry_depth {}\n",
            self.trade_stale_pending_registry_depth
                .load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP trade_pending_registry_depth Current pending signature registry depth\n",
        );
        output.push_str("# TYPE trade_pending_registry_depth gauge\n");
        output.push_str(&format!(
            "trade_pending_registry_depth {}\n",
            self.trade_pending_registry_depth.load(Ordering::Relaxed)
        ));

        output
            .push_str("\n# HELP trade_queued_registry_depth Current queued order registry depth\n");
        output.push_str("# TYPE trade_queued_registry_depth gauge\n");
        output.push_str(&format!(
            "trade_queued_registry_depth {}\n",
            self.trade_queued_registry_depth.load(Ordering::Relaxed)
        ));
        output
            .push_str("\n# HELP trade_submit_queue_depth Current queued v2 submit jobs by queue\n");
        output.push_str("# TYPE trade_submit_queue_depth gauge\n");
        output.push_str(&format!(
            "trade_submit_queue_depth{{queue=\"hot\"}} {}\n",
            self.trade_submit_hot_queue_depth.load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "trade_submit_queue_depth{{queue=\"cold\"}} {}\n",
            self.trade_submit_cold_queue_depth.load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP trade_signer_inflight Current number of inflight signer requests\n",
        );
        output.push_str("# TYPE trade_signer_inflight gauge\n");
        output.push_str(&format!(
            "trade_signer_inflight {}\n",
            self.trade_signer_inflight.load(Ordering::Relaxed)
        ));

        output.push_str("\n# HELP trade_replay_batch_size_sum Sum of replay batch sizes\n");
        output.push_str("# TYPE trade_replay_batch_size_sum counter\n");
        output.push_str(&format!(
            "trade_replay_batch_size_sum {}\n",
            self.trade_replay_batch_size_sum.load(Ordering::Relaxed)
        ));
        output.push_str("# HELP trade_replay_batch_size_count Count of replay batches\n");
        output.push_str("# TYPE trade_replay_batch_size_count counter\n");
        output.push_str(&format!(
            "trade_replay_batch_size_count {}\n",
            self.trade_replay_batch_size_count.load(Ordering::Relaxed)
        ));
        output.push_str("\n# HELP trade_replay_duration_ms_sum Sum of replay durations in ms\n");
        output.push_str("# TYPE trade_replay_duration_ms_sum counter\n");
        output.push_str(&format!(
            "trade_replay_duration_ms_sum {}\n",
            self.trade_replay_duration_ms_sum.load(Ordering::Relaxed)
        ));
        output.push_str("# HELP trade_replay_duration_ms_count Count of replay duration samples\n");
        output.push_str("# TYPE trade_replay_duration_ms_count counter\n");
        output.push_str(&format!(
            "trade_replay_duration_ms_count {}\n",
            self.trade_replay_duration_ms_count.load(Ordering::Relaxed)
        ));
        output.push_str("\n# HELP trade_replay_gap_total Total replay gap recoveries\n");
        output.push_str("# TYPE trade_replay_gap_total counter\n");
        output.push_str(&format!(
            "trade_replay_gap_total {}\n",
            self.trade_replay_gap_total.load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP trade_live_publish_lag_ms_sum Sum of durable->live publish lag in ms\n",
        );
        output.push_str("# TYPE trade_live_publish_lag_ms_sum counter\n");
        output.push_str(&format!(
            "trade_live_publish_lag_ms_sum {}\n",
            self.trade_live_publish_lag_ms_sum.load(Ordering::Relaxed)
        ));
        output.push_str(
            "# HELP trade_live_publish_lag_ms_count Count of durable->live publish lag samples\n",
        );
        output.push_str("# TYPE trade_live_publish_lag_ms_count counter\n");
        output.push_str(&format!(
            "trade_live_publish_lag_ms_count {}\n",
            self.trade_live_publish_lag_ms_count.load(Ordering::Relaxed)
        ));
        output.push_str("\n# HELP trade_delivery_seq_regression_total Total dropped non-monotonic live delivery cursors\n");
        output.push_str("# TYPE trade_delivery_seq_regression_total counter\n");
        output.push_str(&format!(
            "trade_delivery_seq_regression_total {}\n",
            self.trade_delivery_seq_regression_total
                .load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP trade_user_attach_ms_sum Sum of user transaction attach latencies in ms\n",
        );
        output.push_str("# TYPE trade_user_attach_ms_sum counter\n");
        output.push_str(&format!(
            "trade_user_attach_ms_sum {}\n",
            self.trade_user_attach_ms_sum.load(Ordering::Relaxed)
        ));
        output.push_str(
            "# HELP trade_user_attach_ms_count Count of user transaction attach latency samples\n",
        );
        output.push_str("# TYPE trade_user_attach_ms_count counter\n");
        output.push_str(&format!(
            "trade_user_attach_ms_count {}\n",
            self.trade_user_attach_ms_count.load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP trade_projection_role_owner Whether this runtime owns a broker projection loop by projection type\n",
        );
        output.push_str("# TYPE trade_projection_role_owner gauge\n");
        output.push_str(&format!(
            "trade_projection_role_owner{{projection=\"pending\"}} {}\n",
            self.trade_projection_pending_role_owner
                .load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "trade_projection_role_owner{{projection=\"execution\"}} {}\n",
            self.trade_projection_execution_role_owner
                .load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "trade_projection_role_owner{{projection=\"completed\"}} {}\n",
            self.trade_projection_completed_role_owner
                .load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP status_missing_projected_row_total Total status lookups that had to fall back because the projected order row was missing\n",
        );
        output.push_str("# TYPE status_missing_projected_row_total counter\n");
        output.push_str(&format!(
            "status_missing_projected_row_total {}\n",
            self.status_missing_projected_row_total
                .load(Ordering::Relaxed)
        ));
        output.push_str(
            "# HELP terminal_cleanup_without_order_row_total Total terminal cleanup attempts that preserved payloads because no projected order row existed\n",
        );
        output.push_str("# TYPE terminal_cleanup_without_order_row_total counter\n");
        output.push_str(&format!(
            "terminal_cleanup_without_order_row_total {}\n",
            self.terminal_cleanup_without_order_row_total
                .load(Ordering::Relaxed)
        ));
        output.push_str(
            "# HELP synthetic_pending_status_served_total Total synthetic status responses served from pending payload fallback\n",
        );
        output.push_str("# TYPE synthetic_pending_status_served_total counter\n");
        output.push_str(&format!(
            "synthetic_pending_status_served_total {}\n",
            self.synthetic_pending_status_served_total
                .load(Ordering::Relaxed)
        ));
        output.push_str(
            "# HELP synthetic_terminal_status_served_total Total synthetic status responses served from terminal payload fallback\n",
        );
        output.push_str("# TYPE synthetic_terminal_status_served_total counter\n");
        output.push_str(&format!(
            "synthetic_terminal_status_served_total {}\n",
            self.synthetic_terminal_status_served_total
                .load(Ordering::Relaxed)
        ));

        if let Ok(guard) = self.trade_stage_latency_ms.lock() {
            output.push_str(
                "\n# HELP trade_stage_latency_ms_sum Sum of measured trade stage latencies in ms by pipeline and stage\n",
            );
            output.push_str("# TYPE trade_stage_latency_ms_sum counter\n");
            for ((pipeline, stage), (sum, _count)) in guard.iter() {
                output.push_str(&format!(
                    "trade_stage_latency_ms_sum{{pipeline=\"{}\",stage=\"{}\"}} {}\n",
                    pipeline, stage, sum
                ));
            }
            output.push_str(
                "# HELP trade_stage_latency_ms_count Count of measured trade stage latencies by pipeline and stage\n",
            );
            output.push_str("# TYPE trade_stage_latency_ms_count counter\n");
            for ((pipeline, stage), (_sum, count)) in guard.iter() {
                output.push_str(&format!(
                    "trade_stage_latency_ms_count{{pipeline=\"{}\",stage=\"{}\"}} {}\n",
                    pipeline, stage, count
                ));
            }
        }
        if let Ok(guard) = self.projection_batch_stats.lock() {
            output.push_str(
                "\n# HELP trade_projection_batch_size_sum Sum of projection batch sizes by pipeline and family\n",
            );
            output.push_str("# TYPE trade_projection_batch_size_sum counter\n");
            for ((pipeline, family), (sum, _count)) in guard.iter() {
                output.push_str(&format!(
                    "trade_projection_batch_size_sum{{pipeline=\"{}\",family=\"{}\"}} {}\n",
                    pipeline, family, sum
                ));
            }
            output.push_str(
                "# HELP trade_projection_batch_size_count Count of projection batch flushes by pipeline and family\n",
            );
            output.push_str("# TYPE trade_projection_batch_size_count counter\n");
            for ((pipeline, family), (_sum, count)) in guard.iter() {
                output.push_str(&format!(
                    "trade_projection_batch_size_count{{pipeline=\"{}\",family=\"{}\"}} {}\n",
                    pipeline, family, count
                ));
            }
        }
        if let Ok(guard) = self.projection_flush_latency_ms.lock() {
            output.push_str(
                "\n# HELP trade_projection_flush_latency_ms_sum Sum of projection flush latencies in ms by pipeline and family\n",
            );
            output.push_str("# TYPE trade_projection_flush_latency_ms_sum counter\n");
            for ((pipeline, family), (sum, _count)) in guard.iter() {
                output.push_str(&format!(
                    "trade_projection_flush_latency_ms_sum{{pipeline=\"{}\",family=\"{}\"}} {}\n",
                    pipeline, family, sum
                ));
            }
            output.push_str(
                "# HELP trade_projection_flush_latency_ms_count Count of projection flush latency samples by pipeline and family\n",
            );
            output.push_str("# TYPE trade_projection_flush_latency_ms_count counter\n");
            for ((pipeline, family), (_sum, count)) in guard.iter() {
                output.push_str(&format!(
                    "trade_projection_flush_latency_ms_count{{pipeline=\"{}\",family=\"{}\"}} {}\n",
                    pipeline, family, count
                ));
            }
        }

        output.push_str(
            "\n# HELP confirmation_shard_owned_count Number of confirmation shards currently leased by this worker\n",
        );
        output.push_str("# TYPE confirmation_shard_owned_count gauge\n");
        output.push_str(&format!(
            "confirmation_shard_owned_count {}\n",
            self.confirmation_shard_owned_count.load(Ordering::Relaxed)
        ));
        output.push_str(
            "# HELP confirmation_shard_lease_total Confirmation shard lease events by action\n",
        );
        output.push_str("# TYPE confirmation_shard_lease_total counter\n");
        output.push_str(&format!(
            "confirmation_shard_lease_total{{action=\"acquired\"}} {}\n",
            self.confirmation_shard_lease_acquired_total
                .load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "confirmation_shard_lease_total{{action=\"renewed\"}} {}\n",
            self.confirmation_shard_lease_renewed_total
                .load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "confirmation_shard_lease_total{{action=\"lost\"}} {}\n",
            self.confirmation_shard_lease_lost_total
                .load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "confirmation_shard_lease_total{{action=\"stolen\"}} {}\n",
            self.confirmation_shard_lease_stolen_total
                .load(Ordering::Relaxed)
        ));
        output.push_str(
            "\n# HELP jupiter_mode_manual_unexpected_total Total managed Jupiter quotes that unexpectedly returned manual mode without an explicit manual override\n",
        );
        output.push_str("# TYPE jupiter_mode_manual_unexpected_total counter\n");
        output.push_str(&format!(
            "jupiter_mode_manual_unexpected_total {}\n",
            self.jupiter_mode_manual_unexpected_total
                .load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP trade_lifecycle_transition_total Total trade lifecycle transitions\n",
        );
        output.push_str("# TYPE trade_lifecycle_transition_total counter\n");
        output.push_str(&format!(
            "trade_lifecycle_transition_total{{from=\"queued\",to=\"pending\"}} {}\n",
            self.lifecycle_queued_pending_total.load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "trade_lifecycle_transition_total{{from=\"pending\",to=\"confirmed\"}} {}\n",
            self.lifecycle_pending_confirmed_total
                .load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "trade_lifecycle_transition_total{{from=\"pending\",to=\"failed\"}} {}\n",
            self.lifecycle_pending_failed_total.load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "trade_lifecycle_transition_total{{from=\"queued\",to=\"failed\"}} {}\n",
            self.lifecycle_queued_failed_total.load(Ordering::Relaxed)
        ));

        output
    }
}

static TRADING_LIFECYCLE_METRICS: std::sync::OnceLock<TradingLifecycleMetrics> =
    std::sync::OnceLock::new();

pub fn trading_lifecycle_metrics() -> &'static TradingLifecycleMetrics {
    TRADING_LIFECYCLE_METRICS.get_or_init(TradingLifecycleMetrics::new)
}

/// In-memory SOL price read/fallback metrics.
#[derive(Debug, Default)]
pub struct SolPriceMetrics {
    read_total: AtomicU64,
    cache_hit_total: AtomicU64,
    fallback_total: AtomicU64,
    fallback_cache_miss_total: AtomicU64,
    fallback_cache_error_total: AtomicU64,
    fallback_parse_error_total: AtomicU64,
    fallback_cache_unavailable_total: AtomicU64,
}

impl SolPriceMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_read(&self) {
        self.read_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_cache_hit(&self) {
        self.cache_hit_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_fallback_reason(&self, reason: &str) {
        self.fallback_total.fetch_add(1, Ordering::Relaxed);
        match reason {
            "cache_miss" => {
                self.fallback_cache_miss_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            "cache_error" => {
                self.fallback_cache_error_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            "parse_error" => {
                self.fallback_parse_error_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            "cache_unavailable" => {
                self.fallback_cache_unavailable_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
    }

    pub fn export_prometheus(&self) -> String {
        let mut output = String::new();
        output.push_str("\n# HELP sol_price_read_total Total SOL/USD cache read attempts\n");
        output.push_str("# TYPE sol_price_read_total counter\n");
        output.push_str(&format!(
            "sol_price_read_total {}\n",
            self.read_total.load(Ordering::Relaxed)
        ));

        output.push_str("\n# HELP sol_price_cache_hit_total Total SOL/USD cache hits\n");
        output.push_str("# TYPE sol_price_cache_hit_total counter\n");
        output.push_str(&format!(
            "sol_price_cache_hit_total {}\n",
            self.cache_hit_total.load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP sol_price_fallback_total Total SOL/USD fallback responses to default value\n",
        );
        output.push_str("# TYPE sol_price_fallback_total counter\n");
        output.push_str(&format!(
            "sol_price_fallback_total {}\n",
            self.fallback_total.load(Ordering::Relaxed)
        ));

        output
            .push_str("\n# HELP sol_price_fallback_reason_total SOL/USD fallback reason counts\n");
        output.push_str("# TYPE sol_price_fallback_reason_total counter\n");
        output.push_str(&format!(
            "sol_price_fallback_reason_total{{reason=\"cache_miss\"}} {}\n",
            self.fallback_cache_miss_total.load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "sol_price_fallback_reason_total{{reason=\"cache_error\"}} {}\n",
            self.fallback_cache_error_total.load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "sol_price_fallback_reason_total{{reason=\"parse_error\"}} {}\n",
            self.fallback_parse_error_total.load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "sol_price_fallback_reason_total{{reason=\"cache_unavailable\"}} {}\n",
            self.fallback_cache_unavailable_total
                .load(Ordering::Relaxed)
        ));

        output
    }

    #[cfg(test)]
    pub fn fallback_reason_count(&self, reason: &str) -> u64 {
        match reason {
            "cache_miss" => self.fallback_cache_miss_total.load(Ordering::Relaxed),
            "cache_error" => self.fallback_cache_error_total.load(Ordering::Relaxed),
            "parse_error" => self.fallback_parse_error_total.load(Ordering::Relaxed),
            "cache_unavailable" => self
                .fallback_cache_unavailable_total
                .load(Ordering::Relaxed),
            _ => 0,
        }
    }
}

static SOL_PRICE_METRICS: std::sync::OnceLock<SolPriceMetrics> = std::sync::OnceLock::new();

pub fn sol_price_metrics() -> &'static SolPriceMetrics {
    SOL_PRICE_METRICS.get_or_init(SolPriceMetrics::new)
}

/// In-memory user balance WS publication metrics.
#[derive(Debug, Default)]
pub struct UserBalanceWsMetrics {
    published_snapshot_v1_total: AtomicU64,
    published_invalidate_v1_total: AtomicU64,
    published_snapshot_v2_total: AtomicU64,
    published_invalidate_v2_total: AtomicU64,
    published_invalidate_reconcile_total: AtomicU64,
    publish_fail_total: AtomicU64,
    snapshot_build_ms_sum: AtomicU64,
    snapshot_build_ms_count: AtomicU64,
}

impl UserBalanceWsMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_published(&self, mode: &str, source: &str) {
        match (mode, source) {
            ("snapshot", "v1") => {
                self.published_snapshot_v1_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            ("invalidate", "v1") => {
                self.published_invalidate_v1_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            ("snapshot", "v2") => {
                self.published_snapshot_v2_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            ("invalidate", "v2") => {
                self.published_invalidate_v2_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            ("invalidate", "reconcile") => {
                self.published_invalidate_reconcile_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
    }

    pub fn record_publish_fail(&self) {
        self.publish_fail_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_snapshot_build_ms(&self, value: u64) {
        self.snapshot_build_ms_sum
            .fetch_add(value, Ordering::Relaxed);
        self.snapshot_build_ms_count.fetch_add(1, Ordering::Relaxed);
    }

    pub fn export_prometheus(&self) -> String {
        let mut output = String::new();

        output.push_str(
            "\n# HELP ws_user_balance_published_total Total user balance WS messages published\n",
        );
        output.push_str("# TYPE ws_user_balance_published_total counter\n");
        output.push_str(&format!(
            "ws_user_balance_published_total{{mode=\"snapshot\",source=\"v1\"}} {}\n",
            self.published_snapshot_v1_total.load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "ws_user_balance_published_total{{mode=\"invalidate\",source=\"v1\"}} {}\n",
            self.published_invalidate_v1_total.load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "ws_user_balance_published_total{{mode=\"snapshot\",source=\"v2\"}} {}\n",
            self.published_snapshot_v2_total.load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "ws_user_balance_published_total{{mode=\"invalidate\",source=\"v2\"}} {}\n",
            self.published_invalidate_v2_total.load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "ws_user_balance_published_total{{mode=\"invalidate\",source=\"reconcile\"}} {}\n",
            self.published_invalidate_reconcile_total
                .load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP ws_user_balance_publish_fail_total Total failed user balance WS publish attempts\n",
        );
        output.push_str("# TYPE ws_user_balance_publish_fail_total counter\n");
        output.push_str(&format!(
            "ws_user_balance_publish_fail_total {}\n",
            self.publish_fail_total.load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP user_balance_snapshot_build_ms_sum Sum of user balance snapshot build latency in ms\n",
        );
        output.push_str("# TYPE user_balance_snapshot_build_ms_sum counter\n");
        output.push_str(&format!(
            "user_balance_snapshot_build_ms_sum {}\n",
            self.snapshot_build_ms_sum.load(Ordering::Relaxed)
        ));
        output.push_str(
            "# HELP user_balance_snapshot_build_ms_count Count of user balance snapshot builds\n",
        );
        output.push_str("# TYPE user_balance_snapshot_build_ms_count counter\n");
        output.push_str(&format!(
            "user_balance_snapshot_build_ms_count {}\n",
            self.snapshot_build_ms_count.load(Ordering::Relaxed)
        ));

        output
    }
}

static USER_BALANCE_WS_METRICS: std::sync::OnceLock<UserBalanceWsMetrics> =
    std::sync::OnceLock::new();

pub fn user_balance_ws_metrics() -> &'static UserBalanceWsMetrics {
    USER_BALANCE_WS_METRICS.get_or_init(UserBalanceWsMetrics::new)
}

/// In-memory realtime graph metrics for public trade fast path and WS delivery wiring.
#[derive(Debug, Default)]
pub struct GraphRealtimeMetrics {
    confirmed_trade_fast_path_published_total: AtomicU64,
    confirmed_trade_fast_path_failed_total: AtomicU64,
    confirmed_trade_fast_path_last_published_at_ms: AtomicU64,
    ws_ohlc_subscribe_fail_total: AtomicU64,
}

impl GraphRealtimeMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_confirmed_trade_fast_path_published(&self) {
        self.confirmed_trade_fast_path_published_total
            .fetch_add(1, Ordering::Relaxed);
        self.confirmed_trade_fast_path_last_published_at_ms.store(
            chrono::Utc::now().timestamp_millis().max(0) as u64,
            Ordering::Relaxed,
        );
    }

    pub fn record_confirmed_trade_fast_path_failed(&self) {
        self.confirmed_trade_fast_path_failed_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_ws_ohlc_subscribe_fail(&self) {
        self.ws_ohlc_subscribe_fail_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn export_prometheus(&self) -> String {
        let mut output = String::new();

        output.push_str(
            "\n# HELP graph_confirmed_trade_fast_path_published_total Total confirmed public fast-path publishes\n",
        );
        output.push_str("# TYPE graph_confirmed_trade_fast_path_published_total counter\n");
        output.push_str(&format!(
            "graph_confirmed_trade_fast_path_published_total {}\n",
            self.confirmed_trade_fast_path_published_total
                .load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP graph_confirmed_trade_fast_path_failed_total Total confirmed public fast-path publish failures\n",
        );
        output.push_str("# TYPE graph_confirmed_trade_fast_path_failed_total counter\n");
        output.push_str(&format!(
            "graph_confirmed_trade_fast_path_failed_total {}\n",
            self.confirmed_trade_fast_path_failed_total
                .load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP graph_confirmed_trade_fast_path_last_published_at_ms Last successful confirmed public fast-path publish timestamp in ms since epoch\n",
        );
        output.push_str("# TYPE graph_confirmed_trade_fast_path_last_published_at_ms gauge\n");
        output.push_str(&format!(
            "graph_confirmed_trade_fast_path_last_published_at_ms {}\n",
            self.confirmed_trade_fast_path_last_published_at_ms
                .load(Ordering::Relaxed)
        ));

        output.push_str(
            "\n# HELP ws_ohlc_subscribe_fail_total Total websocket OHLC subscribe failures after snapshot resolution\n",
        );
        output.push_str("# TYPE ws_ohlc_subscribe_fail_total counter\n");
        output.push_str(&format!(
            "ws_ohlc_subscribe_fail_total {}\n",
            self.ws_ohlc_subscribe_fail_total.load(Ordering::Relaxed)
        ));

        output
    }
}

static GRAPH_REALTIME_METRICS: std::sync::OnceLock<GraphRealtimeMetrics> =
    std::sync::OnceLock::new();

pub fn graph_realtime_metrics() -> &'static GraphRealtimeMetrics {
    GRAPH_REALTIME_METRICS.get_or_init(GraphRealtimeMetrics::new)
}

/// Default alert thresholds for job metrics
#[derive(Debug, Clone)]
pub struct AlertThresholds {
    pub max_queue_depth: i64,
    #[allow(dead_code)]
    pub max_job_latency_seconds: u64,
    pub min_worker_utilization_percent: f64,
    pub max_worker_utilization_percent: f64,
}

impl Default for AlertThresholds {
    fn default() -> Self {
        Self {
            max_queue_depth: 100,                 // Alert if any queue exceeds 100 jobs
            max_job_latency_seconds: 300,         // Alert if job takes more than 5 minutes
            min_worker_utilization_percent: 10.0, // Alert if workers are idle
            max_worker_utilization_percent: 90.0, // Alert if workers are saturated
        }
    }
}

impl AlertThresholds {
    pub fn from_env() -> Self {
        Self {
            max_queue_depth: std::env::var("ALERT_THRESHOLD_QUEUE_DEPTH")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(100),
            max_job_latency_seconds: std::env::var("ALERT_THRESHOLD_JOB_LATENCY_SECONDS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(300),
            min_worker_utilization_percent: std::env::var("ALERT_THRESHOLD_MIN_UTILIZATION")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(10.0),
            max_worker_utilization_percent: std::env::var("ALERT_THRESHOLD_MAX_UTILIZATION")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(90.0),
        }
    }
}

