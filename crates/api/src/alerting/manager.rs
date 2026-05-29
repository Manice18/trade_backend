use anyhow::Result;
use chrono::{DateTime, Utc};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;

use crate::metrics::{AlertThresholds, JobQueueMetrics, WorkerPoolMetrics};

use super::slack::SlackClient;
use super::types::{Alert, AlertSeverity};

#[derive(Debug, Clone)]
struct AlertState {
    #[allow(dead_code)]
    fingerprint: String,
    last_sent: DateTime<Utc>,
    count: u64,
}

#[derive(Clone)]
pub struct AlertManager {
    slack_client: Option<SlackClient>,
    alert_state: Arc<RwLock<HashMap<String, AlertState>>>,
    stall_windows: Arc<RwLock<HashMap<String, u32>>>,
    thresholds: AlertThresholds,
}

impl AlertManager {
    pub fn new(slack_client: Option<SlackClient>, thresholds: AlertThresholds) -> Self {
        Self {
            slack_client,
            alert_state: Arc::new(RwLock::new(HashMap::new())),
            stall_windows: Arc::new(RwLock::new(HashMap::new())),
            thresholds,
        }
    }

    pub async fn send_alert(&self, alert: Alert) -> Result<()> {
        // Check if alert should be sent (rate limiting)
        if !self.should_send_alert(&alert).await {
            tracing::debug!(
                fingerprint = %alert.fingerprint,
                "Alert suppressed due to rate limiting"
            );
            return Ok(());
        }

        // Send to Slack if configured
        if let Some(slack) = &self.slack_client {
            if let Err(e) = slack.send_alert(&alert).await {
                tracing::error!(
                    error = %e,
                    alert_title = %alert.title,
                    "Failed to send Slack alert"
                );
            }
        } else {
            tracing::debug!(
                alert_title = %alert.title,
                "Slack not configured, alert logged only"
            );
        }

        // Send to Sentry as breadcrumb
        sentry::add_breadcrumb(sentry::Breadcrumb {
            message: Some(alert.title.clone()),
            level: match alert.severity {
                AlertSeverity::Critical => sentry::Level::Error,
                AlertSeverity::High => sentry::Level::Error,
                AlertSeverity::Medium => sentry::Level::Warning,
                AlertSeverity::Low => sentry::Level::Info,
            },
            category: Some("alert".into()),
            ..Default::default()
        });

        // Update alert state
        self.update_alert_state(&alert).await;

        Ok(())
    }

    async fn should_send_alert(&self, alert: &Alert) -> bool {
        let state = self.alert_state.read().await;

        if let Some(last_alert) = state.get(&alert.fingerprint) {
            let cooldown = match alert.severity {
                AlertSeverity::Critical => Duration::from_secs(600), // 10 min
                AlertSeverity::High => Duration::from_secs(1800),    // 30 min
                AlertSeverity::Medium => Duration::from_secs(3600),  // 60 min
                AlertSeverity::Low => Duration::from_secs(10800),    // 180 min
            };

            let elapsed = Utc::now() - last_alert.last_sent;
            let elapsed_duration = elapsed.to_std().unwrap_or(Duration::ZERO);

            if elapsed_duration <= cooldown {
                tracing::debug!(
                    fingerprint = %alert.fingerprint,
                    elapsed_secs = elapsed_duration.as_secs(),
                    cooldown_secs = cooldown.as_secs(),
                    "Alert within cooldown period"
                );
                return false;
            }
        }

        true
    }

    async fn update_alert_state(&self, alert: &Alert) {
        let mut state = self.alert_state.write().await;

        if let Some(existing) = state.get_mut(&alert.fingerprint) {
            existing.last_sent = Utc::now();
            existing.count += 1;
        } else {
            state.insert(
                alert.fingerprint.clone(),
                AlertState {
                    fingerprint: alert.fingerprint.clone(),
                    last_sent: Utc::now(),
                    count: 1,
                },
            );
        }
    }

    pub async fn check_metrics_alerts(
        &self,
        queue_metrics: &[JobQueueMetrics],
        worker_metrics: Option<&WorkerPoolMetrics>,
    ) {
        // Check queue depth thresholds
        for metric in queue_metrics {
            if metric.queue_depth > self.thresholds.max_queue_depth {
                let mut context = HashMap::new();
                context.insert("queue".to_string(), metric.queue_name.clone());
                context.insert("depth".to_string(), metric.queue_depth.to_string());
                context.insert(
                    "threshold".to_string(),
                    self.thresholds.max_queue_depth.to_string(),
                );

                let alert = Alert {
                    fingerprint: format!("queue-depth-high-{}", metric.queue_name),
                    severity: AlertSeverity::High,
                    title: "High Queue Depth Detected".to_string(),
                    message: format!(
                        "Queue {} has {} jobs pending (threshold: {})",
                        metric.queue_name, metric.queue_depth, self.thresholds.max_queue_depth
                    ),
                    context,
                };

                if let Err(e) = self.send_alert(alert).await {
                    tracing::error!(
                        error = %e,
                        queue = %metric.queue_name,
                        "Failed to send queue depth alert"
                    );
                }
            }
        }

        self.check_trading_queue_stall_alert(queue_metrics).await;

        // Check worker utilization if available
        if let Some(worker_metrics) = worker_metrics {
            // High utilization alert
            if worker_metrics.utilization_percent > self.thresholds.max_worker_utilization_percent {
                let mut context = HashMap::new();
                context.insert(
                    "utilization".to_string(),
                    format!("{:.1}%", worker_metrics.utilization_percent),
                );
                context.insert(
                    "threshold".to_string(),
                    format!("{:.1}%", self.thresholds.max_worker_utilization_percent),
                );
                context.insert(
                    "active_jobs".to_string(),
                    worker_metrics.active_jobs.to_string(),
                );
                context.insert(
                    "total_workers".to_string(),
                    worker_metrics.total_workers.to_string(),
                );

                let alert = Alert {
                    fingerprint: "worker-utilization-high".to_string(),
                    severity: AlertSeverity::Medium,
                    title: "High Worker Utilization".to_string(),
                    message: format!(
                        "Worker utilization at {:.1}% (threshold: {:.1}%). Consider scaling worker pool.",
                        worker_metrics.utilization_percent,
                        self.thresholds.max_worker_utilization_percent
                    ),
                    context,
                };

                if let Err(e) = self.send_alert(alert).await {
                    tracing::error!(error = %e, "Failed to send high utilization alert");
                }
            }

            // Low utilization alert
            if worker_metrics.utilization_percent < self.thresholds.min_worker_utilization_percent
                && worker_metrics.total_workers > 1
            {
                let mut context = HashMap::new();
                context.insert(
                    "utilization".to_string(),
                    format!("{:.1}%", worker_metrics.utilization_percent),
                );
                context.insert(
                    "threshold".to_string(),
                    format!("{:.1}%", self.thresholds.min_worker_utilization_percent),
                );
                context.insert(
                    "active_jobs".to_string(),
                    worker_metrics.active_jobs.to_string(),
                );
                context.insert(
                    "total_workers".to_string(),
                    worker_metrics.total_workers.to_string(),
                );

                let alert = Alert {
                    fingerprint: "worker-utilization-low".to_string(),
                    severity: AlertSeverity::Low,
                    title: "Low Worker Utilization".to_string(),
                    message: format!(
                        "Worker utilization at {:.1}% (threshold: {:.1}%). Consider reducing worker pool size.",
                        worker_metrics.utilization_percent,
                        self.thresholds.min_worker_utilization_percent
                    ),
                    context,
                };

                if let Err(e) = self.send_alert(alert).await {
                    tracing::error!(error = %e, "Failed to send low utilization alert");
                }
            }
        }
    }

    async fn check_trading_queue_stall_alert(&self, queue_metrics: &[JobQueueMetrics]) {
        let Some(metric) = queue_metrics
            .iter()
            .find(|m| m.queue_name == "jobs:trading")
        else {
            return;
        };

        let min_rate = std::env::var("TRADING_QUEUE_STALL_MIN_RATE_PER_MIN")
            .ok()
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or(0.1);
        let required_windows = std::env::var("TRADING_QUEUE_STALL_REQUIRED_WINDOWS")
            .ok()
            .and_then(|v| v.parse::<u32>().ok())
            .unwrap_or(3);

        let is_stalled = metric.queue_depth > self.thresholds.max_queue_depth
            && metric.processing_rate <= min_rate;

        let mut windows = self.stall_windows.write().await;
        let entry = windows.entry(metric.queue_name.clone()).or_insert(0);
        if is_stalled {
            *entry += 1;
        } else {
            *entry = 0;
        }

        if *entry < required_windows {
            return;
        }

        let mut context = HashMap::new();
        context.insert("queue".to_string(), metric.queue_name.clone());
        context.insert("depth".to_string(), metric.queue_depth.to_string());
        context.insert(
            "processing_rate".to_string(),
            format!("{:.4}", metric.processing_rate),
        );
        context.insert("required_windows".to_string(), required_windows.to_string());

        let alert = Alert {
            fingerprint: "trading-queue-stalled".to_string(),
            severity: AlertSeverity::Critical,
            title: "Trading Queue Stalled".to_string(),
            message: format!(
                "Trading queue depth is {} with near-zero throughput ({:.4} jobs/min) for {} checks",
                metric.queue_depth, metric.processing_rate, required_windows
            ),
            context,
        };

        if let Err(e) = self.send_alert(alert).await {
            tracing::error!(error = %e, "Failed to send trading queue stall alert");
        }
    }
}
