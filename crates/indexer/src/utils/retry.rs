//! Retry utilities with exponential backoff for fault-tolerant indexer operations.
//!
//! This module provides retry logic to handle transient failures in gRPC connections
//! and other indexer operations, preventing data loss from temporary outages.

use std::time::Duration;
use tokio::time::sleep;
use tracing::{error, info, warn};

/// Configuration for retry behavior with exponential backoff.
#[derive(Debug, Clone)]
pub struct RetryConfig {
    /// Whether retry is enabled (can be disabled via env var)
    pub enabled: bool,
    /// Initial delay before first retry (ms)
    pub initial_delay_ms: u64,
    /// Maximum delay between retries (ms)
    pub max_delay_ms: u64,
    /// Multiplier for exponential backoff (e.g., 2.0 doubles delay each retry)
    pub backoff_multiplier: f64,
    /// Maximum number of retries (0 = infinite)
    pub max_retries: u32,
    /// Optional jitter factor (0.0-1.0) to prevent thundering herd
    pub jitter_factor: f64,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            initial_delay_ms: 1_000, // 1 second
            max_delay_ms: 300_000,   // 5 minutes
            backoff_multiplier: 2.0,
            max_retries: 0,     // Infinite retries by default
            jitter_factor: 0.1, // 10% jitter
        }
    }
}

impl RetryConfig {
    /// Load retry configuration from environment variables.
    ///
    /// Environment variables:
    /// - `INDEXER_RETRY_ENABLED`: Enable/disable retry (default: true)
    /// - `INDEXER_RETRY_INITIAL_DELAY_MS`: Initial delay in ms (default: 1000)
    /// - `INDEXER_RETRY_MAX_DELAY_MS`: Max delay in ms (default: 300000)
    /// - `INDEXER_RETRY_BACKOFF_MULTIPLIER`: Backoff multiplier (default: 2.0)
    /// - `INDEXER_RETRY_MAX_RETRIES`: Max retry attempts, 0=infinite (default: 0)
    /// - `INDEXER_RETRY_JITTER_FACTOR`: Jitter factor 0.0-1.0 (default: 0.1)
    pub fn from_env() -> Self {
        Self {
            enabled: std::env::var("INDEXER_RETRY_ENABLED")
                .map(|v| v.to_lowercase() != "false" && v != "0")
                .unwrap_or(true),
            initial_delay_ms: std::env::var("INDEXER_RETRY_INITIAL_DELAY_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(1_000),
            max_delay_ms: std::env::var("INDEXER_RETRY_MAX_DELAY_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(300_000),
            backoff_multiplier: std::env::var("INDEXER_RETRY_BACKOFF_MULTIPLIER")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(2.0),
            max_retries: std::env::var("INDEXER_RETRY_MAX_RETRIES")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
            jitter_factor: std::env::var("INDEXER_RETRY_JITTER_FACTOR")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0.1),
        }
    }

    /// Calculate delay for a given attempt number (0-indexed).
    pub fn calculate_delay(&self, attempt: u32) -> Duration {
        let base_delay =
            self.initial_delay_ms as f64 * self.backoff_multiplier.powi(attempt as i32);
        let capped_delay = base_delay.min(self.max_delay_ms as f64);

        // Apply jitter
        let jitter = if self.jitter_factor > 0.0 {
            let jitter_range = capped_delay * self.jitter_factor;
            // Simple pseudo-random jitter using attempt number
            let jitter_offset = (attempt as f64 * 0.618033988749895).fract() * jitter_range;
            jitter_offset - (jitter_range / 2.0)
        } else {
            0.0
        };

        let final_delay = (capped_delay + jitter).max(0.0) as u64;
        Duration::from_millis(final_delay)
    }

    /// Check if we should continue retrying.
    pub fn should_retry(&self, attempt: u32) -> bool {
        if !self.enabled {
            return false;
        }
        if self.max_retries == 0 {
            return true; // Infinite retries
        }
        attempt < self.max_retries
    }
}

/// Execute an async operation with exponential backoff retry.
///
/// # Type Parameters
/// - `F`: Factory function that creates the future to execute
/// - `Fut`: The future type returned by the factory
/// - `T`: The success type
/// - `E`: The error type (must implement Display)
///
/// # Arguments
/// - `config`: Retry configuration
/// - `operation_name`: Name for logging purposes
/// - `operation`: Factory function that creates a new future for each attempt
///
/// # Returns
/// - `Ok(T)` if the operation succeeds
/// - `Err(E)` if max retries exceeded or retry is disabled
pub async fn with_retry<F, Fut, T, E>(
    config: &RetryConfig,
    operation_name: &str,
    mut operation: F,
) -> Result<T, E>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, E>>,
    E: std::fmt::Display,
{
    let mut attempt = 0u32;

    loop {
        match operation().await {
            Ok(result) => {
                if attempt > 0 {
                    info!(
                        operation = operation_name,
                        attempt = attempt + 1,
                        "Operation succeeded after retry"
                    );
                }
                return Ok(result);
            }
            Err(e) => {
                if !config.should_retry(attempt) {
                    error!(
                        operation = operation_name,
                        attempt = attempt + 1,
                        error = %e,
                        "Operation failed, max retries exceeded or retry disabled"
                    );
                    return Err(e);
                }

                let delay = config.calculate_delay(attempt);
                warn!(
                    operation = operation_name,
                    attempt = attempt + 1,
                    delay_ms = delay.as_millis(),
                    error = %e,
                    "Operation failed, retrying after delay"
                );

                sleep(delay).await;
                attempt += 1;
            }
        }
    }
}

/// Helper struct for tracking retry statistics.
#[derive(Debug, Default)]
pub struct RetryStats {
    pub total_attempts: u64,
    pub successful_retries: u64,
    pub failed_retries: u64,
    pub total_retry_delay_ms: u64,
}

impl RetryStats {
    pub fn record_attempt(&mut self) {
        self.total_attempts += 1;
    }

    pub fn record_success_after_retry(&mut self) {
        self.successful_retries += 1;
    }

    pub fn record_failure(&mut self) {
        self.failed_retries += 1;
    }

    pub fn record_delay(&mut self, delay_ms: u64) {
        self.total_retry_delay_ms += delay_ms;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_retry_config_default() {
        let config = RetryConfig::default();
        assert!(config.enabled);
        assert_eq!(config.initial_delay_ms, 1_000);
        assert_eq!(config.max_delay_ms, 300_000);
        assert_eq!(config.backoff_multiplier, 2.0);
        assert_eq!(config.max_retries, 0);
    }

    #[test]
    fn test_calculate_delay_exponential() {
        let config = RetryConfig {
            jitter_factor: 0.0, // Disable jitter for deterministic test
            ..Default::default()
        };

        assert_eq!(config.calculate_delay(0), Duration::from_millis(1_000));
        assert_eq!(config.calculate_delay(1), Duration::from_millis(2_000));
        assert_eq!(config.calculate_delay(2), Duration::from_millis(4_000));
        assert_eq!(config.calculate_delay(3), Duration::from_millis(8_000));
    }

    #[test]
    fn test_calculate_delay_capped() {
        let config = RetryConfig {
            initial_delay_ms: 100_000,
            max_delay_ms: 300_000,
            jitter_factor: 0.0,
            ..Default::default()
        };

        // 100_000 * 2^3 = 800_000, but capped at 300_000
        assert_eq!(config.calculate_delay(3), Duration::from_millis(300_000));
    }

    #[test]
    fn test_should_retry_infinite() {
        let config = RetryConfig {
            max_retries: 0,
            ..Default::default()
        };

        assert!(config.should_retry(0));
        assert!(config.should_retry(100));
        assert!(config.should_retry(1000));
    }

    #[test]
    fn test_should_retry_limited() {
        let config = RetryConfig {
            max_retries: 3,
            ..Default::default()
        };

        assert!(config.should_retry(0));
        assert!(config.should_retry(1));
        assert!(config.should_retry(2));
        assert!(!config.should_retry(3));
        assert!(!config.should_retry(4));
    }

    #[test]
    fn test_should_retry_disabled() {
        let config = RetryConfig {
            enabled: false,
            ..Default::default()
        };

        assert!(!config.should_retry(0));
    }

    #[tokio::test]
    async fn test_with_retry_succeeds_first_try() {
        let config = RetryConfig::default();
        let mut call_count = 0;

        let result = with_retry(&config, "test_op", || {
            call_count += 1;
            async { Ok::<_, &str>("success") }
        })
        .await;

        assert_eq!(result, Ok("success"));
        assert_eq!(call_count, 1);
    }

    #[tokio::test]
    async fn test_with_retry_succeeds_after_failures() {
        let config = RetryConfig {
            initial_delay_ms: 1, // Fast for testing
            max_retries: 5,
            jitter_factor: 0.0,
            ..Default::default()
        };
        let mut call_count = 0;

        let result = with_retry(&config, "test_op", || {
            call_count += 1;
            async move {
                if call_count < 3 {
                    Err("transient error")
                } else {
                    Ok("success")
                }
            }
        })
        .await;

        assert_eq!(result, Ok("success"));
        assert_eq!(call_count, 3);
    }

    #[tokio::test]
    async fn test_with_retry_fails_after_max_retries() {
        let config = RetryConfig {
            initial_delay_ms: 1, // Fast for testing
            max_retries: 2,
            jitter_factor: 0.0,
            ..Default::default()
        };
        let mut call_count = 0;

        let result = with_retry(&config, "test_op", || {
            call_count += 1;
            async { Err::<(), _>("persistent error") }
        })
        .await;

        assert_eq!(result, Err("persistent error"));
        // max_retries=2 means: initial attempt (0) + 2 retries (1, 2) = 3 total attempts
        // The retry loop checks should_retry(attempt) where attempt=0,1 pass, attempt=2 fails
        assert_eq!(call_count, 3);
    }
}
