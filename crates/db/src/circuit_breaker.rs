//! Database Circuit Breaker for fault-tolerant query execution.
//!
//! This module provides circuit breaker protection for database queries,
//! preventing cascade failures when the database is under stress or unavailable.
//!
//! # States
//!
//! - **Closed**: Normal operation, queries execute normally
//! - **Open**: Circuit is open, queries fail fast without hitting the database
//! - **HalfOpen**: Testing if database has recovered by allowing limited queries
//!
//! # Usage
//!
//! ```rust,ignore
//! let cb = DbCircuitBreaker::new(DbCircuitBreakerConfig::default());
//!
//! // Wrap your database query
//! let result = cb.execute(|| async {
//!     sqlx::query("SELECT * FROM users WHERE id = $1")
//!         .bind(user_id)
//!         .fetch_one(pool)
//!         .await
//! }).await;
//! ```

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tracing::{debug, info, warn};

/// Circuit breaker states.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircuitState {
    /// Normal operation, queries execute.
    Closed,
    /// Circuit is open, queries fail fast.
    Open,
    /// Testing if database has recovered.
    HalfOpen,
}

/// Configuration for the database circuit breaker.
#[derive(Debug, Clone)]
pub struct DbCircuitBreakerConfig {
    /// Whether the circuit breaker is enabled.
    pub enabled: bool,
    /// Number of consecutive failures before opening the circuit.
    pub failure_threshold: usize,
    /// Number of consecutive successes in HalfOpen state before closing.
    pub success_threshold: usize,
    /// Duration to wait before transitioning from Open to HalfOpen.
    pub timeout: Duration,
    /// Maximum number of requests to allow in HalfOpen state.
    pub half_open_max_requests: usize,
}

impl Default for DbCircuitBreakerConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            failure_threshold: 5,
            success_threshold: 2,
            timeout: Duration::from_secs(30),
            half_open_max_requests: 3,
        }
    }
}

impl DbCircuitBreakerConfig {
    /// Load configuration from environment variables.
    ///
    /// Environment variables:
    /// - `DB_CIRCUIT_BREAKER_ENABLED`: Enable/disable (default: true)
    /// - `DB_CB_FAILURE_THRESHOLD`: Failures before opening (default: 5)
    /// - `DB_CB_SUCCESS_THRESHOLD`: Successes to close (default: 2)
    /// - `DB_CB_TIMEOUT_SECS`: Timeout in seconds (default: 30)
    /// - `DB_CB_HALF_OPEN_MAX_REQUESTS`: Max requests in half-open (default: 3)
    pub fn from_env() -> Self {
        Self {
            enabled: std::env::var("DB_CIRCUIT_BREAKER_ENABLED")
                .map(|v| v.to_lowercase() != "false" && v != "0")
                .unwrap_or(true),
            failure_threshold: std::env::var("DB_CB_FAILURE_THRESHOLD")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(5),
            success_threshold: std::env::var("DB_CB_SUCCESS_THRESHOLD")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(2),
            timeout: Duration::from_secs(
                std::env::var("DB_CB_TIMEOUT_SECS")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(30),
            ),
            half_open_max_requests: std::env::var("DB_CB_HALF_OPEN_MAX_REQUESTS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(3),
        }
    }
}

/// Internal state tracking.
struct InternalState {
    state: CircuitState,
    failure_count: usize,
    success_count: usize,
    last_state_change: Instant,
    half_open_requests: usize,
}

/// Database circuit breaker for protecting queries.
pub struct DbCircuitBreaker {
    config: DbCircuitBreakerConfig,
    state: Arc<RwLock<InternalState>>,
    // Metrics
    total_failures: AtomicU64,
    total_successes: AtomicU64,
    total_rejections: AtomicU64,
    state_transitions: AtomicUsize,
}

impl DbCircuitBreaker {
    /// Create a new circuit breaker with the given configuration.
    pub fn new(config: DbCircuitBreakerConfig) -> Self {
        info!(
            enabled = config.enabled,
            failure_threshold = config.failure_threshold,
            success_threshold = config.success_threshold,
            timeout_secs = config.timeout.as_secs(),
            "Database circuit breaker initialized"
        );

        Self {
            config,
            state: Arc::new(RwLock::new(InternalState {
                state: CircuitState::Closed,
                failure_count: 0,
                success_count: 0,
                last_state_change: Instant::now(),
                half_open_requests: 0,
            })),
            total_failures: AtomicU64::new(0),
            total_successes: AtomicU64::new(0),
            total_rejections: AtomicU64::new(0),
            state_transitions: AtomicUsize::new(0),
        }
    }

    /// Create a circuit breaker from environment variables.
    pub fn from_env() -> Self {
        Self::new(DbCircuitBreakerConfig::from_env())
    }

    /// Check if the circuit breaker is enabled.
    pub fn is_enabled(&self) -> bool {
        self.config.enabled
    }

    /// Execute a query through the circuit breaker.
    ///
    /// If the circuit is open, returns `CircuitOpen` error without executing the query.
    /// Otherwise, executes the query and updates the circuit state based on the result.
    pub async fn execute<F, Fut, T, E>(&self, f: F) -> Result<T, DbCircuitBreakerError<E>>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<T, E>>,
    {
        // If disabled, just run the query directly
        if !self.config.enabled {
            return f().await.map_err(DbCircuitBreakerError::QueryFailed);
        }

        // Check if we should allow this request
        if !self.should_allow_request().await {
            self.total_rejections.fetch_add(1, Ordering::Relaxed);
            debug!("Database query rejected: circuit breaker is open");
            return Err(DbCircuitBreakerError::CircuitOpen);
        }

        // Execute the query
        match f().await {
            Ok(result) => {
                self.on_success().await;
                Ok(result)
            }
            Err(err) => {
                self.on_failure().await;
                Err(DbCircuitBreakerError::QueryFailed(err))
            }
        }
    }

    /// Check if the current request should be allowed.
    async fn should_allow_request(&self) -> bool {
        let mut state = self.state.write().await;

        match state.state {
            CircuitState::Closed => true,
            CircuitState::Open => {
                // Check if timeout has elapsed
                if state.last_state_change.elapsed() >= self.config.timeout {
                    info!("DB circuit breaker transitioning from Open to HalfOpen");
                    state.state = CircuitState::HalfOpen;
                    state.success_count = 0;
                    state.failure_count = 0;
                    state.half_open_requests = 0;
                    state.last_state_change = Instant::now();
                    self.state_transitions.fetch_add(1, Ordering::Relaxed);
                    true
                } else {
                    false
                }
            }
            CircuitState::HalfOpen => {
                // Allow limited requests in HalfOpen state
                if state.half_open_requests < self.config.half_open_max_requests {
                    state.half_open_requests += 1;
                    true
                } else {
                    false
                }
            }
        }
    }

    /// Handle a successful query.
    async fn on_success(&self) {
        self.total_successes.fetch_add(1, Ordering::Relaxed);
        let mut state = self.state.write().await;

        match state.state {
            CircuitState::Closed => {
                // Reset failure count on success
                state.failure_count = 0;
            }
            CircuitState::HalfOpen => {
                state.success_count += 1;
                if state.success_count >= self.config.success_threshold {
                    info!(
                        "DB circuit breaker transitioning from HalfOpen to Closed after {} successes",
                        state.success_count
                    );
                    state.state = CircuitState::Closed;
                    state.failure_count = 0;
                    state.success_count = 0;
                    state.last_state_change = Instant::now();
                    self.state_transitions.fetch_add(1, Ordering::Relaxed);
                }
            }
            CircuitState::Open => {
                // Should not happen
                warn!("DB circuit breaker received success in Open state");
            }
        }
    }

    /// Handle a failed query.
    async fn on_failure(&self) {
        self.total_failures.fetch_add(1, Ordering::Relaxed);
        let mut state = self.state.write().await;

        match state.state {
            CircuitState::Closed => {
                state.failure_count += 1;
                if state.failure_count >= self.config.failure_threshold {
                    warn!(
                        "DB circuit breaker transitioning from Closed to Open after {} failures",
                        state.failure_count
                    );
                    state.state = CircuitState::Open;
                    state.last_state_change = Instant::now();
                    self.state_transitions.fetch_add(1, Ordering::Relaxed);
                }
            }
            CircuitState::HalfOpen => {
                // Any failure in HalfOpen immediately opens the circuit
                warn!("DB circuit breaker transitioning from HalfOpen to Open after failure");
                state.state = CircuitState::Open;
                state.failure_count = 0;
                state.success_count = 0;
                state.last_state_change = Instant::now();
                self.state_transitions.fetch_add(1, Ordering::Relaxed);
            }
            CircuitState::Open => {
                // Already open, do nothing
            }
        }
    }

    /// Get the current circuit state.
    pub async fn get_state(&self) -> CircuitState {
        self.state.read().await.state
    }

    /// Get circuit breaker metrics.
    pub fn get_metrics(&self) -> DbCircuitBreakerMetrics {
        DbCircuitBreakerMetrics {
            total_failures: self.total_failures.load(Ordering::Relaxed),
            total_successes: self.total_successes.load(Ordering::Relaxed),
            total_rejections: self.total_rejections.load(Ordering::Relaxed),
            state_transitions: self.state_transitions.load(Ordering::Relaxed),
        }
    }

    /// Manually reset the circuit breaker to Closed state.
    ///
    /// Use this for admin/testing purposes only.
    pub async fn reset(&self) {
        let mut state = self.state.write().await;
        info!("Manually resetting DB circuit breaker to Closed state");
        state.state = CircuitState::Closed;
        state.failure_count = 0;
        state.success_count = 0;
        state.last_state_change = Instant::now();
        self.state_transitions.fetch_add(1, Ordering::Relaxed);
    }
}

/// Circuit breaker metrics.
#[derive(Debug, Clone)]
pub struct DbCircuitBreakerMetrics {
    pub total_failures: u64,
    pub total_successes: u64,
    pub total_rejections: u64,
    pub state_transitions: usize,
}

/// Errors that can occur when using the circuit breaker.
#[derive(Debug, thiserror::Error)]
pub enum DbCircuitBreakerError<E> {
    /// Circuit is open, query was rejected without execution.
    #[error("Database circuit breaker is open, query rejected")]
    CircuitOpen,
    /// Query was executed but failed.
    #[error("Database query failed: {0}")]
    QueryFailed(E),
}

impl<E> DbCircuitBreakerError<E> {
    /// Check if this error is because the circuit is open.
    pub fn is_circuit_open(&self) -> bool {
        matches!(self, DbCircuitBreakerError::CircuitOpen)
    }

    /// Get the inner error if the query failed.
    pub fn into_inner(self) -> Option<E> {
        match self {
            DbCircuitBreakerError::QueryFailed(e) => Some(e),
            DbCircuitBreakerError::CircuitOpen => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_config_default() {
        let config = DbCircuitBreakerConfig::default();
        assert!(config.enabled);
        assert_eq!(config.failure_threshold, 5);
        assert_eq!(config.success_threshold, 2);
        assert_eq!(config.timeout, Duration::from_secs(30));
        assert_eq!(config.half_open_max_requests, 3);
    }

    #[tokio::test]
    async fn test_circuit_breaker_opens_after_threshold() {
        let config = DbCircuitBreakerConfig {
            failure_threshold: 3,
            success_threshold: 2,
            timeout: Duration::from_secs(1),
            half_open_max_requests: 3,
            enabled: true,
        };
        let cb = DbCircuitBreaker::new(config);

        assert_eq!(cb.get_state().await, CircuitState::Closed);

        // Trigger 3 failures
        for _ in 0..3 {
            let _: Result<(), _> = cb
                .execute(|| async { Err::<(), _>("simulated error") })
                .await;
        }

        assert_eq!(cb.get_state().await, CircuitState::Open);
    }

    #[tokio::test]
    async fn test_circuit_breaker_rejects_in_open_state() {
        let config = DbCircuitBreakerConfig {
            failure_threshold: 2,
            ..Default::default()
        };
        let cb = DbCircuitBreaker::new(config);

        // Open the circuit
        for _ in 0..2 {
            let _: Result<(), _> = cb
                .execute(|| async { Err::<(), _>("simulated error") })
                .await;
        }

        assert_eq!(cb.get_state().await, CircuitState::Open);

        // Next request should be rejected
        let result: Result<(), _> = cb.execute(|| async { Ok::<_, &str>(()) }).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().is_circuit_open());
    }

    #[tokio::test]
    async fn test_circuit_breaker_half_open_to_closed() {
        let config = DbCircuitBreakerConfig {
            failure_threshold: 2,
            success_threshold: 2,
            timeout: Duration::from_millis(100),
            half_open_max_requests: 3,
            enabled: true,
        };
        let cb = DbCircuitBreaker::new(config);

        // Open the circuit
        for _ in 0..2 {
            let _: Result<(), _> = cb
                .execute(|| async { Err::<(), _>("simulated error") })
                .await;
        }

        assert_eq!(cb.get_state().await, CircuitState::Open);

        // Wait for timeout
        tokio::time::sleep(Duration::from_millis(150)).await;

        // Next request transitions to HalfOpen and succeeds
        let _: Result<(), _> = cb.execute(|| async { Ok::<_, &str>(()) }).await;
        assert_eq!(cb.get_state().await, CircuitState::HalfOpen);

        // One more success should close it
        let _: Result<(), _> = cb.execute(|| async { Ok::<_, &str>(()) }).await;
        assert_eq!(cb.get_state().await, CircuitState::Closed);
    }

    #[tokio::test]
    async fn test_circuit_breaker_disabled() {
        let config = DbCircuitBreakerConfig {
            enabled: false,
            failure_threshold: 1,
            ..Default::default()
        };
        let cb = DbCircuitBreaker::new(config);

        // Even with failures, circuit should stay closed (disabled)
        for _ in 0..10 {
            let _: Result<(), _> = cb
                .execute(|| async { Err::<(), _>("simulated error") })
                .await;
        }

        // Queries should still execute (not rejected)
        let result: Result<i32, _> = cb.execute(|| async { Ok::<i32, &str>(42) }).await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), 42);
    }

    #[tokio::test]
    async fn test_circuit_breaker_metrics() {
        let config = DbCircuitBreakerConfig {
            failure_threshold: 5,
            ..Default::default()
        };
        let cb = DbCircuitBreaker::new(config);

        // 3 successes
        for _ in 0..3 {
            let _: Result<(), _> = cb.execute(|| async { Ok::<_, &str>(()) }).await;
        }

        // 2 failures
        for _ in 0..2 {
            let _: Result<(), _> = cb
                .execute(|| async { Err::<(), _>("simulated error") })
                .await;
        }

        let metrics = cb.get_metrics();
        assert_eq!(metrics.total_successes, 3);
        assert_eq!(metrics.total_failures, 2);
        assert_eq!(metrics.total_rejections, 0);
    }
}
