use anyhow::Result;
use deadpool_redis::{Config as PoolConfig, Pool, Runtime};
use redis::aio::PubSub;
use shared::config::RedisConfig;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::RwLock;

use crate::circuit_breaker::{CircuitBreaker, CircuitBreakerConfig, CircuitState};

#[derive(Debug, Clone)]
pub struct HealthSnapshot {
    pub ping_latency_ms: f64,
    pub pool_available: usize,
    pub pool_max_size: usize,
    pub last_reconnect: Option<Instant>,
    pub circuit_state: CircuitState,
}

pub struct RedisManager {
    pool: Pool,
    config: RedisConfig,
    health: Arc<RwLock<HealthSnapshot>>,
    circuit_breaker: Arc<CircuitBreaker>,
}

impl RedisManager {
    pub async fn new(config: RedisConfig) -> Result<Self> {
        tracing::info!(
            "Initializing RedisManager with URL: {}, pool_max_size: {:?}, pool_min_idle: {:?}",
            config.url,
            config.pool_max_size,
            config.pool_min_idle
        );

        let mut pool_config = PoolConfig::from_url(&config.url);

        // Apply pool sizing configuration
        if let Some(max_size) = config.pool_max_size {
            use deadpool_redis::PoolConfig as DeadpoolPoolConfig;

            pool_config.pool = Some(DeadpoolPoolConfig {
                max_size,
                timeouts: deadpool_redis::Timeouts {
                    wait: config
                        .command_timeout_ms
                        .map(std::time::Duration::from_millis),
                    create: Some(std::time::Duration::from_secs(5)),
                    recycle: Some(std::time::Duration::from_secs(60)),
                },
                ..Default::default()
            });

            tracing::info!(
                "Redis pool configured: max_size={}, timeout_ms={:?}",
                max_size,
                config.command_timeout_ms
            );
        } else {
            tracing::info!("Using default Redis pool configuration (max_size=16)");
        }

        // Log TLS/cluster warnings (not implemented yet)
        if config.enable_tls {
            tracing::warn!("REDIS_TLS=true but TLS configuration not implemented yet");
        }
        if config.cluster_mode {
            tracing::warn!("REDIS_CLUSTER=true but cluster mode not implemented yet");
        }

        let pool = pool_config.create_pool(Some(Runtime::Tokio1))?;

        // Test connection
        let mut conn = pool.get().await?;
        let _: String = redis::cmd("PING").query_async(&mut *conn).await?;

        tracing::info!("RedisManager connection test successful");

        // Initialize circuit breaker with default config
        let circuit_breaker = Arc::new(CircuitBreaker::new(CircuitBreakerConfig::default()));

        let health = Arc::new(RwLock::new(HealthSnapshot {
            ping_latency_ms: 0.0,
            pool_available: 0,
            pool_max_size: config.pool_max_size.unwrap_or(16),
            last_reconnect: None,
            circuit_state: CircuitState::Closed,
        }));

        let manager = Self {
            pool,
            config,
            health,
            circuit_breaker,
        };

        // Update initial health snapshot
        manager.update_health().await?;

        Ok(manager)
    }

    pub fn handle(&self) -> RedisHandle {
        RedisHandle {
            pool: self.pool.clone(),
            manager: Arc::new(self.clone()),
            circuit_breaker: self.circuit_breaker.clone(),
        }
    }

    pub fn circuit_breaker(&self) -> &Arc<CircuitBreaker> {
        &self.circuit_breaker
    }

    pub async fn health_snapshot(&self) -> HealthSnapshot {
        self.health.read().await.clone()
    }

    pub async fn update_health(&self) -> Result<()> {
        let start = Instant::now();
        let mut conn = self.pool.get().await?;
        let _: String = redis::cmd("PING").query_async(&mut *conn).await?;
        let ping_latency = start.elapsed();

        let status = self.pool.status();
        let circuit_state = self.circuit_breaker.get_state().await;

        let mut health = self.health.write().await;
        health.ping_latency_ms = ping_latency.as_secs_f64() * 1000.0;
        health.pool_available = status.available;
        health.pool_max_size = status.max_size;
        health.circuit_state = circuit_state;

        Ok(())
    }

    pub fn key(&self, namespace: &str, parts: &[&str]) -> String {
        if parts.is_empty() {
            namespace.to_string()
        } else {
            format!("{namespace}:{}", parts.join(":"))
        }
    }

    pub async fn pubsub(&self) -> Result<PubSubHandle> {
        // Get the underlying connection to convert to PubSub
        // Note: This is a simplified version - in production, we'd want retry logic
        let client = redis::Client::open(self.config.url.as_str())?;
        let pubsub_conn = client.get_async_pubsub().await?;

        Ok(PubSubHandle {
            connection: pubsub_conn,
            channels: Vec::new(),
        })
    }
}

impl Clone for RedisManager {
    fn clone(&self) -> Self {
        Self {
            pool: self.pool.clone(),
            config: self.config.clone(),
            health: self.health.clone(),
            circuit_breaker: self.circuit_breaker.clone(),
        }
    }
}

#[derive(Clone)]
pub struct RedisHandle {
    pool: Pool,
    manager: Arc<RedisManager>,
    circuit_breaker: Arc<CircuitBreaker>,
}

impl RedisHandle {
    pub async fn get_connection(&self) -> Result<deadpool_redis::Connection> {
        // Wrap connection acquisition with circuit breaker
        self.circuit_breaker
            .call(async { self.pool.get().await.map_err(|e| anyhow::anyhow!(e)) })
            .await
            .map_err(|e| match e {
                crate::circuit_breaker::CircuitBreakerError::CircuitOpen => {
                    anyhow::anyhow!("Circuit breaker is open, Redis unavailable")
                }
                crate::circuit_breaker::CircuitBreakerError::RequestFailed(err) => err,
            })
    }

    pub fn key(&self, namespace: &str, parts: &[&str]) -> String {
        if parts.is_empty() {
            namespace.to_string()
        } else {
            format!("{namespace}:{}", parts.join(":"))
        }
    }

    pub fn pool(&self) -> &Pool {
        &self.pool
    }

    pub fn manager(&self) -> &Arc<RedisManager> {
        &self.manager
    }

    pub fn circuit_breaker(&self) -> &Arc<CircuitBreaker> {
        &self.circuit_breaker
    }

    pub async fn get_pubsub(&self) -> Result<PubSub> {
        let pubsub_handle = self.manager.pubsub().await?;
        Ok(pubsub_handle.into_inner())
    }
}

pub struct PubSubHandle {
    pub connection: PubSub,
    pub channels: Vec<String>,
}

impl PubSubHandle {
    pub async fn subscribe(&mut self, channels: &[String]) -> Result<()> {
        for channel in channels {
            self.connection.subscribe(channel).await?;
            self.channels.push(channel.clone());
        }
        Ok(())
    }

    pub fn into_inner(self) -> PubSub {
        self.connection
    }
}
