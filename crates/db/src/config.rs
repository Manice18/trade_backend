use anyhow::Result;
use sqlx::{Pool, Postgres};

#[derive(Clone, Debug)]
pub struct DatabaseConfig {
    pub write_url: String,
    pub read_urls: Vec<String>,
    pub max_connections: u32,
    pub min_connections: u32,
    pub connection_timeout_seconds: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RuntimeRole {
    All,
    TradeApi,
    RealtimeGateway,
    SubmitSignerGateway,
    ConfirmationWorker,
    MarketSnapshotWorker,
    MarketReadIndexer,
    LaunchpadIndexer,
    ReadModelTransformer,
    ExternalMarketFeedWorker,
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PoolDefaults {
    max_connections: u32,
    min_connections: u32,
    connection_timeout_seconds: u64,
}

impl RuntimeRole {
    fn from_env_value(value: Option<&str>) -> Self {
        match value.unwrap_or("all").trim().to_ascii_lowercase().as_str() {
            "all" => Self::All,
            "trade-api" => Self::TradeApi,
            "realtime-gateway" => Self::RealtimeGateway,
            "submit-signer-gateway" => Self::SubmitSignerGateway,
            "confirmation-worker" => Self::ConfirmationWorker,
            "market-snapshot-worker" => Self::MarketSnapshotWorker,
            "market-read-indexer" => Self::MarketReadIndexer,
            "launchpad-indexer" => Self::LaunchpadIndexer,
            "read-model-transformer" => Self::ReadModelTransformer,
            "external-market-feed-worker" => Self::ExternalMarketFeedWorker,
            _ => Self::Other,
        }
    }

    fn current() -> Self {
        Self::from_env_value(std::env::var("API_RUNTIME_ROLE").ok().as_deref())
    }

    fn default_pool_settings(self) -> PoolDefaults {
        match self {
            // Public HTTP entrypoints can keep a modest warm pool, but not the previous
            // 300/15 defaults that overwhelm small production databases.
            Self::All | Self::TradeApi => PoolDefaults {
                max_connections: 32,
                min_connections: 2,
                connection_timeout_seconds: 30,
            },
            // Trader/public websocket routing should not reserve a large pool at boot.
            Self::RealtimeGateway => PoolDefaults {
                max_connections: 8,
                min_connections: 0,
                connection_timeout_seconds: 45,
            },
            // Broker-first workers do DB work, but they do not need large warm pools.
            Self::SubmitSignerGateway => PoolDefaults {
                max_connections: 12,
                min_connections: 0,
                connection_timeout_seconds: 20,
            },
            Self::ConfirmationWorker => PoolDefaults {
                max_connections: 16,
                min_connections: 0,
                connection_timeout_seconds: 20,
            },
            Self::MarketSnapshotWorker
            | Self::MarketReadIndexer
            | Self::LaunchpadIndexer
            | Self::ReadModelTransformer
            | Self::ExternalMarketFeedWorker
            | Self::Other => PoolDefaults {
                max_connections: 8,
                min_connections: 0,
                connection_timeout_seconds: 20,
            },
        }
    }
}

fn load_pool_settings() -> PoolDefaults {
    let defaults = RuntimeRole::current().default_pool_settings();

    let max_connections = std::env::var("DB_MAX_CONNECTIONS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(defaults.max_connections);

    let min_connections = std::env::var("DB_MIN_CONNECTIONS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(defaults.min_connections)
        .min(max_connections);

    let connection_timeout_seconds = std::env::var("DB_CONNECTION_TIMEOUT")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(defaults.connection_timeout_seconds);

    PoolDefaults {
        max_connections,
        min_connections,
        connection_timeout_seconds,
    }
}

impl DatabaseConfig {
    pub fn from_env() -> Result<Self> {
        let write_url = std::env::var("DATABASE_WRITE_URL")
            .or_else(|_| std::env::var("DATABASE_URL"))
            .map_err(|_| anyhow::anyhow!("DATABASE_WRITE_URL or DATABASE_URL must be set"))?;

        let read_urls = std::env::var("DATABASE_READ_URLS")
            .map(|urls| urls.split(',').map(|s| s.trim().to_string()).collect())
            .unwrap_or_else(|_| vec![write_url.clone()]); // Fallback to write URL if no read replicas

        let pool_settings = load_pool_settings();

        Ok(Self {
            write_url,
            read_urls,
            max_connections: pool_settings.max_connections,
            min_connections: pool_settings.min_connections,
            connection_timeout_seconds: pool_settings.connection_timeout_seconds,
        })
    }

    pub fn single_db(url: String) -> Self {
        let pool_settings = load_pool_settings();

        Self {
            write_url: url,
            // Single-DB services should share one pool rather than opening a duplicate
            // read pool against the same database.
            read_urls: vec![],
            max_connections: pool_settings.max_connections,
            min_connections: pool_settings.min_connections,
            connection_timeout_seconds: pool_settings.connection_timeout_seconds,
        }
    }
}

#[derive(Clone)]
pub struct DatabaseManager {
    pub write_pool: Pool<Postgres>,
    pub read_pools: Vec<Pool<Postgres>>,
    current_read_index: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl DatabaseManager {
    pub async fn new(config: DatabaseConfig) -> Result<Self> {
        tracing::info!(
            read_replicas = config.read_urls.len(),
            max_connections = config.max_connections,
            min_connections = config.min_connections,
            timeout_seconds = config.connection_timeout_seconds,
            "Initializing database manager"
        );

        // Create write pool
        let write_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(config.max_connections)
            .min_connections(config.min_connections)
            .acquire_timeout(std::time::Duration::from_secs(
                config.connection_timeout_seconds,
            ))
            .connect(&config.write_url)
            .await
            .map_err(|e| anyhow::anyhow!("Failed to connect to write database: {e}"))?;

        tracing::info!("Write database pool created successfully");

        // Create read pools
        let mut read_pools = Vec::new();
        for (index, read_url) in config.read_urls.iter().enumerate() {
            let read_pool = sqlx::postgres::PgPoolOptions::new()
                .max_connections(config.max_connections / (config.read_urls.len() as u32).max(1))
                .min_connections(config.min_connections / (config.read_urls.len() as u32).max(1))
                .acquire_timeout(std::time::Duration::from_secs(
                    config.connection_timeout_seconds,
                ))
                .connect(read_url)
                .await
                .map_err(|e| anyhow::anyhow!("Failed to connect to read database {index}: {e}"))?;

            read_pools.push(read_pool);
            tracing::info!("Read database pool {} created successfully", index);
        }

        Ok(Self {
            write_pool,
            read_pools,
            current_read_index: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        })
    }

    pub fn from_pools(write_pool: Pool<Postgres>, read_pools: Vec<Pool<Postgres>>) -> Self {
        Self {
            write_pool,
            read_pools,
            current_read_index: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }

    // Get write pool for INSERT, UPDATE, DELETE operations
    pub fn write_pool(&self) -> &Pool<Postgres> {
        &self.write_pool
    }

    // Get read pool for SELECT operations (round-robin load balancing)
    pub fn read_pool(&self) -> &Pool<Postgres> {
        if self.read_pools.is_empty() {
            return &self.write_pool; // Fallback to write pool
        }

        let index = self
            .current_read_index
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            % self.read_pools.len();
        &self.read_pools[index]
    }

    // Health check for all pools
    pub async fn health_check(&self) -> Result<()> {
        // Check write pool
        sqlx::query("SELECT 1")
            .execute(&self.write_pool)
            .await
            .map_err(|e| anyhow::anyhow!("Write database health check failed: {e}"))?;

        // Check read pools
        for (index, pool) in self.read_pools.iter().enumerate() {
            sqlx::query("SELECT 1")
                .execute(pool)
                .await
                .map_err(|e| anyhow::anyhow!("Read database {index} health check failed: {e}"))?;
        }

        Ok(())
    }

    // Run migrations on write database only
    pub async fn run_migrations(&self, migrations_path: &str) -> Result<()> {
        tracing::info!("Running database migrations on write database...");

        sqlx::migrate::Migrator::new(std::path::Path::new(migrations_path))
            .await?
            .run(&self.write_pool)
            .await
            .map_err(|e| anyhow::anyhow!("Migration failed: {e}"))?;

        tracing::info!("Database migrations completed successfully");
        Ok(())
    }

    // Get connection statistics
    pub fn connection_stats(&self) -> ConnectionStats {
        let write_stats = PoolStats {
            size: self.write_pool.size(),
            idle: self.write_pool.num_idle() as u32,
        };

        let read_stats: Vec<PoolStats> = self
            .read_pools
            .iter()
            .map(|pool| PoolStats {
                size: pool.size(),
                idle: pool.num_idle() as u32,
            })
            .collect();

        ConnectionStats {
            write_pool: write_stats,
            read_pools: read_stats,
        }
    }
}

#[derive(Debug)]
pub struct PoolStats {
    pub size: u32,
    pub idle: u32,
}

#[derive(Debug)]
pub struct ConnectionStats {
    pub write_pool: PoolStats,
    pub read_pools: Vec<PoolStats>,
}

#[cfg(test)]
mod tests {
    use super::{PoolDefaults, RuntimeRole};

    #[test]
    fn realtime_gateway_defaults_do_not_reserve_warm_pool() {
        let defaults =
            RuntimeRole::from_env_value(Some("realtime-gateway")).default_pool_settings();
        assert_eq!(
            defaults,
            PoolDefaults {
                max_connections: 8,
                min_connections: 0,
                connection_timeout_seconds: 15,
            }
        );
    }

    #[test]
    fn trade_api_defaults_are_modest() {
        let defaults = RuntimeRole::from_env_value(Some("trade-api")).default_pool_settings();
        assert_eq!(
            defaults,
            PoolDefaults {
                max_connections: 32,
                min_connections: 2,
                connection_timeout_seconds: 30,
            }
        );
    }
}
