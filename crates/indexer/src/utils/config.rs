use std::env;
use std::{path::PathBuf, time::Duration};

use anyhow::Result;
use token_trading::program::resolved_stream_fun_config_address;
use tokio::fs;
use tonic::transport::{channel::ClientTlsConfig, Certificate};
use yellowstone_grpc_client::{GeyserGrpcClient, Interceptor};

/// Feature flags for gradual migration to Redpanda streaming
#[derive(Debug, Clone)]
pub struct TradingStreamConfig {
    /// Enable Redpanda event production
    pub redpanda_enabled: bool,
    /// Write to both Redpanda and Postgres (for migration)
    pub dual_write: bool,
    /// Fallback to Postgres on Redpanda failure
    pub postgres_fallback: bool,
}

impl TradingStreamConfig {
    pub fn from_env() -> Self {
        Self {
            redpanda_enabled: env::var("TRADING_REDPANDA_ENABLED")
                .map(|v| v == "true")
                .unwrap_or(false),
            dual_write: env::var("TRADING_DUAL_WRITE")
                .map(|v| v == "true")
                .unwrap_or(true),
            postgres_fallback: env::var("TRADING_POSTGRES_FALLBACK")
                .map(|v| v == "true")
                .unwrap_or(true),
        }
    }
}

#[derive(Debug, Clone)]
pub struct IndexerConfig {
    pub rpc_endpoint: String,
    pub rpc_endpoint_devnet: String,
    pub yellowstone_grpc_endpoint: String,
    pub yellowstone_grpc_endpoint_devnet: String,
    pub x_token_key: String,
    pub x_token_key_devnet: String,
    pub database_url: String,
    pub default_migration_threshold: u64,
    pub initial_total_supply: u64,
    pub indexer_interval_seconds: u64,
    pub stream_fun_config_address: String,
    pub stream_fun_config_address_devnet: String,
    pub is_devnet: bool,
}

impl IndexerConfig {
    pub fn from_env() -> Result<Self> {
        let rpc_endpoint =
            env::var("RPC_ENDPOINT").map_err(|_| anyhow::anyhow!("RPC_ENDPOINT must be set"))?;
        let rpc_endpoint_devnet = env::var("RPC_ENDPOINT_DEVNET")
            .map_err(|_| anyhow::anyhow!("RPC_ENDPOINT_DEVNET must be set"))?;
        let yellowstone_grpc_endpoint = env::var("YELLOWSTONE_GRPC_ENDPOINT")
            .map_err(|_| anyhow::anyhow!("YELLOWSTONE_GRPC_ENDPOINT must be set"))?;
        let yellowstone_grpc_endpoint_devnet = env::var("YELLOWSTONE_GRPC_ENDPOINT_DEVNET")
            .map_err(|_| anyhow::anyhow!("YELLOWSTONE_GRPC_ENDPOINT_DEVNET must be set"))?;
        let x_token_key =
            env::var("X_TOKEN_KEY").map_err(|_| anyhow::anyhow!("X_TOKEN_KEY must be set"))?;
        let x_token_key_devnet = env::var("X_TOKEN_KEY_DEVNET")
            .map_err(|_| anyhow::anyhow!("X_TOKEN_KEY_DEVNET must be set"))?;
        let database_url = std::env::var("DATABASE_URL")
            .map_err(|_| anyhow::anyhow!("DATABASE_URL must be set"))?;
        let default_migration_threshold = env::var("DEFAULT_MIGRATION_THRESHOLD")
            .unwrap_or_else(|_| "300000000000".to_string())
            .parse()
            .unwrap_or(300000000000);
        let initial_total_supply = env::var("INITIAL_TOTAL_SUPPLY")
            .unwrap_or_else(|_| "1000000000000000".to_string())
            .parse()
            .unwrap_or(1000000000000000);
        let indexer_interval_seconds = env::var("INDEXER_INTERVAL_SECONDS")
            .unwrap_or_else(|_| "1800".to_string())
            .parse()
            .unwrap_or(1800); // 30 minutes by default
        let is_devnet = env::var("IS_DEVNET")
            .unwrap_or_else(|_| "true".to_string())
            .parse()
            .unwrap_or(true);
        let stream_fun_config_address = resolved_stream_fun_config_address(false);
        let stream_fun_config_address_devnet = resolved_stream_fun_config_address(true);

        Ok(IndexerConfig {
            rpc_endpoint,
            rpc_endpoint_devnet,
            yellowstone_grpc_endpoint,
            yellowstone_grpc_endpoint_devnet,
            x_token_key,
            x_token_key_devnet,
            database_url,
            default_migration_threshold,
            initial_total_supply,
            indexer_interval_seconds,
            stream_fun_config_address,
            stream_fun_config_address_devnet,
            is_devnet,
        })
    }

    /// Create and connect a Yellowstone Geyser gRPC client
    ///
    /// # Arguments
    /// - `endpoint`: e.g. `"http://127.0.0.1:10000"` or `"https://grpc.mainnet.solana.com:10000"`
    /// - `ca_certificate`: optional path to CA file for TLS
    /// - `x_token`: optional x-token string if required by server
    /// - `compression`: optional, one of `"gzip"`, `"zstd"`, or `None`
    /// - `connect_timeout_ms`: optional connection timeout in milliseconds
    /// - `max_decoding_message_size`: maximum allowed message size (default 1 GiB)
    ///
    /// # Example
    /// ```ignore
    /// let client = setup_geyser_client(
    ///     "https://grpc.mainnet.solana.com:10000",
    ///     None,
    ///     None,
    ///     Some("gzip"),
    ///     Some(5000),
    ///     Some(1024 * 1024 * 1024),
    /// ).await?;
    /// ```
    pub async fn setup_geyser_client(
        endpoint: &str,
        x_token: Option<String>,
        ca_certificate: Option<PathBuf>,
        compression: Option<&str>,
        connect_timeout_ms: Option<u64>,
        max_decoding_message_size: Option<usize>,
    ) -> Result<GeyserGrpcClient<impl Interceptor>> {
        // --- TLS config ---
        let mut tls_config = ClientTlsConfig::new().with_native_roots();
        if let Some(path) = ca_certificate {
            let bytes = fs::read(path).await?;
            tls_config = tls_config.ca_certificate(Certificate::from_pem(bytes));
        }

        // --- Client builder ---
        let mut builder = GeyserGrpcClient::build_from_shared(endpoint.to_string())?
            .x_token(x_token)?
            .tls_config(tls_config)?
            .max_decoding_message_size(max_decoding_message_size.unwrap_or(1024 * 1024 * 1024));

        // --- Optional compression ---
        if let Some(comp) = compression {
            match comp.to_lowercase().as_str() {
                "gzip" => {
                    builder = builder.accept_compressed(tonic::codec::CompressionEncoding::Gzip);
                }
                "zstd" => {
                    builder = builder.accept_compressed(tonic::codec::CompressionEncoding::Zstd);
                }
                _ => {
                    anyhow::bail!("Invalid compression type: {comp}");
                }
            }
        }

        // --- Optional connection timeout ---
        if let Some(timeout) = connect_timeout_ms {
            builder = builder.connect_timeout(Duration::from_millis(timeout));
        }

        // --- Connect and return client ---
        let client = builder.connect().await?;
        Ok(client)
    }
}
