use std::{path::PathBuf, time::Duration};

use anyhow::Result;
use tokio::fs;
use tonic::transport::{channel::ClientTlsConfig, Certificate};
use yellowstone_grpc_client::{GeyserGrpcClient, Interceptor};

/// Configuration for Yellowstone gRPC specific to the wallet indexer.
#[derive(Debug, Clone)]
pub struct WalletIndexerConfig {
    pub yellowstone_grpc_endpoint: String,
    pub yellowstone_grpc_endpoint_devnet: String,
    pub x_token_key: String,
    pub x_token_key_devnet: String,
    pub is_devnet: bool,
}

impl WalletIndexerConfig {
    pub fn from_env() -> Result<Self> {
        let yellowstone_grpc_endpoint = std::env::var("WALLET_YELLOWSTONE_GRPC_ENDPOINT")
            .or_else(|_| std::env::var("YELLOWSTONE_GRPC_ENDPOINT"))
            .map_err(|_| {
                anyhow::anyhow!(
                    "WALLET_YELLOWSTONE_GRPC_ENDPOINT or YELLOWSTONE_GRPC_ENDPOINT must be set"
                )
            })?;

        let yellowstone_grpc_endpoint_devnet =
            std::env::var("WALLET_YELLOWSTONE_GRPC_ENDPOINT_DEVNET")
                .or_else(|_| std::env::var("YELLOWSTONE_GRPC_ENDPOINT_DEVNET"))
                .map_err(|_| {
                    anyhow::anyhow!(
                        "WALLET_YELLOWSTONE_GRPC_ENDPOINT_DEVNET or YELLOWSTONE_GRPC_ENDPOINT_DEVNET must be set"
                    )
                })?;

        let x_token_key = std::env::var("WALLET_X_TOKEN_KEY")
            .or_else(|_| std::env::var("X_TOKEN_KEY"))
            .map_err(|_| anyhow::anyhow!("WALLET_X_TOKEN_KEY or X_TOKEN_KEY must be set"))?;

        let x_token_key_devnet = std::env::var("WALLET_X_TOKEN_KEY_DEVNET")
            .or_else(|_| std::env::var("X_TOKEN_KEY_DEVNET"))
            .map_err(|_| {
                anyhow::anyhow!("WALLET_X_TOKEN_KEY_DEVNET or X_TOKEN_KEY_DEVNET must be set")
            })?;

        let is_devnet = std::env::var("WALLET_IS_DEVNET")
            .or_else(|_| std::env::var("IS_DEVNET"))
            .unwrap_or_else(|_| "true".to_string())
            .parse()
            .unwrap_or(true);

        Ok(Self {
            yellowstone_grpc_endpoint,
            yellowstone_grpc_endpoint_devnet,
            x_token_key,
            x_token_key_devnet,
            is_devnet,
        })
    }
}

/// Minimal Redpanda/Kafka config for the wallet indexer.
#[derive(Debug, Clone)]
pub struct RedpandaConfig {
    pub brokers: String,
    pub security_protocol: String,
    pub sasl_mechanism: Option<String>,
    pub sasl_username: Option<String>,
    pub sasl_password: Option<String>,
}

impl RedpandaConfig {
    pub fn from_env() -> Self {
        Self {
            brokers: std::env::var("REDPANDA_BROKERS")
                .unwrap_or_else(|_| "localhost:19092".to_string()),
            security_protocol: std::env::var("REDPANDA_SECURITY_PROTOCOL")
                .unwrap_or_else(|_| "plaintext".to_string()),
            sasl_mechanism: std::env::var("REDPANDA_SASL_MECHANISM").ok(),
            sasl_username: std::env::var("REDPANDA_SASL_USERNAME").ok(),
            sasl_password: std::env::var("REDPANDA_SASL_PASSWORD").ok(),
        }
    }
}

/// Create and connect a Yellowstone Geyser gRPC client for the wallet indexer.
pub async fn setup_geyser_client(
    endpoint: &str,
    x_token: Option<String>,
    ca_certificate: Option<PathBuf>,
    compression: Option<&str>,
    connect_timeout_ms: Option<u64>,
    max_decoding_message_size: Option<usize>,
) -> Result<GeyserGrpcClient<impl Interceptor>> {
    // TLS config
    let mut tls_config = ClientTlsConfig::new().with_native_roots();
    if let Some(path) = ca_certificate {
        let bytes = fs::read(path).await?;
        tls_config = tls_config.ca_certificate(Certificate::from_pem(bytes));
    }

    // Client builder
    let mut builder = GeyserGrpcClient::build_from_shared(endpoint.to_string())?
        .x_token(x_token)?
        .tls_config(tls_config)?
        .max_decoding_message_size(max_decoding_message_size.unwrap_or(1024 * 1024 * 1024));

    // Optional compression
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

    // Optional connection timeout
    if let Some(timeout) = connect_timeout_ms {
        builder = builder.connect_timeout(Duration::from_millis(timeout));
    }

    let client = builder.connect().await?;
    Ok(client)
}
