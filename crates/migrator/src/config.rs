use std::env;

use anyhow::Result;
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct MigratorConfig {
    /// RPC endpoint for Solana
    pub rpc_endpoint: String,
    /// RPC endpoint for Solana devnet
    pub rpc_endpoint_devnet: String,
    /// Is devnet
    pub is_devnet: bool,
    /// Keypair path for signing migration transactions (placeholder)
    pub migrator_keypair: String,
    /// Default DAMM V2 config address
    pub default_damm_v2_config: String,
    /// Default migration threshold
    pub default_migration_threshold: u64,
}

impl MigratorConfig {
    pub fn from_env() -> Result<Self> {
        Ok(Self {
            rpc_endpoint: env::var("RPC_ENDPOINT")
                .unwrap_or_else(|_| "https://api.mainnet-beta.solana.com".to_string()),
            rpc_endpoint_devnet: env::var("RPC_ENDPOINT_DEVNET")
                .unwrap_or_else(|_| "https://api.devnet.solana.com".to_string()),
            is_devnet: env::var("IS_DEVNET")
                .unwrap_or_else(|_| "false".to_string())
                .parse()
                .unwrap_or(false),
            migrator_keypair: env::var("MIGRATOR_KEYPAIR")?,
            default_damm_v2_config: env::var("DEFAULT_DAMM_V2_CONFIG")
                .unwrap_or_else(|_| "8CNy9goNQNLM4wtgRw528tUQGMKD3vSuFRZY2gLGLLvF".to_string()),
            default_migration_threshold: env::var("DEFAULT_MIGRATION_THRESHOLD")
                .unwrap_or_else(|_| "300000000000".to_string())
                .parse()
                .unwrap_or(300000000000),
        })
    }

    /// Return the effective RPC endpoint based on `is_devnet`
    pub fn effective_rpc_endpoint(&self) -> &str {
        if self.is_devnet {
            &self.rpc_endpoint_devnet
        } else {
            &self.rpc_endpoint
        }
    }
}
