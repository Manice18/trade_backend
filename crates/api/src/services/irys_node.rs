//! IRYS upload client using Node.js subprocess.
//!
//! Delegates uploads to the official @irys/upload-solana SDK via subprocess.
//! This ensures compatibility with Irys's ANS-104 DataItem format.

use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use serde::{Deserialize, Serialize};
use std::process::Stdio;
use thiserror::Error;
use tokio::process::Command;

/// IRYS network configuration
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IrysNetwork {
    /// Devnet - free uploads for testing
    Devnet,
    /// Mainnet - requires funded account
    Mainnet,
}

impl IrysNetwork {
    /// Get the network name for the CLI
    pub fn as_str(&self) -> &'static str {
        match self {
            IrysNetwork::Devnet => "devnet",
            IrysNetwork::Mainnet => "mainnet",
        }
    }
}

/// Errors that can occur during IRYS operations
#[derive(Debug, Error)]
pub enum IrysError {
    /// Upload failed
    #[error("Upload failed: {0}")]
    UploadFailed(String),

    /// Node.js script error
    #[error("Node.js script error: {0}")]
    ScriptError(String),

    /// IO error
    #[error("IO error: {0}")]
    IoError(#[from] std::io::Error),

    /// JSON parsing error
    #[error("JSON error: {0}")]
    JsonError(#[from] serde_json::Error),

    /// Invalid response from script
    #[error("Invalid response: {0}")]
    InvalidResponse(String),

    /// Configuration error
    #[error("Configuration error: {0}")]
    Configuration(String),
}

/// Response from IRYS upload
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IrysUploadResponse {
    /// Transaction ID (also the content identifier)
    pub id: String,
    /// Full gateway URL to access the content
    pub url: String,
}

/// Error response from Node.js script
#[derive(Debug, Deserialize)]
struct ScriptErrorResponse {
    error: String,
}

/// IRYS client using Node.js subprocess
pub struct IrysClient {
    network: IrysNetwork,
    script_path: String,
    /// Public key for logging (derived from private key)
    public_key_b58: String,
}

impl IrysClient {
    /// Create a new IRYS client
    pub fn new(network: IrysNetwork, private_key: &[u8]) -> Result<Self, IrysError> {
        if private_key.len() != 64 {
            return Err(IrysError::Configuration(format!(
                "Invalid private key length: expected 64, got {}",
                private_key.len()
            )));
        }

        // Derive public key (last 32 bytes) for logging
        let public_key = &private_key[32..64];
        let public_key_b58 = bs58::encode(public_key).into_string();

        // Determine script path (check common locations)
        let script_path = Self::find_script_path()?;

        Ok(Self {
            network,
            script_path,
            public_key_b58,
        })
    }

    /// Find the Node.js script path
    fn find_script_path() -> Result<String, IrysError> {
        // Check environment variable first
        if let Ok(path) = std::env::var("IRYS_SCRIPT_PATH") {
            if std::path::Path::new(&path).exists() {
                return Ok(path);
            }
        }

        // Check common locations
        let candidates = [
            "/app/scripts/irys-upload.js", // Docker container
            "scripts/irys-upload.js",      // Local development
            "./scripts/irys-upload.js",    // Current directory
        ];

        for path in &candidates {
            if std::path::Path::new(path).exists() {
                return Ok(path.to_string());
            }
        }

        Err(IrysError::Configuration(
            "Could not find irys-upload.js script. Set IRYS_SCRIPT_PATH or ensure script exists."
                .to_string(),
        ))
    }

    /// Create a client from environment variables
    ///
    /// Uses IRYS_NETWORK (devnet/mainnet) and IRYS_PRIVATE_KEY (base58)
    pub fn from_env() -> Result<Self, IrysError> {
        let network = match std::env::var("IRYS_NETWORK")
            .unwrap_or_else(|_| "devnet".to_string())
            .to_lowercase()
            .as_str()
        {
            "mainnet" => IrysNetwork::Mainnet,
            _ => IrysNetwork::Devnet,
        };

        // For devnet, we can generate a random keypair if none provided
        let private_key = if let Ok(key_str) = std::env::var("IRYS_PRIVATE_KEY") {
            bs58::decode(&key_str)
                .into_vec()
                .map_err(|e| IrysError::Configuration(format!("Invalid IRYS_PRIVATE_KEY: {e}")))?
        } else if network == IrysNetwork::Devnet {
            // Generate random keypair for devnet (free uploads)
            use ed25519_dalek::SigningKey;
            use rand::rngs::OsRng;
            let signing_key = SigningKey::generate(&mut OsRng);
            signing_key.to_keypair_bytes().to_vec()
        } else {
            return Err(IrysError::Configuration(
                "IRYS_PRIVATE_KEY required for mainnet".to_string(),
            ));
        };

        Self::new(network, &private_key)
    }

    /// Upload data to IRYS
    pub async fn upload(
        &self,
        data: &[u8],
        content_type: &str,
    ) -> Result<IrysUploadResponse, IrysError> {
        self.upload_with_tags(data, content_type, &[]).await
    }

    /// Upload data to IRYS with custom tags
    pub async fn upload_with_tags(
        &self,
        data: &[u8],
        content_type: &str,
        extra_tags: &[(&str, &str)],
    ) -> Result<IrysUploadResponse, IrysError> {
        // Encode data as base64
        let data_b64 = BASE64.encode(data);

        tracing::info!(
            data_size = data.len(),
            content_type = %content_type,
            network = ?self.network,
            public_key = %self.public_key_b58,
            script_path = %self.script_path,
            "Uploading to IRYS via Node.js subprocess"
        );

        // Build command arguments
        let mut args = vec![
            self.script_path.clone(),
            "--data".to_string(),
            data_b64,
            "--content-type".to_string(),
            content_type.to_string(),
            "--network".to_string(),
            self.network.as_str().to_string(),
        ];

        // Add extra tags
        for (name, value) in extra_tags {
            args.push("--tag".to_string());
            args.push(format!("{name}={value}"));
        }

        // Execute the Node.js script
        let output = Command::new("node")
            .args(&args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .await
            .map_err(|e| IrysError::ScriptError(format!("Failed to execute Node.js: {e}")))?;

        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);

        tracing::debug!(
            status = %output.status,
            stdout = %stdout,
            stderr = %stderr,
            "Node.js script completed"
        );

        // Parse the output
        if output.status.success() {
            // Try to parse as success response
            let response: IrysUploadResponse = serde_json::from_str(&stdout).map_err(|e| {
                IrysError::InvalidResponse(format!(
                    "Failed to parse response: {e} - stdout: {stdout}"
                ))
            })?;

            tracing::info!(
                id = %response.id,
                url = %response.url,
                "IRYS upload successful"
            );

            Ok(response)
        } else {
            // Try to parse as error response
            if let Ok(error_response) = serde_json::from_str::<ScriptErrorResponse>(&stdout) {
                Err(IrysError::UploadFailed(error_response.error))
            } else {
                Err(IrysError::UploadFailed(format!(
                    "Script failed with status {}: stdout={}, stderr={}",
                    output.status, stdout, stderr
                )))
            }
        }
    }

    /// Upload an image and return the gateway URL
    pub async fn upload_image(
        &self,
        data: &[u8],
        content_type: &str,
    ) -> Result<IrysUploadResponse, IrysError> {
        self.upload(data, content_type).await
    }

    /// Upload JSON metadata and return the gateway URL
    pub async fn upload_metadata(
        &self,
        metadata: &serde_json::Value,
    ) -> Result<IrysUploadResponse, IrysError> {
        let json_bytes = serde_json::to_vec(metadata).map_err(|e| {
            IrysError::InvalidResponse(format!("Failed to serialize metadata: {e}"))
        })?;
        self.upload(&json_bytes, "application/json").await
    }

    /// Get the public key address
    pub fn address(&self) -> &str {
        &self.public_key_b58
    }

    /// Get the network
    pub fn network(&self) -> IrysNetwork {
        self.network
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_network_urls() {
        assert_eq!(IrysNetwork::Devnet.as_str(), "devnet");
        assert_eq!(IrysNetwork::Mainnet.as_str(), "mainnet");
    }
}
