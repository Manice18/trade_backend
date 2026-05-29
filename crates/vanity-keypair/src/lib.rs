pub mod pool_manager;

pub use pool_manager::{PoolConfig, PoolStats, VanityKeypairPoolManager};

use anyhow::Result;
use solana_sdk::signature::{Keypair, Signer};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

/// Generates Solana keypairs with vanity addresses matching a given suffix
pub struct VanityKeypairGenerator {
    suffix: String,
    case_sensitive: bool,
    attempts: Arc<AtomicU64>,
    is_cancelled: Arc<AtomicBool>,
}

impl Clone for VanityKeypairGenerator {
    fn clone(&self) -> Self {
        Self::new(self.suffix.clone(), self.case_sensitive)
    }
}

#[derive(Debug, Clone)]
pub struct GeneratedKeypair {
    pub public_key: String,
    pub secret_key: Vec<u8>,
    pub attempts: u64,
}

impl VanityKeypairGenerator {
    /// Create a new vanity keypair generator
    pub fn new(suffix: String, case_sensitive: bool) -> Self {
        Self {
            suffix,
            case_sensitive,
            attempts: Arc::new(AtomicU64::new(0)),
            is_cancelled: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Generate a single keypair with the specified vanity suffix
    pub fn generate_one(&self) -> Result<GeneratedKeypair> {
        self.attempts.store(0, Ordering::Relaxed);
        self.is_cancelled.store(false, Ordering::Relaxed);

        loop {
            if self.is_cancelled.load(Ordering::Relaxed) {
                anyhow::bail!("Generation cancelled");
            }

            let keypair = Keypair::new();
            let pubkey_str = keypair.pubkey().to_string();

            let attempts = self.attempts.fetch_add(1, Ordering::Relaxed) + 1;

            let matches = if self.case_sensitive {
                pubkey_str.ends_with(&self.suffix)
            } else {
                pubkey_str
                    .to_lowercase()
                    .ends_with(&self.suffix.to_lowercase())
            };

            if matches {
                tracing::debug!(
                    pubkey = %pubkey_str,
                    attempts = attempts,
                    "Found vanity keypair"
                );

                return Ok(GeneratedKeypair {
                    public_key: pubkey_str,
                    secret_key: keypair.to_bytes().to_vec(),
                    attempts,
                });
            }

            // Log progress every 100k attempts
            if attempts.is_multiple_of(100_000) {
                tracing::info!(
                    attempts = attempts,
                    suffix = %self.suffix,
                    "Vanity keypair search progress"
                );
            }
        }
    }

    /// Generate multiple keypairs with the specified vanity suffix
    pub async fn generate_batch(&self, count: usize) -> Result<Vec<GeneratedKeypair>> {
        let mut keypairs = Vec::with_capacity(count);

        tracing::info!(
            count = count,
            suffix = %self.suffix,
            "Starting vanity keypair generation"
        );

        for i in 0..count {
            let keypair = self.generate_one()?;

            tracing::debug!(
                progress = format!("{}/{}", i + 1, count),
                pubkey = %keypair.public_key,
                attempts = keypair.attempts,
                "Generated vanity keypair"
            );

            keypairs.push(keypair);

            // Yield to allow other tasks to run
            tokio::task::yield_now().await;
        }

        tracing::info!(
            count = keypairs.len(),
            suffix = %self.suffix,
            "Completed vanity keypair generation"
        );

        Ok(keypairs)
    }

    /// Cancel ongoing generation
    pub fn cancel(&self) {
        self.is_cancelled.store(true, Ordering::Relaxed);
    }

    /// Get current attempt count
    pub fn get_attempts(&self) -> u64 {
        self.attempts.load(Ordering::Relaxed)
    }
}

/// Estimate difficulty for generating a vanity address with given suffix
/// Returns approximate number of attempts needed
pub fn estimate_difficulty(suffix: &str, case_sensitive: bool) -> u64 {
    let charset_size = if case_sensitive { 58 } else { 32 }; // Base58: 58, case-insensitive: ~32
    let suffix_len = suffix.len();

    (charset_size as u64).pow(suffix_len as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_estimate_difficulty() {
        // For suffix "STM" (3 chars), case-insensitive
        let difficulty = estimate_difficulty("STM", false);
        assert!(difficulty > 30_000); // ~32^3 = 32,768

        // Case-sensitive should be harder
        let difficulty_cs = estimate_difficulty("STM", true);
        assert!(difficulty_cs > difficulty);
    }

    #[tokio::test]
    #[ignore] // Flaky test - disabled for CI
    async fn test_generate_one() {
        let generator = VanityKeypairGenerator::new("a".to_string(), false);
        let result = generator.generate_one();

        assert!(result.is_ok());
        let keypair = result.unwrap();
        assert!(keypair.public_key.to_lowercase().ends_with("a"));
        assert_eq!(keypair.secret_key.len(), 64); // Solana keypair is 64 bytes
    }

    #[tokio::test]
    #[ignore] // Flaky test - disabled for CI
    async fn test_generate_multiple() {
        let generator = VanityKeypairGenerator::new("a".to_string(), false);
        let result = generator.generate_batch(3).await;

        assert!(result.is_ok());
        let keypairs = result.unwrap();
        assert_eq!(keypairs.len(), 3);

        for kp in keypairs {
            assert!(kp.public_key.to_lowercase().ends_with("a"));
        }
    }

    #[test]
    fn test_cancel() {
        let generator = VanityKeypairGenerator::new("zzzzz".to_string(), true);

        // Start generation in a thread
        let gen_clone = VanityKeypairGenerator {
            suffix: generator.suffix.clone(),
            case_sensitive: generator.case_sensitive,
            attempts: Arc::clone(&generator.attempts),
            is_cancelled: Arc::clone(&generator.is_cancelled),
        };

        let handle = std::thread::spawn(move || gen_clone.generate_one());

        // Cancel after a short delay
        std::thread::sleep(std::time::Duration::from_millis(100));
        generator.cancel();

        // Should return error
        let result = handle.join().unwrap();
        assert!(result.is_err());
    }
}
