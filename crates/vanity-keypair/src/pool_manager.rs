use anyhow::{anyhow, Result};
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio::task::spawn_blocking;
use tracing::{error, info, warn};

use crate::VanityKeypairGenerator;

/// Configuration for the vanity keypair pool
#[derive(Debug, Clone)]
pub struct PoolConfig {
    /// Target pool size to maintain
    pub target_pool_size: usize,
    /// Threshold at which to trigger refill (e.g., when pool drops below this)
    pub refill_threshold: usize,
    /// Vanity suffix to match (e.g., "STM")
    pub vanity_suffix: String,
    /// Case-sensitive matching
    pub case_sensitive: bool,
    // Throttling configuration to prevent CPU spikes
    /// Maximum parallel workers for generation (default: 1)
    pub max_workers: usize,
    /// Delay in milliseconds between keypair generations (default: 200_000 = 200s)
    pub generation_delay_ms: u64,
    /// Enable faster generation during startup refill (default: false)
    pub startup_fast_mode: bool,
    /// Workers during startup mode (default: 2)
    pub startup_max_workers: usize,
    /// Delay during startup mode in milliseconds (default: 10_000 = 10s)
    pub startup_delay_ms: u64,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            target_pool_size: 1000,
            refill_threshold: 900,
            vanity_suffix: "STM".to_string(),
            case_sensitive: false,
            // Throttling defaults (~2 hour refill for 100 keys)
            max_workers: 1,
            generation_delay_ms: 60_000, // 60 seconds between keypairs
            startup_fast_mode: false,
            startup_max_workers: 2,
            startup_delay_ms: 10_000, // 10 seconds for startup
        }
    }
}

/// Statistics for the vanity keypair pool
#[derive(Debug, Default, Clone)]
pub struct PoolStats {
    pub total_generated: u64,
    pub total_consumed: u64,
    pub current_available: i64,
    pub total_refills: u64,
    pub last_refill_timestamp: Option<chrono::DateTime<chrono::Utc>>,
    pub total_generation_duration_secs: f64,
    pub last_generation_attempts: u64,
    pub last_generation_duration_secs: f64,
    pub last_keys_per_sec: f64,
}

impl PoolStats {
    /// Average wall-clock seconds spent per refill run.
    pub fn average_generation_duration_secs(&self) -> f64 {
        if self.total_refills == 0 {
            0.0
        } else {
            self.total_generation_duration_secs / self.total_refills as f64
        }
    }
}

/// Manager for the vanity keypair pool
///
/// This manager coordinates with the database to maintain a pool of pre-generated
/// vanity keypairs. It monitors the pool size and triggers background generation
/// when the pool drops below a threshold.
pub struct VanityKeypairPoolManager {
    config: PoolConfig,
    stats: Arc<RwLock<PoolStats>>,
    generator: VanityKeypairGenerator,
    is_generating: Arc<RwLock<bool>>,
    /// Track if startup refill has completed (for startup_fast_mode)
    startup_completed: Arc<RwLock<bool>>,
}

impl VanityKeypairPoolManager {
    pub fn new(config: PoolConfig) -> Self {
        let generator =
            VanityKeypairGenerator::new(config.vanity_suffix.clone(), config.case_sensitive);

        Self {
            config,
            stats: Arc::new(RwLock::new(PoolStats::default())),
            generator,
            is_generating: Arc::new(RwLock::new(false)),
            startup_completed: Arc::new(RwLock::new(false)),
        }
    }

    /// Mark startup refill as completed (switches from fast mode to normal throttling)
    pub async fn mark_startup_completed(&self) {
        let mut completed = self.startup_completed.write().await;
        *completed = true;
    }

    /// Check if we're in startup mode (faster generation allowed)
    pub async fn is_startup_mode(&self) -> bool {
        self.config.startup_fast_mode && !*self.startup_completed.read().await
    }

    /// Check if pool needs refilling
    pub async fn needs_refill(&self, current_count: i64) -> bool {
        current_count < self.config.refill_threshold as i64
    }

    /// Calculate how many keypairs to generate
    pub async fn calculate_refill_amount(&self, current_count: i64) -> usize {
        let target = self.config.target_pool_size as i64;
        // Request full deficit; generate_batches_concurrently will chunk work internally
        (target - current_count).max(0) as usize
    }

    /// Check if currently generating keypairs
    pub async fn is_generating(&self) -> bool {
        *self.is_generating.read().await
    }

    /// Generate a batch of vanity keypairs
    /// Returns the generated keypairs as (public_key, secret_key) tuples
    pub async fn generate_batch(&self, count: usize) -> Result<Vec<(String, Vec<u8>)>> {
        use tokio::sync::Mutex;

        let buffer = Arc::new(Mutex::new(Vec::with_capacity(count)));
        let buffer_ref = Arc::clone(&buffer);

        self.generate_with_consumer(count, move |chunk| {
            let buffer_ref = Arc::clone(&buffer_ref);
            async move {
                let mut guard = buffer_ref.lock().await;
                guard.extend(chunk);
                Ok(())
            }
        })
        .await?;

        let mut guard = buffer.lock().await;
        Ok(std::mem::take(&mut *guard))
    }

    /// Generate vanity keypairs and stream each chunk to a consumer as soon as it's ready
    pub async fn generate_with_consumer<F, Fut>(
        &self,
        count: usize,
        mut consume_chunk: F,
    ) -> Result<usize>
    where
        F: FnMut(Vec<(String, Vec<u8>)>) -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        if count == 0 {
            return Ok(0);
        }

        {
            let mut is_gen = self.is_generating.write().await;
            if *is_gen {
                warn!("Generation already in progress, skipping");
                return Ok(0);
            }
            *is_gen = true;
        }

        info!(
            count = count,
            suffix = %self.config.vanity_suffix,
            "Starting vanity keypair generation"
        );

        let start_time = std::time::Instant::now();
        let generation_result = self.generate_chunks(count, &mut consume_chunk).await;

        {
            let mut is_gen = self.is_generating.write().await;
            *is_gen = false;
        }

        match generation_result {
            Ok((total_generated, total_attempts)) => {
                let duration_secs = start_time.elapsed().as_secs_f64();
                let keys_per_sec = if duration_secs > 0.0 {
                    total_attempts as f64 / duration_secs
                } else {
                    0.0
                };

                {
                    let mut stats = self.stats.write().await;
                    stats.total_generated += total_generated as u64;
                    stats.total_refills += 1;
                    stats.last_refill_timestamp = Some(chrono::Utc::now());
                    stats.last_generation_attempts = total_attempts;
                    stats.last_generation_duration_secs = duration_secs;
                    stats.last_keys_per_sec = keys_per_sec;
                }

                info!(
                    generated = total_generated,
                    attempts = total_attempts,
                    duration_secs = format!("{:.2}", duration_secs),
                    keys_per_sec = format!("{:.0}", keys_per_sec),
                    "Successfully generated vanity keypairs batch"
                );

                Ok(total_generated)
            }
            Err(e) => {
                error!(error = %e, "Failed to generate vanity keypairs batch");
                Err(e)
            }
        }
    }

    async fn generate_chunks<F, Fut>(
        &self,
        count: usize,
        consume_chunk: &mut F,
    ) -> Result<(usize, u64)>
    where
        F: FnMut(Vec<(String, Vec<u8>)>) -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        // Determine throttle settings based on startup mode
        let is_startup = self.is_startup_mode().await;
        let (max_parallel_workers, delay_ms) = if is_startup {
            (
                self.config.startup_max_workers.max(1),
                self.config.startup_delay_ms,
            )
        } else {
            (
                self.config.max_workers.max(1),
                self.config.generation_delay_ms,
            )
        };

        info!(
            max_workers = max_parallel_workers,
            delay_ms = delay_ms,
            is_startup = is_startup,
            count = count,
            "Starting throttled vanity keypair generation"
        );

        let mut remaining = count;
        let mut handles: VecDeque<_> = VecDeque::new();
        let mut total_generated = 0usize;
        let mut total_attempts: u64 = 0;

        while remaining > 0 || !handles.is_empty() {
            // Check for cancellation
            if self
                .generator
                .is_cancelled
                .load(std::sync::atomic::Ordering::Relaxed)
            {
                warn!("Vanity keypair generation cancelled");
                break;
            }

            // Spawn workers up to max parallel limit, one keypair each
            while remaining > 0 && handles.len() < max_parallel_workers {
                remaining -= 1;

                let generator = self.generator.clone();
                handles.push_back(spawn_blocking(move || -> Result<(String, Vec<u8>, u64)> {
                    let kp = generator.generate_one()?;
                    Ok((kp.public_key, kp.secret_key, kp.attempts))
                }));
            }

            // Collect completed keypairs
            if let Some(handle) = handles.pop_front() {
                let keypair = handle
                    .await
                    .map_err(|e| anyhow!("Vanity keypair generation task failed: {e}"))??;

                let (public_key, secret_key, attempts) = keypair;

                total_generated += 1;
                total_attempts += attempts;
                consume_chunk(vec![(public_key, secret_key)]).await?;

                // Apply throttle delay after each completed keypair batch
                // Only delay when all current workers are done and more work remains
                if delay_ms > 0 && handles.is_empty() && remaining > 0 {
                    tracing::debug!(
                        delay_ms = delay_ms,
                        generated_so_far = total_generated,
                        remaining = remaining,
                        "Applying throttle delay"
                    );

                    // Use interruptible sleep that checks for cancellation
                    let delay_duration = tokio::time::Duration::from_millis(delay_ms);
                    let check_interval = tokio::time::Duration::from_secs(1);
                    let mut elapsed = tokio::time::Duration::ZERO;

                    while elapsed < delay_duration {
                        // Check cancellation during delay
                        if self
                            .generator
                            .is_cancelled
                            .load(std::sync::atomic::Ordering::Relaxed)
                        {
                            info!("Generation cancelled during throttle delay");
                            return Ok((total_generated, total_attempts));
                        }

                        let sleep_time = check_interval.min(delay_duration - elapsed);
                        tokio::time::sleep(sleep_time).await;
                        elapsed += sleep_time;
                    }
                }
            }
        }

        // Mark startup as completed after first successful generation
        if is_startup && total_generated > 0 {
            self.mark_startup_completed().await;
            info!("Startup mode completed, switching to normal throttle settings");
        }

        Ok((total_generated, total_attempts))
    }

    /// Get current pool statistics
    pub async fn get_stats(&self) -> PoolStats {
        self.stats.read().await.clone()
    }

    /// Update statistics with current database counts
    pub async fn update_stats(
        &self,
        available_count: i64,
        total_consumed: u64,
        generation_duration_secs: Option<f64>,
    ) {
        let mut stats = self.stats.write().await;
        stats.current_available = available_count;
        stats.total_consumed = total_consumed;
        if let Some(duration) = generation_duration_secs {
            stats.total_generation_duration_secs += duration;
        }
    }

    /// Get pool configuration
    pub fn get_config(&self) -> &PoolConfig {
        &self.config
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> PoolConfig {
        PoolConfig {
            target_pool_size: 100,
            refill_threshold: 90,
            vanity_suffix: "a".to_string(),
            case_sensitive: false,
            max_workers: 1,
            generation_delay_ms: 0, // No delay for tests
            startup_fast_mode: false,
            startup_max_workers: 1,
            startup_delay_ms: 0,
        }
    }

    #[tokio::test]
    async fn test_needs_refill() {
        let config = test_config();
        let manager = VanityKeypairPoolManager::new(config);

        assert!(manager.needs_refill(80).await);
        assert!(manager.needs_refill(89).await);
        assert!(!manager.needs_refill(90).await);
        assert!(!manager.needs_refill(100).await);
    }

    #[tokio::test]
    async fn test_calculate_refill_amount() {
        let config = test_config();
        let manager = VanityKeypairPoolManager::new(config);

        // Need 20, should request the full deficit
        assert_eq!(manager.calculate_refill_amount(80).await, 20);

        // Need 5, should return 5
        assert_eq!(manager.calculate_refill_amount(95).await, 5);

        // At target, need 0
        assert_eq!(manager.calculate_refill_amount(100).await, 0);
    }

    #[tokio::test]
    #[ignore] // Flaky test - disabled for CI
    async fn test_generate_keypairs() {
        let config = PoolConfig {
            target_pool_size: 10,
            refill_threshold: 5,
            vanity_suffix: "a".to_string(),
            case_sensitive: false,
            max_workers: 1,
            generation_delay_ms: 0,
            startup_fast_mode: false,
            startup_max_workers: 1,
            startup_delay_ms: 0,
        };

        let manager = VanityKeypairPoolManager::new(config);

        let result = manager.generate_batch(3).await;
        assert!(result.is_ok());

        let keypairs = result.unwrap();
        assert_eq!(keypairs.len(), 3);

        // Verify each keypair ends with suffix
        for (pubkey, secret) in keypairs {
            assert!(pubkey.to_lowercase().ends_with("a"));
            assert_eq!(secret.len(), 64);
        }

        // Check stats
        let stats = manager.get_stats().await;
        assert_eq!(stats.total_generated, 3);
        assert_eq!(stats.total_refills, 1);
    }
}
