use anyhow::Result;
use cache::DistributedCacheService;
use serde_json;
use std::sync::Arc;
use tokio::time::{self, Duration};

use super::types::{JobDefinition, JobPriority, JobType};

pub struct JobScheduler {
    cache_service: Arc<DistributedCacheService>,
}

impl JobScheduler {
    pub fn new(cache_service: Arc<DistributedCacheService>) -> Self {
        Self { cache_service }
    }

    pub async fn start_daily_cleanup(&self) -> Result<()> {
        let mut interval = time::interval(Duration::from_secs(86_400));

        loop {
            interval.tick().await;
            if let Err(e) = self.enqueue_cleanup_job().await {
                tracing::error!(error = %e, "Failed to enqueue daily cleanup job");
            }
        }
    }

    pub async fn start_sol_price_refresh(&self) -> Result<()> {
        let mut interval = time::interval(Duration::from_secs(30));

        loop {
            interval.tick().await;
            if let Err(e) = self.enqueue_sol_price_refresh().await {
                tracing::error!(error = %e, "Failed to enqueue SOL price refresh job");
            }
        }
    }

    pub async fn start_queued_trade_timeout_sweeper(&self, interval_seconds: u64) -> Result<()> {
        let mut interval = time::interval(Duration::from_secs(interval_seconds.max(1)));

        loop {
            interval.tick().await;
            if let Err(e) = self.enqueue_queued_trade_timeout_sweep().await {
                tracing::error!(error = %e, "Failed to enqueue queued trade timeout sweep job");
            }
        }
    }

    async fn enqueue_cleanup_job(&self) -> Result<()> {
        let cleanup_challenges_job = JobDefinition::new(JobType::CleanupExpiredChallenges)
            .with_priority(JobPriority::Low)
            .with_timeout(1800);

        match serde_json::to_string(&cleanup_challenges_job) {
            Ok(job_json) => {
                self.cache_service
                    .job_queue
                    .enqueue(cleanup_challenges_job.queue_name(), &job_json)
                    .await?;

                tracing::info!("Daily expired challenges cleanup job enqueued");
            }
            Err(e) => {
                tracing::error!(error = %e, "Failed to serialize expired challenges cleanup job");
            }
        }

        let cleanup_vanity_job = JobDefinition::new(JobType::CleanupConsumedVanityKeypairs {
            older_than_days: 30,
        })
        .with_priority(JobPriority::Low)
        .with_timeout(300);

        match serde_json::to_string(&cleanup_vanity_job) {
            Ok(job_json) => {
                self.cache_service
                    .job_queue
                    .enqueue(cleanup_vanity_job.queue_name(), &job_json)
                    .await?;

                tracing::info!("Daily consumed vanity keypairs cleanup job enqueued");
            }
            Err(e) => {
                tracing::error!(
                    error = %e,
                    "Failed to serialize vanity keypairs cleanup job"
                );
            }
        }

        Ok(())
    }

    async fn enqueue_sol_price_refresh(&self) -> Result<()> {
        let price_refresh_job = JobDefinition::new(JobType::RefreshSolPrice)
            .with_priority(JobPriority::High)
            .with_timeout(10)
            .with_max_retries(2);

        match serde_json::to_string(&price_refresh_job) {
            Ok(job_json) => {
                self.cache_service
                    .job_queue
                    .enqueue(price_refresh_job.queue_name(), &job_json)
                    .await?;

                tracing::debug!("SOL price refresh job enqueued");
            }
            Err(e) => {
                tracing::error!(error = %e, "Failed to serialize SOL price refresh job");
            }
        }

        Ok(())
    }

    async fn enqueue_queued_trade_timeout_sweep(&self) -> Result<()> {
        let job = JobDefinition::new(JobType::ExpireQueuedTrades)
            .with_priority(JobPriority::High)
            .with_timeout(30)
            .with_max_retries(1);

        match serde_json::to_string(&job) {
            Ok(job_json) => {
                self.cache_service
                    .job_queue
                    .enqueue(job.queue_name(), &job_json)
                    .await?;
                tracing::debug!("Queued trade timeout sweep job enqueued");
            }
            Err(e) => {
                tracing::error!(error = %e, "Failed to serialize queued trade timeout sweep job");
            }
        }

        Ok(())
    }

    pub async fn start_token_price_reference_refresh(&self) -> Result<()> {
        let mut interval = time::interval(Duration::from_secs(60));

        loop {
            interval.tick().await;
            if let Err(e) = self.enqueue_token_price_reference_refresh().await {
                tracing::error!(error = %e, "Failed to enqueue token price reference refresh job");
            }
        }
    }

    async fn enqueue_token_price_reference_refresh(&self) -> Result<()> {
        let price_ref_job = JobDefinition::new(JobType::RefreshTokenPriceReferences)
            .with_priority(JobPriority::Normal)
            .with_timeout(120);

        match serde_json::to_string(&price_ref_job) {
            Ok(job_json) => {
                self.cache_service
                    .job_queue
                    .enqueue(price_ref_job.queue_name(), &job_json)
                    .await?;

                tracing::debug!("Token price reference refresh job enqueued");
            }
            Err(e) => {
                tracing::error!(error = %e, "Failed to serialize token price reference refresh job");
            }
        }

        Ok(())
    }

    pub async fn start_user_portfolio_ohlc_refresh(&self, interval_seconds: u64) -> Result<()> {
        let interval_seconds = interval_seconds.max(60);
        let mut interval = time::interval(Duration::from_secs(interval_seconds));

        loop {
            interval.tick().await;
            if let Err(e) = self.enqueue_user_portfolio_ohlc_job().await {
                tracing::error!(
                    error = %e,
                    interval_seconds = interval_seconds,
                    "Failed to enqueue user portfolio OHLC job"
                );
            }
        }
    }

    async fn enqueue_user_portfolio_ohlc_job(&self) -> Result<()> {
        let job = JobDefinition::new(JobType::ComputeUserPortfolioOhlc)
            .with_priority(JobPriority::Normal)
            .with_timeout(300)
            .with_max_retries(2);

        match serde_json::to_string(&job) {
            Ok(job_json) => {
                self.cache_service
                    .job_queue
                    .enqueue(job.queue_name(), &job_json)
                    .await?;
                tracing::debug!("User portfolio OHLC job enqueued");
            }
            Err(e) => {
                tracing::error!(error = %e, "Failed to serialize user portfolio OHLC job");
            }
        }

        Ok(())
    }
}
