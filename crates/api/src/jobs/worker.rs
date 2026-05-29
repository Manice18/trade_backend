use anyhow::Result;
use cache::DistributedCacheService;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{RwLock, Semaphore};
use uuid::Uuid;

use super::processor::{JobExecutionContext, JobProcessor, JobResult};
use super::telemetry::spawn_with_hub;
use super::types::JobDefinition;

#[derive(Clone)]
#[allow(dead_code)]
pub struct WorkerConfig {
    pub max_concurrent_jobs: usize,
    pub poll_interval_ms: u64,
    pub max_execution_time_ms: u64,
    pub queue_priorities: HashMap<String, u8>,
    pub enabled_queues: Vec<String>,
    pub use_blocking_dequeue: bool,
    pub blocking_timeout_secs: usize,
    pub drain_queues: bool,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        let mut queue_priorities = HashMap::new();
        queue_priorities.insert("jobs:metrics".to_string(), 3);
        queue_priorities.insert("jobs:notifications".to_string(), 3);
        queue_priorities.insert("jobs:analytics".to_string(), 2);
        queue_priorities.insert("jobs:cache".to_string(), 2);
        queue_priorities.insert("jobs:vanity_keypairs".to_string(), 2);
        queue_priorities.insert("jobs:cleanup".to_string(), 1); // Low priority
        queue_priorities.insert("jobs:maintenance".to_string(), 1);
        queue_priorities.insert("jobs:backup".to_string(), 1);
        queue_priorities.insert("jobs:trading".to_string(), 4);
        queue_priorities.insert("jobs:trading_submit_hot".to_string(), 5);
        queue_priorities.insert("jobs:trading_submit_cold".to_string(), 4);

        Self {
            max_concurrent_jobs: 10,
            poll_interval_ms: 1000,         // 1 second
            max_execution_time_ms: 300_000, // 5 minutes
            queue_priorities,
            enabled_queues: vec![
                "jobs:metrics".to_string(),
                "jobs:notifications".to_string(),
                "jobs:analytics".to_string(),
                "jobs:cache".to_string(),
                "jobs:vanity_keypairs".to_string(),
                "jobs:cleanup".to_string(),
                "jobs:maintenance".to_string(),
                "jobs:backup".to_string(),
                "jobs:trading".to_string(),
                "jobs:trading_submit_hot".to_string(),
                "jobs:trading_submit_cold".to_string(),
            ],
            use_blocking_dequeue: false,
            blocking_timeout_secs: 1,
            drain_queues: false,
        }
    }
}

pub struct JobWorker {
    id: String,
    config: WorkerConfig,
    processor: JobProcessor,
    cache_service: Arc<DistributedCacheService>,
    semaphore: Arc<Semaphore>,
    shutdown_signal: Arc<tokio::sync::Notify>,
    is_running: Arc<RwLock<bool>>,
    stats: Arc<RwLock<WorkerStats>>,
}

#[derive(Debug, Default)]
struct WorkerStats {
    jobs_processed: u64,
    jobs_succeeded: u64,
    jobs_failed: u64,
    total_execution_time_ms: u64,
    last_job_timestamp: Option<chrono::DateTime<chrono::Utc>>,
}

impl JobWorker {
    pub fn new(config: WorkerConfig, context: JobExecutionContext) -> Self {
        let processor = JobProcessor::new(context.clone());
        let semaphore = Arc::new(Semaphore::new(config.max_concurrent_jobs));
        let worker_id = format!("worker_{}", Uuid::new_v4());
        let cache_service = context.cache_service.clone();

        Self {
            id: worker_id,
            config,
            processor,
            cache_service,
            semaphore,
            shutdown_signal: Arc::new(tokio::sync::Notify::new()),
            is_running: Arc::new(RwLock::new(false)),
            stats: Arc::new(RwLock::new(WorkerStats::default())),
        }
    }

    pub async fn start(&self) -> Result<()> {
        {
            let mut running = self.is_running.write().await;
            if *running {
                return Ok(()); // Already running
            }
            *running = true;
        }

        tracing::info!(worker_id = %self.id, "Starting job worker");

        // Start the main worker loop
        let worker_loop = self.worker_loop();

        // Start periodic stats reporting
        let stats_reporting = self.stats_reporting_loop();

        // Wait for shutdown signal or error
        tokio::select! {
            result = worker_loop => {
                if let Err(e) = result {
                    tracing::error!(worker_id = %self.id, error = %e, "Worker loop failed");
                }
            }
            result = stats_reporting => {
                if let Err(e) = result {
                    tracing::error!(worker_id = %self.id, error = %e, "Stats reporting failed");
                }
            }
        }

        *self.is_running.write().await = false;
        tracing::info!(worker_id = %self.id, "Job worker stopped");

        Ok(())
    }

    #[allow(dead_code)]
    pub async fn stop(&self) {
        tracing::info!(worker_id = %self.id, "Stopping job worker");
        self.shutdown_signal.notify_waiters();

        // Wait for all jobs to complete
        let _permits = self
            .semaphore
            .acquire_many(self.config.max_concurrent_jobs as u32)
            .await;

        *self.is_running.write().await = false;
    }

    async fn worker_loop(&self) -> Result<()> {
        if self.config.use_blocking_dequeue {
            return self.blocking_worker_loop().await;
        }

        let mut poll_interval =
            tokio::time::interval(Duration::from_millis(self.config.poll_interval_ms));

        loop {
            tokio::select! {
                _ = self.shutdown_signal.notified() => {
                    tracing::info!(worker_id = %self.id, "Received shutdown signal");
                    break;
                }
                _ = poll_interval.tick() => {
                    if let Err(e) = self.poll_and_process_jobs().await {
                        tracing::error!(worker_id = %self.id, error = %e, "Error polling jobs");
                    }
                }
            }
        }

        Ok(())
    }

    async fn blocking_worker_loop(&self) -> Result<()> {
        loop {
            tokio::select! {
                _ = self.shutdown_signal.notified() => {
                    tracing::info!(worker_id = %self.id, "Received shutdown signal");
                    break;
                }
                result = self.poll_and_process_jobs() => {
                    if let Err(e) = result {
                        tracing::error!(worker_id = %self.id, error = %e, "Error polling jobs");
                    }
                }
            }
        }
        Ok(())
    }

    async fn poll_and_process_jobs(&self) -> Result<()> {
        // Process queues by priority
        let mut queues_by_priority: Vec<_> = self.config.queue_priorities.iter().collect();
        queues_by_priority.sort_by_key(|(_, priority)| std::cmp::Reverse(*priority));
        let mut used_blocking_pop = false;

        for (queue_name, _priority) in queues_by_priority {
            if !self.config.enabled_queues.contains(queue_name) {
                continue;
            }

            loop {
                // Try to acquire a permit for concurrent execution.
                let Ok(permit) = self.semaphore.clone().try_acquire_owned() else {
                    break;
                };

                let job_data = if self.config.use_blocking_dequeue && !used_blocking_pop {
                    used_blocking_pop = true;
                    match self
                        .cache_service
                        .job_queue
                        .dequeue_blocking::<String>(queue_name, self.config.blocking_timeout_secs)
                        .await
                    {
                        Ok(data) => data,
                        Err(e) => {
                            tracing::error!(worker_id = %self.id, error = %e, "Blocking dequeue failed");
                            drop(permit);
                            break;
                        }
                    }
                } else {
                    match self
                        .cache_service
                        .job_queue
                        .dequeue::<String>(queue_name)
                        .await
                    {
                        Ok(data) => data,
                        Err(e) => {
                            tracing::error!(worker_id = %self.id, error = %e, "Dequeue failed");
                            drop(permit);
                            break;
                        }
                    }
                };

                let Some(job_data) = job_data else {
                    drop(permit);
                    break;
                };

                if let Ok(job) = serde_json::from_str::<JobDefinition>(&job_data) {
                    self.spawn_job_execution(job, permit);
                } else {
                    drop(permit);
                }

                if !self.config.drain_queues {
                    break;
                }
            }
        }

        Ok(())
    }

    fn spawn_job_execution(&self, job: JobDefinition, permit: tokio::sync::OwnedSemaphorePermit) {
        let processor = self.processor.clone();
        let stats = self.stats.clone();
        let worker_id = self.id.clone();
        let cache_service = self.cache_service.clone();

        spawn_with_hub(async move {
            let start_time = std::time::Instant::now();

            // Clone job FIRST before any field access to avoid borrow issues
            // We need two clones: one for execution, one for retry logic
            let job_for_execution = job.clone();
            let job_for_retry = job.clone();

            // Extract all needed values from job
            let job_type_str = format!("{:?}", job.job_type);
            let job_id = job.id;
            let job_queue = job.queue_name();
            let job_priority = job.priority;
            let job_retry_count = job.retry_count;
            let job_max_retries = job.max_retries;

            // Add Sentry breadcrumb for job start
            sentry::add_breadcrumb(sentry::Breadcrumb {
                ty: "info".into(),
                category: Some("job".into()),
                message: Some(format!("Starting job {job_id}")),
                data: {
                    let mut map = std::collections::BTreeMap::new();
                    map.insert("job_id".into(), job_id.to_string().into());
                    map.insert("job_type".into(), job_type_str.clone().into());
                    map.insert("queue".into(), job_queue.into());
                    map.insert("retry_count".into(), job_retry_count.into());
                    map.insert("worker_id".into(), worker_id.clone().into());
                    map
                },
                ..Default::default()
            });

            // Configure Sentry scope for this job
            sentry::configure_scope(|scope| {
                scope.set_tag("job_type", job_type_str.clone());
                scope.set_tag("job_id", job_id.to_string());
                scope.set_tag("worker_id", worker_id.clone());
                scope.set_tag("queue", job_queue);
                scope.set_context(
                    "job",
                    sentry::protocol::Context::Other({
                        let mut map = std::collections::BTreeMap::new();
                        map.insert("job_id".into(), job_id.to_string().into());
                        map.insert("retry_count".into(), job_retry_count.into());
                        map.insert("max_retries".into(), job_max_retries.into());
                        map.insert("priority".into(), (job_priority as i64).into());
                        map
                    }),
                );
            });

            // Start Sentry transaction for performance monitoring
            let transaction_name = format!("job.{job_type_str}");
            let transaction = sentry::start_transaction(sentry::TransactionContext::new(
                &transaction_name,
                "job.execution",
            ));
            sentry::configure_scope(|scope| scope.set_span(Some(transaction.clone().into())));

            let result = tokio::time::timeout(
                Duration::from_millis(300_000), // 5 minute timeout
                processor.execute_job(job_for_execution),
            )
            .await;

            // Finish transaction with appropriate status
            match &result {
                Ok(Ok(JobResult::Success)) => {
                    transaction.set_status(sentry::protocol::SpanStatus::Ok);
                }
                Ok(Ok(JobResult::Retry(_))) => {
                    transaction.set_status(sentry::protocol::SpanStatus::Aborted);
                }
                Ok(Ok(JobResult::Failure(_))) | Ok(Err(_)) | Err(_) => {
                    transaction.set_status(sentry::protocol::SpanStatus::InternalError);
                }
            }
            transaction.finish();

            let execution_time = start_time.elapsed();

            // Update worker stats
            {
                let mut worker_stats = stats.write().await;
                worker_stats.jobs_processed += 1;
                worker_stats.total_execution_time_ms += execution_time.as_millis() as u64;
                worker_stats.last_job_timestamp = Some(chrono::Utc::now());

                match result {
                    Ok(Ok(JobResult::Success)) => {
                        worker_stats.jobs_succeeded += 1;
                        tracing::debug!(
                            worker_id = %worker_id,
                            job_id = %job_id,
                            execution_time_ms = execution_time.as_millis(),
                            "Job completed successfully"
                        );

                        // Increment Redis counter for processing rate tracking
                        let counter_key = format!("job_stats:{job_queue}:completed");
                        if let Err(e) = cache_service.increment_counter(&counter_key, 1).await {
                            tracing::warn!(
                                error = %e,
                                queue = %job_queue,
                                "Failed to increment job completion counter"
                            );
                        }
                    }
                    Ok(Ok(JobResult::Retry(reason))) => {
                        // Increment retry count and check if we can retry
                        let mut retry_job = job_for_retry.clone();
                        retry_job.retry_count += 1;

                        if retry_job.retry_count < retry_job.max_retries {
                            // Schedule retry with exponential backoff
                            retry_job.schedule_retry();

                            tracing::warn!(
                                worker_id = %worker_id,
                                job_id = %retry_job.id,
                                retry_count = retry_job.retry_count,
                                max_retries = retry_job.max_retries,
                                scheduled_at = %retry_job.scheduled_at,
                                reason = %reason,
                                "Job scheduled for retry with exponential backoff"
                            );

                            // Capture warning in Sentry if approaching max retries
                            if retry_job.retry_count >= retry_job.max_retries - 1 {
                                sentry::with_scope(
                                    |scope| {
                                        scope.set_level(Some(sentry::Level::Warning));
                                        scope
                                            .set_extra("retry_count", retry_job.retry_count.into());
                                        scope
                                            .set_extra("max_retries", retry_job.max_retries.into());
                                        scope.set_extra("reason", reason.clone().into());
                                    },
                                    || {
                                        sentry::capture_message(
                                            &format!(
                                                "Job approaching max retries: {:?}",
                                                retry_job.job_type
                                            ),
                                            sentry::Level::Warning,
                                        );
                                    },
                                );
                            }

                            // Re-enqueue the job
                            if let Ok(job_json) = serde_json::to_string(&retry_job) {
                                let queue_name = retry_job.queue_name();
                                if let Err(e) =
                                    cache_service.job_queue.enqueue(queue_name, &job_json).await
                                {
                                    tracing::error!(
                                        worker_id = %worker_id,
                                        job_id = %retry_job.id,
                                        error = %e,
                                        "Failed to re-enqueue job for retry"
                                    );
                                    worker_stats.jobs_failed += 1;
                                }
                            } else {
                                tracing::error!(
                                    worker_id = %worker_id,
                                    job_id = %retry_job.id,
                                    "Failed to serialize job for retry"
                                );
                                worker_stats.jobs_failed += 1;
                            }
                        } else {
                            // Max retries exceeded - mark as failed
                            worker_stats.jobs_failed += 1;
                            tracing::error!(
                                worker_id = %worker_id,
                                job_id = %retry_job.id,
                                retry_count = retry_job.retry_count,
                                max_retries = retry_job.max_retries,
                                reason = %reason,
                                "Job exceeded max retries and failed permanently"
                            );

                            if let Err(e) =
                                processor.handle_retry_exhausted(&retry_job, &reason).await
                            {
                                tracing::error!(
                                    worker_id = %worker_id,
                                    job_id = %retry_job.id,
                                    error = %e,
                                    "Failed to run terminal retry exhaustion handler"
                                );
                            }

                            // Capture error in Sentry for max retries exceeded
                            sentry::with_scope(
                                |scope| {
                                    scope.set_level(Some(sentry::Level::Error));
                                    scope.set_extra("retry_count", retry_job.retry_count.into());
                                    scope.set_extra("max_retries", retry_job.max_retries.into());
                                    scope.set_extra("reason", reason.clone().into());
                                    scope.set_fingerprint(Some(&[
                                        "job-max-retries-exceeded",
                                        &format!("{:?}", retry_job.job_type),
                                    ]));
                                },
                                || {
                                    sentry::capture_message(
                                        &format!(
                                            "Job exceeded max retries: {:?} - {}",
                                            retry_job.job_type, reason
                                        ),
                                        sentry::Level::Error,
                                    );
                                },
                            );
                        }
                    }
                    Ok(Ok(JobResult::Failure(reason))) => {
                        worker_stats.jobs_failed += 1;
                        tracing::error!(
                            worker_id = %worker_id,
                            job_id = %job_id,
                            reason = %reason,
                            "Job execution failed without recovery"
                        );

                        // Capture permanent failure in Sentry
                        sentry::with_scope(
                            |scope| {
                                scope.set_level(Some(sentry::Level::Error));
                                scope.set_extra("reason", reason.clone().into());
                                scope.set_fingerprint(Some(&[
                                    "job-permanent-failure",
                                    &job_type_str,
                                ]));
                            },
                            || {
                                let msg =
                                    format!("Job permanent failure: {job_type_str} - {reason}");
                                sentry::capture_message(&msg, sentry::Level::Error);
                            },
                        );
                    }
                    Ok(Err(e)) => {
                        worker_stats.jobs_failed += 1;
                        tracing::error!(
                            worker_id = %worker_id,
                            job_id = %job_id,
                            error = %e,
                            "Job processor returned an error"
                        );

                        // Capture processor error in Sentry
                        sentry::with_scope(
                            |scope| {
                                scope.set_level(Some(sentry::Level::Error));
                                scope.set_extra("error", e.to_string().into());
                                scope
                                    .set_fingerprint(Some(&["job-processor-error", &job_type_str]));
                            },
                            || {
                                sentry::capture_error(&*e);
                            },
                        );
                    }
                    Err(e) => {
                        worker_stats.jobs_failed += 1;
                        tracing::error!(
                            worker_id = %worker_id,
                            job_id = %job_id,
                            error = %e,
                            "Job execution timed out or was cancelled"
                        );

                        // Capture timeout error in Sentry
                        let error_msg = format!("Job timeout: {job_type_str} - {e}");
                        sentry::with_scope(
                            |scope| {
                                scope.set_level(Some(sentry::Level::Error));
                                scope.set_extra("error", e.to_string().into());
                                scope.set_extra(
                                    "execution_time_ms",
                                    (execution_time.as_millis() as i64).into(),
                                );
                                scope.set_extra("timeout_ms", 300_000i64.into());
                                scope.set_fingerprint(Some(&["job-timeout", &job_type_str]));
                            },
                            || {
                                sentry::capture_message(&error_msg, sentry::Level::Error);
                            },
                        );
                    }
                }
            }

            drop(permit); // Release the semaphore permit
        });
    }

    async fn stats_reporting_loop(&self) -> Result<()> {
        let mut stats_interval = tokio::time::interval(Duration::from_secs(60)); // Report every minute

        loop {
            tokio::select! {
                _ = self.shutdown_signal.notified() => {
                    break;
                }
                _ = stats_interval.tick() => {
                    self.report_stats().await;
                }
            }
        }

        Ok(())
    }

    async fn report_stats(&self) {
        let stats = self.stats.read().await;

        tracing::info!(
            worker_id = %self.id,
            jobs_processed = stats.jobs_processed,
            jobs_succeeded = stats.jobs_succeeded,
            jobs_failed = stats.jobs_failed,
            avg_execution_time_ms = if stats.jobs_processed > 0 {
                stats.total_execution_time_ms / stats.jobs_processed
            } else { 0 },
            "Worker statistics"
        );

        // Store stats in cache for monitoring
        let worker_stats = serde_json::json!({
            "worker_id": self.id,
            "jobs_processed": stats.jobs_processed,
            "jobs_succeeded": stats.jobs_succeeded,
            "jobs_failed": stats.jobs_failed,
            "avg_execution_time_ms": if stats.jobs_processed > 0 {
                stats.total_execution_time_ms / stats.jobs_processed
            } else { 0 },
            "last_job_timestamp": stats.last_job_timestamp,
            "timestamp": chrono::Utc::now()
        });

        if let Ok(stats_json) = serde_json::to_string(&worker_stats) {
            let _ = self
                .cache_service
                .job_queue
                .enqueue("metrics", &stats_json)
                .await;
        }
    }

    #[allow(dead_code)]
    pub async fn get_stats(&self) -> WorkerStatsSnapshot {
        let stats = self.stats.read().await;
        WorkerStatsSnapshot {
            worker_id: self.id.clone(),
            jobs_processed: stats.jobs_processed,
            jobs_succeeded: stats.jobs_succeeded,
            jobs_failed: stats.jobs_failed,
            avg_execution_time_ms: if stats.jobs_processed > 0 {
                stats.total_execution_time_ms / stats.jobs_processed
            } else {
                0
            },
            last_job_timestamp: stats.last_job_timestamp,
            is_running: *self.is_running.read().await,
        }
    }
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct WorkerStatsSnapshot {
    pub worker_id: String,
    pub jobs_processed: u64,
    pub jobs_succeeded: u64,
    pub jobs_failed: u64,
    pub avg_execution_time_ms: u64,
    pub last_job_timestamp: Option<chrono::DateTime<chrono::Utc>>,
    pub is_running: bool,
}

// Worker pool for managing multiple workers
pub struct WorkerPool {
    workers: Vec<Arc<JobWorker>>,
}

impl WorkerPool {
    pub fn new(worker_count: usize, config: WorkerConfig, context: JobExecutionContext) -> Self {
        let workers = (0..worker_count)
            .map(|_| Arc::new(JobWorker::new(config.clone(), context.clone())))
            .collect();

        Self { workers }
    }

    pub async fn start_all(&self) -> Result<()> {
        tracing::info!(worker_count = self.workers.len(), "Starting worker pool");

        let mut join_handles = Vec::new();

        for worker in &self.workers {
            let worker = worker.clone();
            let handle = spawn_with_hub(async move {
                if let Err(e) = worker.start().await {
                    tracing::error!(error = %e, "Worker failed");
                }
            });
            join_handles.push(handle);
        }

        // Wait for all workers to complete (this would normally run indefinitely)
        for handle in join_handles {
            let _ = handle.await;
        }

        Ok(())
    }

    #[allow(dead_code)]
    pub async fn stop_all(&self) {
        tracing::info!("Stopping all workers");

        for worker in &self.workers {
            worker.stop().await;
        }
    }

    #[allow(dead_code)]
    pub async fn get_pool_stats(&self) -> PoolStats {
        let mut total_processed = 0;
        let mut total_succeeded = 0;
        let mut total_failed = 0;
        let mut total_execution_time = 0;
        let mut running_workers = 0;

        for worker in &self.workers {
            let stats = worker.get_stats().await;
            total_processed += stats.jobs_processed;
            total_succeeded += stats.jobs_succeeded;
            total_failed += stats.jobs_failed;
            total_execution_time += stats.avg_execution_time_ms * stats.jobs_processed;

            if stats.is_running {
                running_workers += 1;
            }
        }

        PoolStats {
            total_workers: self.workers.len(),
            running_workers,
            total_jobs_processed: total_processed,
            total_jobs_succeeded: total_succeeded,
            total_jobs_failed: total_failed,
            avg_execution_time_ms: if total_processed > 0 {
                total_execution_time / total_processed
            } else {
                0
            },
        }
    }
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct PoolStats {
    pub total_workers: usize,
    pub running_workers: usize,
    pub total_jobs_processed: u64,
    pub total_jobs_succeeded: u64,
    pub total_jobs_failed: u64,
    pub avg_execution_time_ms: u64,
}
