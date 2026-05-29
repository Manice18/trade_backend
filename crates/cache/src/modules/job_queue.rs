use crate::{constants::*, RedisHandle};
use anyhow::Result;
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};

/// Job queue module
///
/// Provides Redis-based job queue operations:
/// - LPUSH for enqueuing (add to tail)
/// - BRPOP for dequeuing (blocking pop from head)
/// - Queue depth monitoring
pub struct JobQueue {
    handle: RedisHandle,
}

impl JobQueue {
    pub fn new(handle: RedisHandle) -> Self {
        Self { handle }
    }

    /// Enqueue a job to the specified queue
    ///
    /// Jobs are serialized as JSON and pushed to the tail of the queue (LPUSH).
    pub async fn enqueue<T>(&self, queue_name: &str, job: &T) -> Result<()>
    where
        T: Serialize,
    {
        let key = format!("{JOBS}:{queue_name}");
        let serialized = serde_json::to_string(job)?;
        let mut conn = self.handle.get_connection().await?;
        conn.lpush::<_, _, ()>(&key, serialized).await?;
        Ok(())
    }

    /// Dequeue a job from the specified queue (non-blocking)
    ///
    /// Pops from the head of the queue (RPOP).
    /// Returns None if the queue is empty.
    pub async fn dequeue<T>(&self, queue_name: &str) -> Result<Option<T>>
    where
        T: for<'de> Deserialize<'de>,
    {
        let key = format!("{JOBS}:{queue_name}");
        let mut conn = self.handle.get_connection().await?;
        let result: Option<String> = conn.rpop(&key, None).await?;

        match result {
            Some(serialized) => {
                let job = serde_json::from_str(&serialized)?;
                Ok(Some(job))
            }
            None => Ok(None),
        }
    }

    /// Dequeue a job with blocking wait (BRPOP)
    ///
    /// Blocks until a job is available or timeout is reached.
    /// Timeout is in seconds (0 = block indefinitely).
    pub async fn dequeue_blocking<T>(&self, queue_name: &str, timeout: usize) -> Result<Option<T>>
    where
        T: for<'de> Deserialize<'de>,
    {
        let key = format!("{JOBS}:{queue_name}");
        let mut conn = self.handle.get_connection().await?;
        let result: Option<(String, String)> = conn.brpop(&key, timeout as f64).await?;

        match result {
            Some((_, serialized)) => {
                let job = serde_json::from_str(&serialized)?;
                Ok(Some(job))
            }
            None => Ok(None),
        }
    }

    /// Get the number of jobs in a queue
    ///
    /// Useful for:
    /// - Monitoring queue depth
    /// - Alerting on backlogs
    /// - Capacity planning
    pub async fn get_queue_depth(&self, queue_name: &str) -> Result<i64> {
        let key = format!("{JOBS}:{queue_name}");
        let mut conn = self.handle.get_connection().await?;
        let length: i64 = conn.llen(&key).await?;
        Ok(length)
    }

    /// Peek at the next job without removing it
    ///
    /// Useful for job inspection and debugging.
    pub async fn peek<T>(&self, queue_name: &str) -> Result<Option<T>>
    where
        T: for<'de> Deserialize<'de>,
    {
        let key = format!("{JOBS}:{queue_name}");
        let mut conn = self.handle.get_connection().await?;
        let result: Option<String> = conn.lindex(&key, -1).await?;

        match result {
            Some(serialized) => {
                let job = serde_json::from_str(&serialized)?;
                Ok(Some(job))
            }
            None => Ok(None),
        }
    }

    /// Clear all jobs from a queue
    ///
    /// Useful for:
    /// - Testing
    /// - Emergency queue reset
    /// - Clearing stale jobs
    pub async fn clear_queue(&self, queue_name: &str) -> Result<bool> {
        let key = format!("{JOBS}:{queue_name}");
        let mut conn = self.handle.get_connection().await?;
        let deleted: u64 = conn.del(&key).await?;
        Ok(deleted > 0)
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    #[ignore] // Requires Redis instance
    async fn test_job_queue_fifo() {
        // This test would verify FIFO ordering
    }

    #[tokio::test]
    #[ignore]
    async fn test_blocking_dequeue() {
        // This test would verify BRPOP behavior
    }

    #[tokio::test]
    #[ignore]
    async fn test_queue_depth_monitoring() {
        // This test would verify depth tracking
    }
}
