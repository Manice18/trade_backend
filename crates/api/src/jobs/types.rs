use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum JobType {
    SendUserNotification {
        user_id: Uuid,
        notification_type: String,
        message: String,
        metadata: Option<serde_json::Value>,
    },
    /// Send a push notification via Firebase to all registered devices for a user.
    SendPushNotification {
        user_id: Uuid,
        title: String,
        body: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        data: Option<serde_json::Value>,
        #[serde(default)]
        high_priority: bool,
    },
    UpdateUserMetrics {
        user_id: Uuid,
    },
    /// Hourly: compute user portfolio snapshots and derived OHLC windows in ClickHouse.
    ComputeUserPortfolioOhlc,
    SyncFollowerCounts,
    CleanupInactiveSessions,

    RefreshCachedData {
        cache_key: String,
        data_type: String,
    },
    InvalidateCache {
        pattern: String,
    },

    DatabaseMaintenance {
        operation: String,
    },
    LogRotation,
    MetricsCollection {
        metric_type: String,
        timestamp: DateTime<Utc>,
    },

    CleanupExpiredChallenges,
    RefreshSolPrice,

    RefillVanityKeypairPool {
        target_count: usize,
    },
    CleanupConsumedVanityKeypairs {
        older_than_days: i64,
    },

    RefreshTokenPriceReferences,

    SubmitTrade {
        order_id: Uuid,
        user_id: Uuid,
        server_wallet_id: String,
        server_wallet_address: String,
        trade_type: String,
        token_mint: String,
        amount: String,
        minimum_output: Option<String>,
        recipient: Option<String>,
        priority_fee: Option<u64>,
        idempotency_key: Option<String>,
    },
    SubmitTradeV2 {
        order_id: Uuid,
        user_id: Uuid,
        server_wallet_id: String,
        server_wallet_address: String,
        priority_fee: Option<u64>,
        allow_server_reroute: bool,
        is_hot: bool,
        enqueued_at: DateTime<Utc>,
    },
    ExpireQueuedTrades,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum JobPriority {
    Low = 1,
    #[default]
    Normal = 2,
    High = 3,
    Critical = 4,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum JobStatus {
    Pending,
    Running,
    Completed,
    Failed { error: String, retry_count: u32 },
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobDefinition {
    pub id: Uuid,
    pub job_type: JobType,
    pub priority: JobPriority,
    pub status: JobStatus,
    pub scheduled_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub retry_count: u32,
    pub max_retries: u32,
    pub timeout_seconds: u64,
    pub created_by: Option<Uuid>,
    pub metadata: Option<serde_json::Value>,
}

#[allow(dead_code)]
impl JobDefinition {
    pub fn new(job_type: JobType) -> Self {
        Self {
            id: Uuid::new_v4(),
            job_type,
            priority: JobPriority::default(),
            status: JobStatus::Pending,
            scheduled_at: Utc::now(),
            started_at: None,
            completed_at: None,
            retry_count: 0,
            max_retries: 3,
            timeout_seconds: 300,
            created_by: None,
            metadata: None,
        }
    }

    pub fn with_priority(mut self, priority: JobPriority) -> Self {
        self.priority = priority;
        self
    }

    pub fn with_delay(mut self, delay: chrono::Duration) -> Self {
        self.scheduled_at = Utc::now() + delay;
        self
    }

    pub fn with_timeout(mut self, timeout_seconds: u64) -> Self {
        self.timeout_seconds = timeout_seconds;
        self
    }

    pub fn with_max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = max_retries;
        self
    }

    pub fn with_metadata(mut self, metadata: serde_json::Value) -> Self {
        self.metadata = Some(metadata);
        self
    }

    pub fn with_created_by(mut self, user_id: Uuid) -> Self {
        self.created_by = Some(user_id);
        self
    }

    pub fn queue_name(&self) -> &'static str {
        match &self.job_type {
            JobType::SendUserNotification { .. } => "jobs:notifications",
            JobType::SendPushNotification { .. } => "jobs:notifications",
            JobType::UpdateUserMetrics { .. } => "jobs:user_metrics",
            JobType::SyncFollowerCounts => "jobs:user_metrics",
            JobType::CleanupInactiveSessions => "jobs:cleanup",
            JobType::RefreshCachedData { .. } => "jobs:cache",
            JobType::InvalidateCache { .. } => "jobs:cache",
            JobType::DatabaseMaintenance { .. } => "jobs:maintenance",
            JobType::LogRotation => "jobs:maintenance",
            JobType::MetricsCollection { .. } => "jobs:metrics",
            JobType::ComputeUserPortfolioOhlc => "jobs:metrics",
            JobType::CleanupExpiredChallenges => "jobs:auth",
            JobType::RefreshSolPrice => "jobs:cache",
            JobType::RefillVanityKeypairPool { .. } => "jobs:vanity_keypairs",
            JobType::CleanupConsumedVanityKeypairs { .. } => "jobs:vanity_keypairs",
            JobType::RefreshTokenPriceReferences => "jobs:cache",
            JobType::SubmitTrade { .. } => "jobs:trading",
            JobType::SubmitTradeV2 { is_hot, .. } => {
                if *is_hot {
                    "jobs:trading_submit_hot"
                } else {
                    "jobs:trading_submit_cold"
                }
            }
            JobType::ExpireQueuedTrades => "jobs:trading",
        }
    }

    pub fn is_ready(&self) -> bool {
        matches!(self.status, JobStatus::Pending) && self.scheduled_at <= Utc::now()
    }

    pub fn can_retry(&self) -> bool {
        self.retry_count < self.max_retries && matches!(self.status, JobStatus::Failed { .. })
    }

    pub fn mark_started(&mut self) {
        self.status = JobStatus::Running;
        self.started_at = Some(Utc::now());
    }

    pub fn mark_completed(&mut self) {
        self.status = JobStatus::Completed;
        self.completed_at = Some(Utc::now());
    }

    pub fn mark_failed(&mut self, error: String) {
        self.retry_count += 1;
        self.status = JobStatus::Failed {
            error,
            retry_count: self.retry_count,
        };
        self.completed_at = Some(Utc::now());
    }

    pub fn schedule_retry(&mut self) {
        if self.can_retry() {
            let backoff_seconds = 2_u64.pow(self.retry_count) * 60;
            self.scheduled_at = Utc::now() + chrono::Duration::seconds(backoff_seconds as i64);
            self.status = JobStatus::Pending;
            self.started_at = None;
            self.completed_at = None;
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobMetrics {
    pub job_id: Uuid,
    pub job_type: String,
    pub queue_name: String,
    pub execution_time_ms: u64,
    pub success: bool,
    pub error_message: Option<String>,
    pub retry_count: u32,
    pub worker_instance: String,
    pub timestamp: DateTime<Utc>,
}
