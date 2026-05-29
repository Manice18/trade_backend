//! S3 Archival Service for raw trades
//!
//! Archives old trades to S3 before deletion for compliance and data recovery.
//! Trades are stored as gzip-compressed JSON files with date-based partitioning.
//!
//! S3 Key format: {prefix}year={YYYY}/month={MM}/day={DD}/trades_{timestamp}_{batch}.json.gz
//!
//! Environment variables:
//! - S3_ARCHIVAL_ENABLED: Enable/disable archival (default: false)
//! - S3_ARCHIVAL_BUCKET: S3 bucket name for archives
//! - S3_ARCHIVAL_KEY_PREFIX: Key prefix (default: "archives/trades/")
//! - S3_ARCHIVAL_BATCH_SIZE: Batch size for fetching trades (default: 10000)

use std::io::Write;

use anyhow::Result;
use aws_sdk_s3::Client as S3Client;
use chrono::Utc;
use flate2::write::GzEncoder;
use flate2::Compression;
use serde::Serialize;
use tracing::{error, info, warn};

use crate::config::S3ArchivalConfig;
use db::token_indexing::{IndexedTrade, RetentionQueries};

/// Serializable trade struct for archival
#[derive(Debug, Serialize)]
pub struct ArchivedTrade {
    pub id: String,
    pub token_mint: String,
    pub transaction_hash: String,
    pub transaction_type: String,
    pub current_price_in_sol: String,
    pub amount_sol: String,
    pub amount_token: String,
    pub user_address: String,
    pub virtual_pool: String,
    pub bonding_curve_progress: String,
    pub market_cap: String,
    pub quote_reserve: Option<String>,
    pub created_at: String,
}

impl From<&IndexedTrade> for ArchivedTrade {
    fn from(trade: &IndexedTrade) -> Self {
        Self {
            id: trade.id.to_string(),
            token_mint: trade.token_mint.clone(),
            transaction_hash: trade.transaction_hash.clone(),
            transaction_type: trade.transaction_type.clone(),
            current_price_in_sol: trade.current_price_in_sol.to_string(),
            amount_sol: trade.amount_sol.to_string(),
            amount_token: trade.amount_token.to_string(),
            user_address: trade.user_address.clone(),
            virtual_pool: trade.virtual_pool.clone(),
            bonding_curve_progress: trade.bonding_curve_progress.to_string(),
            market_cap: trade.market_cap.to_string(),
            quote_reserve: trade.quote_reserve.map(|d| d.to_string()),
            created_at: trade.created_at.to_rfc3339(),
        }
    }
}

/// Archival result summary
#[derive(Debug, Clone)]
pub struct ArchivalResult {
    pub trades_archived: u64,
    pub files_created: u64,
    pub bytes_uploaded: u64,
}

/// S3 Archival Service
pub struct S3ArchivalService {
    s3_client: S3Client,
    config: S3ArchivalConfig,
    retention_queries: RetentionQueries,
}

impl S3ArchivalService {
    /// Create a new S3 archival service
    pub async fn new(
        config: S3ArchivalConfig,
        retention_queries: RetentionQueries,
    ) -> Result<Self> {
        let aws_config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
        let s3_client = S3Client::new(&aws_config);

        Ok(Self {
            s3_client,
            config,
            retention_queries,
        })
    }

    /// Archive trades older than the retention period to S3
    /// Returns the number of trades archived and files created
    pub async fn archive_old_trades(&self, retention_days: i64) -> Result<ArchivalResult> {
        if !self.config.enabled {
            info!("S3 archival is disabled, skipping");
            return Ok(ArchivalResult {
                trades_archived: 0,
                files_created: 0,
                bytes_uploaded: 0,
            });
        }

        if self.config.bucket_name.is_empty() {
            warn!("S3 archival bucket not configured, skipping");
            return Ok(ArchivalResult {
                trades_archived: 0,
                files_created: 0,
                bytes_uploaded: 0,
            });
        }

        // Count total trades to archive
        let total_count = self
            .retention_queries
            .count_old_trades(retention_days)
            .await?;
        if total_count == 0 {
            info!("No trades to archive");
            return Ok(ArchivalResult {
                trades_archived: 0,
                files_created: 0,
                bytes_uploaded: 0,
            });
        }

        info!(
            total_trades = total_count,
            retention_days, "Starting trade archival to S3"
        );

        let mut total_archived: u64 = 0;
        let mut files_created: u64 = 0;
        let mut bytes_uploaded: u64 = 0;
        let mut offset: i64 = 0;
        let batch_size = self.config.batch_size;

        // Process in batches
        loop {
            let trades = self
                .retention_queries
                .fetch_old_trades(retention_days, batch_size, offset)
                .await?;

            if trades.is_empty() {
                break;
            }

            let batch_count = trades.len() as u64;
            let batch_num = (offset / batch_size) + 1;

            // Archive this batch
            match self.archive_batch(&trades, batch_num as u64).await {
                Ok(bytes) => {
                    total_archived += batch_count;
                    files_created += 1;
                    bytes_uploaded += bytes;

                    info!(
                        batch = batch_num,
                        trades_in_batch = batch_count,
                        total_archived,
                        bytes,
                        "Archived trade batch to S3"
                    );
                }
                Err(e) => {
                    error!(
                        batch = batch_num,
                        error = %e,
                        "Failed to archive trade batch"
                    );
                    return Err(e);
                }
            }

            offset += batch_size;

            // Safety check: if we've processed more than expected, stop
            if offset > total_count {
                break;
            }
        }

        info!(
            total_archived,
            files_created, bytes_uploaded, "Trade archival completed"
        );

        Ok(ArchivalResult {
            trades_archived: total_archived,
            files_created,
            bytes_uploaded,
        })
    }

    /// Archive a batch of trades to S3
    async fn archive_batch(&self, trades: &[IndexedTrade], batch_num: u64) -> Result<u64> {
        // Convert to serializable format
        let archived_trades: Vec<ArchivedTrade> = trades.iter().map(ArchivedTrade::from).collect();

        // Serialize to JSON
        let json = serde_json::to_string(&archived_trades)?;

        // Compress with gzip
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(json.as_bytes())?;
        let compressed_data = encoder.finish()?;
        let bytes_len = compressed_data.len() as u64;

        // Generate S3 key with date-based partitioning
        let now = Utc::now();
        let key = format!(
            "{}year={}/month={:02}/day={:02}/trades_{}_{}.json.gz",
            self.config.key_prefix,
            now.format("%Y"),
            now.format("%m"),
            now.format("%d"),
            now.timestamp_millis(),
            batch_num
        );

        // Upload to S3
        self.s3_client
            .put_object()
            .bucket(&self.config.bucket_name)
            .key(&key)
            .body(compressed_data.into())
            .content_type("application/gzip")
            .content_encoding("gzip")
            .metadata("trade-count", trades.len().to_string())
            .metadata("archived-at", now.to_rfc3339())
            .send()
            .await
            .map_err(|e| {
                error!(key = %key, error = %e, "Failed to upload to S3");
                anyhow::anyhow!("S3 upload failed: {e}")
            })?;

        info!(key = %key, bytes = bytes_len, "Uploaded archive to S3");

        Ok(bytes_len)
    }
}
