use anyhow::Result;
use axum::{extract::State, http::StatusCode, response::IntoResponse, Json};
use chrono::{DateTime, Utc};
use db::VanityKeypair;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::middleware::AuthenticatedUser;
use crate::state::AppState;

/// Rate limit key prefix for vanity keypair consumption
const VANITY_RATE_LIMIT_KEY: &str = "vanity_keypair_daily";
/// Maximum keypairs per user per day
const VANITY_DAILY_LIMIT: i64 = 10;
/// Rate limit window in seconds (24 hours)
const VANITY_RATE_LIMIT_WINDOW: u64 = 86400;

#[derive(Debug, Serialize, Deserialize, utoipa::ToSchema)]
pub struct VanityKeypairWithSecret {
    pub id: Uuid,
    pub public_key: String,
    pub secret_key: String, // Base58 encoded
    pub status: String,
    pub created_at: DateTime<Utc>,
    pub consumed_at: Option<DateTime<Utc>>,
    pub consumed_by: Option<Uuid>,
}

impl From<VanityKeypair> for VanityKeypairWithSecret {
    fn from(kp: VanityKeypair) -> Self {
        Self {
            id: kp.id,
            public_key: kp.public_key,
            secret_key: bs58::encode(&kp.secret_key).into_string(),
            status: kp.status,
            created_at: kp.created_at,
            consumed_at: kp.consumed_at,
            consumed_by: kp.consumed_by,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, utoipa::ToSchema)]
pub struct VanityKeypairPoolStats {
    pub available_count: i64,
    pub consumed_count: i64,
    pub total_count: i64,
    pub target_pool_size: usize,
    pub refill_threshold: usize,
    pub vanity_suffix: String,
    /// Average time to generate one keypair (in seconds)
    pub avg_generation_time_secs: f64,
    /// Keys scanned per second during the last generation run
    pub keys_per_sec: f64,
}

/// Consume one vanity keypair from the pool
/// This endpoint returns a one-time use keypair with the "STM" prefix
/// The keypair is immediately marked as consumed and will not be returned again
/// Requires authentication and is rate-limited to 10 keypairs per user per day
#[utoipa::path(
    get,
    path = "/api/v1/vanity-keypair/consume",
    tag = "vanity-keypair",
    security(
        ("bearer_auth" = [])
    ),
    responses(
        (status = 200, description = "Vanity keypair consumed successfully", body = VanityKeypairWithSecret),
        (status = 401, description = "Unauthorized - valid JWT required"),
        (status = 404, description = "No available vanity keypairs in pool"),
        (status = 429, description = "Rate limit exceeded - max 10 keypairs per day"),
    )
)]
pub async fn consume_vanity_keypair(
    State(state): State<AppState>,
    authenticated_user: AuthenticatedUser,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let user_id = authenticated_user.user_id;

    // Check per-user daily rate limit
    if let Some(cache_service) = &state.cache_service {
        let rate_limit_result = cache_service
            .rate_limit_store
            .check_and_increment(
                &user_id.to_string(),
                VANITY_RATE_LIMIT_KEY,
                VANITY_DAILY_LIMIT,
                VANITY_RATE_LIMIT_WINDOW,
            )
            .await
            .map_err(|e| {
                tracing::error!(error = %e, "Failed to check vanity keypair rate limit");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Failed to check rate limit".to_string(),
                )
            })?;

        if !rate_limit_result.allowed {
            tracing::warn!(
                user_id = %user_id,
                current_count = rate_limit_result.current_count,
                limit = VANITY_DAILY_LIMIT,
                "Vanity keypair rate limit exceeded"
            );
            return Err((
                StatusCode::TOO_MANY_REQUESTS,
                format!(
                    "Rate limit exceeded. You can consume up to {} vanity keypairs per day. Resets in {} seconds.",
                    VANITY_DAILY_LIMIT,
                    rate_limit_result.reset_at_secs.saturating_sub(chrono::Utc::now().timestamp() as u64)
                ),
            ));
        }

        tracing::debug!(
            user_id = %user_id,
            current_count = rate_limit_result.current_count,
            limit = VANITY_DAILY_LIMIT,
            "Vanity keypair rate limit check passed"
        );
    }

    // Consume one keypair from the pool, associating it with the user
    let keypair = state
        .vanity_keypair_queries
        .consume_one(Some(user_id))
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "Failed to consume vanity keypair");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to consume vanity keypair".to_string(),
            )
        })?;

    match keypair {
        Some(kp) => {
            tracing::info!(
                user_id = %user_id,
                public_key = %kp.public_key,
                "Vanity keypair consumed"
            );

            // Check pool size and trigger refill if below threshold
            tokio::spawn({
                let state = state.clone();
                async move {
                    if let Err(e) = check_and_refill_pool(state).await {
                        tracing::error!(error = %e, "Failed to check/refill pool");
                    }
                }
            });

            // Convert to response struct with base58 encoded secret key
            let response: VanityKeypairWithSecret = kp.into();

            Ok((StatusCode::OK, Json(response)))
        }
        None => {
            tracing::warn!(user_id = %user_id, "No available vanity keypairs in pool");

            // Pool is empty, try to trigger refill
            tokio::spawn({
                let state = state.clone();
                async move {
                    if let Err(e) = check_and_refill_pool(state).await {
                        tracing::error!(error = %e, "Failed to trigger refill for empty pool");
                    }
                }
            });

            Err((
                StatusCode::NOT_FOUND,
                "No available vanity keypairs in pool".to_string(),
            ))
        }
    }
}

/// Check pool size and trigger refill if below threshold
/// Runs generation directly in background task (no job queue overhead)
pub(crate) async fn check_and_refill_pool(state: AppState) -> anyhow::Result<()> {
    tracing::info!("Checking and refilling vanity keypair pool");
    let pool_manager = match &state.vanity_keypair_pool {
        Some(pm) => pm.clone(),
        None => {
            tracing::warn!("Vanity keypair pool manager not available");
            return Ok(());
        }
    };

    // Get current pool size
    let available_count = state.vanity_keypair_queries.count_available().await?;

    // Check if refill is needed
    if !pool_manager.needs_refill(available_count).await {
        tracing::debug!(
            available_count = available_count,
            threshold = pool_manager.get_config().refill_threshold,
            "Pool size OK, no refill needed"
        );
        return Ok(());
    }

    // Skip if already generating
    if pool_manager.is_generating().await {
        tracing::debug!("Vanity keypair generation already in progress");
        return Ok(());
    }

    let refill_amount = pool_manager.calculate_refill_amount(available_count).await;
    if refill_amount == 0 {
        return Ok(());
    }

    tracing::info!(
        available_count = available_count,
        threshold = pool_manager.get_config().refill_threshold,
        refill_amount = refill_amount,
        "Pool below threshold, starting background refill"
    );

    // Run generation directly in background (no job queue)
    let queries = state.vanity_keypair_queries.clone();
    tokio::spawn(async move {
        let start_time = std::time::Instant::now();

        match pool_manager
            .generate_with_consumer(refill_amount, |keypairs| {
                let queries = queries.clone();
                async move {
                    if let Err(e) = queries.insert_batch(keypairs).await {
                        tracing::error!(error = %e, "Failed to insert vanity keypairs");
                    }
                    Ok(())
                }
            })
            .await
        {
            Ok(generated) => {
                let duration = start_time.elapsed();
                let avg_per_key = if generated > 0 {
                    duration.as_secs_f64() / generated as f64
                } else {
                    0.0
                };

                tracing::info!(
                    generated = generated,
                    duration_secs = format!("{:.2}", duration.as_secs_f64()),
                    avg_secs_per_key = format!("{:.2}", avg_per_key),
                    "Vanity keypair refill completed"
                );

                // Update stats
                if let Ok(new_count) = queries.count_available().await {
                    pool_manager
                        .update_stats(new_count, 0, Some(duration.as_secs_f64()))
                        .await;
                }
            }
            Err(e) => {
                tracing::error!(error = %e, "Vanity keypair refill failed");
            }
        }
    });

    Ok(())
}

/// Get vanity keypair pool statistics
/// Returns information about the current state of the vanity keypair pool
/// Requires authentication
#[utoipa::path(
    get,
    path = "/api/v1/vanity-keypair/stats",
    tag = "vanity-keypair",
    security(
        ("bearer_auth" = [])
    ),
    responses(
        (status = 200, description = "Pool statistics retrieved successfully", body = VanityKeypairPoolStats),
        (status = 401, description = "Unauthorized - valid JWT required"),
    )
)]
pub async fn get_vanity_keypair_pool_stats(
    State(state): State<AppState>,
    _authenticated_user: AuthenticatedUser,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    // Get database stats
    let db_stats = state
        .vanity_keypair_queries
        .get_stats()
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "Failed to get vanity keypair pool stats");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to get pool stats".to_string(),
            )
        })?;

    // Get pool configuration and stats
    let pool_manager = state.vanity_keypair_pool.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "Vanity keypair pool not initialized".to_string(),
        )
    })?;

    let pool_config = pool_manager.get_config();
    let pool_stats = pool_manager.get_stats().await;

    Ok((
        StatusCode::OK,
        Json(VanityKeypairPoolStats {
            available_count: db_stats.available_count,
            consumed_count: db_stats.consumed_count,
            total_count: db_stats.total_count,
            target_pool_size: pool_config.target_pool_size,
            refill_threshold: pool_config.refill_threshold,
            vanity_suffix: pool_config.vanity_suffix.clone(),
            avg_generation_time_secs: pool_stats.average_generation_duration_secs(),
            keys_per_sec: pool_stats.last_keys_per_sec,
        }),
    ))
}

/// Get a preview of available vanity keypairs (public keys only, no secrets)
/// This is useful for debugging and monitoring
/// Requires authentication
#[utoipa::path(
    get,
    path = "/api/v1/vanity-keypair/preview",
    tag = "vanity-keypair",
    security(
        ("bearer_auth" = [])
    ),
    params(
        ("limit" = Option<i64>, Query, description = "Number of keypairs to preview (default: 10, max: 100)")
    ),
    responses(
        (status = 200, description = "Preview retrieved successfully"),
        (status = 401, description = "Unauthorized - valid JWT required"),
    )
)]
pub async fn preview_available_keypairs(
    State(state): State<AppState>,
    _authenticated_user: AuthenticatedUser,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let limit = 10_i64; // Default limit, you can make this a query parameter

    let keypairs = state
        .vanity_keypair_queries
        .list_available(limit)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "Failed to preview vanity keypairs");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to preview keypairs".to_string(),
            )
        })?;

    // Return only public keys and metadata (no secrets!)
    let preview: Vec<_> = keypairs
        .into_iter()
        .map(|kp| {
            serde_json::json!({
                "public_key": kp.public_key,
                "created_at": kp.created_at,
            })
        })
        .collect();

    Ok((StatusCode::OK, Json(preview)))
}
