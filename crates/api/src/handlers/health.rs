use axum::{extract::State, http::StatusCode, response::Json};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::state::AppState;
use shared::{CorrelationId, Result};

#[utoipa::path(
    get,
    path = "/health",
    responses(
        (status = 200, description = "Health check response", body = Value),
        (status = 503, description = "Health check failed", body = Value)
    ),
    tag = "Health"
)]
pub async fn health_check(
    State(state): State<AppState>,
    correlation_id: Option<axum::Extension<CorrelationId>>,
) -> Result<(StatusCode, Json<Value>)> {
    let correlation_id = correlation_id
        .map(|ext| ext.0.inner())
        .unwrap_or_else(uuid::Uuid::new_v4);

    tracing::info!(
        correlation_id = %correlation_id,
        "Health check requested"
    );

    let db_ok = match state.user_queries.health_check().await {
        Ok(_) => {
            tracing::debug!(
                correlation_id = %correlation_id,
                "Database health check passed"
            );
            true
        }
        Err(e) => {
            tracing::error!(
                correlation_id = %correlation_id,
                error = %e,
                "Database health check failed"
            );
            false
        }
    };

    let redis_health = if let Some(cache_service) = &state.cache_service {
        match cache_service.health_check().await {
            Ok(healthy) => healthy,
            Err(error) => {
                tracing::error!(
                    correlation_id = %correlation_id,
                    error = %error,
                    "Redis cache service health check failed"
                );
                false
            }
        }
    } else if let Some(manager) = &state.redis_manager {
        match manager.update_health().await {
            Ok(()) => true,
            Err(error) => {
                tracing::error!(
                    correlation_id = %correlation_id,
                    error = %error,
                    "Redis manager health check failed"
                );
                false
            }
        }
    } else {
        false
    };

    let redis_required = state.cache_service.is_some()
        || state.redis_manager.is_some()
        || !state.environment.is_local();
    let overall_ok = db_ok && (!redis_required || redis_health);
    let status_code = if overall_ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };

    Ok((
        status_code,
        Json(json!({
            "status": if overall_ok { "healthy" } else { "unhealthy" },
            "database": if db_ok { "connected" } else { "disconnected" },
            "redis": if redis_health { "connected" } else { "disconnected" },
            "redis_required": redis_required,
            "correlation_id": correlation_id,
            "timestamp": chrono::Utc::now().to_rfc3339()
        })),
    ))
}

#[utoipa::path(
    get,
    path = "/api/health/metrics",
    responses(
        (status = 200, description = "Metrics system health", body = Value),
        (status = 503, description = "Metrics system unhealthy")
    ),
    tag = "Health"
)]
pub async fn metrics_health_check(State(state): State<AppState>) -> Result<Json<Value>> {
    let mut checks = json!({
        "metrics_service": state.job_metrics_service.is_some(),
        "websocket_manager": state.websocket_manager.is_some(),
        "cache_service": state.cache_service.is_some(),
    });

    // Test Redis connection via cache_service health_check (preferred)
    if let Some(cache_service) = &state.cache_service {
        match cache_service.health_check().await {
            Ok(true) => {
                checks["redis_connection"] = json!(true);
            }
            Ok(false) => {
                checks["redis_connection"] = json!(false);
                checks["redis_error"] = json!("PING did not return PONG");
            }
            Err(e) => {
                checks["redis_connection"] = json!(false);
                checks["redis_error"] = json!(e.to_string());
            }
        }
    } else if let Some(ref manager) = state.redis_manager {
        // Fallback to redis_manager if cache_service not available
        match manager.update_health().await {
            Ok(()) => {
                checks["redis_connection"] = json!(true);
            }
            Err(e) => {
                checks["redis_connection"] = json!(false);
                checks["redis_error"] = json!(e.to_string());
            }
        }
    } else {
        checks["redis_connection"] = json!(false);
        checks["redis_error"] = json!("No Redis service configured");
    }

    // For metrics health, we only require cache_service and redis_connection
    // websocket_manager and metrics_service are optional enhancements
    let redis_healthy = checks
        .get("redis_connection")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);

    let cache_available = checks["cache_service"].as_bool().unwrap_or(false);

    if redis_healthy && cache_available {
        Ok(Json(json!({
            "status": "healthy",
            "checks": checks
        })))
    } else {
        Err(shared::AppError::Internal(format!(
            "Metrics system unhealthy: {checks}"
        )))
    }
}

#[derive(Serialize, Deserialize, utoipa::ToSchema)]
pub struct RedisHealthResponse {
    pub status: String,
    pub ping_latency_ms: f64,
    pub pool_available: usize,
    pub pool_max: usize,
    pub last_reconnect: Option<u64>,
    pub error: Option<String>,
}

#[utoipa::path(
    get,
    path = "/api/health/redis",
    responses(
        (status = 200, description = "Redis is healthy", body = RedisHealthResponse),
        (status = 503, description = "Redis is unhealthy", body = RedisHealthResponse)
    ),
    tag = "Health"
)]
pub async fn redis_health(
    State(state): State<AppState>,
) -> Result<(StatusCode, Json<RedisHealthResponse>)> {
    if let Some(ref manager) = state.redis_manager {
        // UNIFIED MODE: Refresh health metrics
        if let Err(e) = manager.update_health().await {
            tracing::error!("Redis health check failed: {}", e);
            return Ok((
                StatusCode::SERVICE_UNAVAILABLE,
                Json(RedisHealthResponse {
                    status: "unhealthy".to_string(),
                    ping_latency_ms: 0.0,
                    pool_available: 0,
                    pool_max: 0,
                    last_reconnect: None,
                    error: Some(format!("Failed to ping Redis: {e}")),
                }),
            ));
        }

        let snapshot = manager.health_snapshot().await;
        Ok((
            StatusCode::OK,
            Json(RedisHealthResponse {
                status: "healthy".to_string(),
                ping_latency_ms: snapshot.ping_latency_ms,
                pool_available: snapshot.pool_available,
                pool_max: snapshot.pool_max_size,
                last_reconnect: snapshot.last_reconnect.map(|i| i.elapsed().as_secs()),
                error: None,
            }),
        ))
    } else {
        // LEGACY MODE: Check cache_service via health_check method
        if let Some(ref cache) = state.cache_service {
            let start = std::time::Instant::now();

            // Use the health_check method which internally pings Redis
            match cache.health_check().await {
                Ok(true) => {
                    let latency = start.elapsed().as_millis() as f64;
                    Ok((
                        StatusCode::OK,
                        Json(RedisHealthResponse {
                            status: "healthy (legacy)".to_string(),
                            ping_latency_ms: latency,
                            pool_available: 0,
                            pool_max: 0,
                            last_reconnect: None,
                            error: None,
                        }),
                    ))
                }
                Ok(false) => Ok((
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(RedisHealthResponse {
                        status: "unhealthy (legacy)".to_string(),
                        ping_latency_ms: 0.0,
                        pool_available: 0,
                        pool_max: 0,
                        last_reconnect: None,
                        error: Some("PING did not return PONG".to_string()),
                    }),
                )),
                Err(e) => Ok((
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(RedisHealthResponse {
                        status: "unhealthy (legacy)".to_string(),
                        ping_latency_ms: 0.0,
                        pool_available: 0,
                        pool_max: 0,
                        last_reconnect: None,
                        error: Some(format!("Health check failed: {e}")),
                    }),
                )),
            }
        } else {
            // No Redis configured at all
            Ok((
                StatusCode::SERVICE_UNAVAILABLE,
                Json(RedisHealthResponse {
                    status: "unavailable".to_string(),
                    ping_latency_ms: 0.0,
                    pool_available: 0,
                    pool_max: 0,
                    last_reconnect: None,
                    error: Some(
                        "Redis not configured (REDIS_UNIFIED=0 and no cache_service)".to_string(),
                    ),
                }),
            ))
        }
    }
}
