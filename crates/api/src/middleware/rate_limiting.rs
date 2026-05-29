use anyhow::Result;
use axum::{
    extract::{Request, State},
    http::{HeaderMap, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
};
use cache::DistributedCacheService;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::str::FromStr;
use std::sync::OnceLock;
use uuid::Uuid;

use crate::metrics::trading_protection_metrics;
use crate::middleware::client_ip::extract_client_ip;
use shared::AppError;
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RateLimitConfig {
    pub global_requests_per_minute: i64,
    pub authenticated_requests_per_minute: i64,
    pub unauthenticated_requests_per_minute: i64,
    pub websocket_connections_per_minute: i64,
    pub api_calls_per_second: i64,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            global_requests_per_minute: 100,
            authenticated_requests_per_minute: 200,
            unauthenticated_requests_per_minute: 50,
            websocket_connections_per_minute: 20,
            api_calls_per_second: 10,
        }
    }
}

#[derive(Clone)]
pub struct RateLimitingService {
    cache_service: DistributedCacheService,
    config: RateLimitConfig,
    endpoint_specific_limits: HashMap<String, EndpointLimit>,
}

#[derive(Clone, Debug)]
struct EndpointLimit {
    limit: i64,
    window_seconds: u64,
    authenticated_multiplier: f64,
}

impl RateLimitingService {
    pub fn new(cache_service: DistributedCacheService, config: RateLimitConfig) -> Self {
        let mut endpoint_specific_limits = HashMap::new();

        // Define endpoint-specific rate limits
        // WebSocket endpoints
        endpoint_specific_limits.insert(
            "/ws/".to_string(),
            EndpointLimit {
                limit: config.websocket_connections_per_minute,
                window_seconds: 60,
                authenticated_multiplier: 2.0,
            },
        );

        // Chart endpoints - moderate limits for data retrieval
        // GET /api/v1/chart/history - OHLC candle data
        endpoint_specific_limits.insert(
            "GET:/api/v1/chart/history".to_string(),
            EndpointLimit {
                limit: 30, // 30 requests per minute for anonymous
                window_seconds: 60,
                authenticated_multiplier: 3.0, // 90 for authenticated
            },
        );
        endpoint_specific_limits.insert(
            "GET:/api/v2/chart/history".to_string(),
            EndpointLimit {
                limit: 30,
                window_seconds: 60,
                authenticated_multiplier: 3.0,
            },
        );

        // v2 trading endpoints
        endpoint_specific_limits.insert(
            "POST:/api/v2/trade/swap".to_string(),
            EndpointLimit {
                limit: 10,
                window_seconds: 60,
                authenticated_multiplier: 1.0,
            },
        );
        endpoint_specific_limits.insert(
            "POST:/api/v2/trade/quote".to_string(),
            EndpointLimit {
                limit: 60,
                window_seconds: 60,
                authenticated_multiplier: 2.0,
            },
        );
        endpoint_specific_limits.insert(
            "GET:/api/v2/trade/{order_id}/status".to_string(),
            EndpointLimit {
                limit: 90,
                window_seconds: 60,
                authenticated_multiplier: 1.0,
            },
        );

        // Search endpoint - more restrictive to prevent abuse
        endpoint_specific_limits.insert(
            "GET:/api/v1/browse/search".to_string(),
            EndpointLimit {
                limit: 30, // 30 requests per minute for unauthenticated
                window_seconds: 60,
                authenticated_multiplier: 2.0, // 60 requests per minute for authenticated
            },
        );

        Self {
            cache_service,
            config,
            endpoint_specific_limits,
        }
    }

    // Check rate limit for a specific request
    pub async fn check_rate_limit(
        &self,
        identifier: &RateLimitIdentifier,
        endpoint: &str,
        method: &str,
    ) -> Result<RateLimitResult> {
        let (limit, window_seconds) = self.get_limit_for_request(identifier, endpoint, method);
        let endpoint_key = format!("{method}:{endpoint}");
        let identifier_str = identifier.as_key();
        let result = self
            .cache_service
            .rate_limit_store
            .check_and_increment(&identifier_str, &endpoint_key, limit, window_seconds)
            .await?;

        let reset_time =
            chrono::DateTime::<chrono::Utc>::from_timestamp(result.reset_at_secs as i64, 0)
                .unwrap_or_else(chrono::Utc::now);

        if result.allowed {
            Ok(RateLimitResult::Allowed {
                remaining: limit.saturating_sub(result.current_count),
                reset_time,
            })
        } else {
            let retry_after = result
                .reset_at_secs
                .saturating_sub(chrono::Utc::now().timestamp().max(0) as u64)
                .max(1);
            Ok(RateLimitResult::RateLimited { retry_after, limit })
        }
    }

    fn build_rate_limit_key(
        &self,
        identifier: &RateLimitIdentifier,
        endpoint: &str,
        method: &str,
    ) -> String {
        match identifier {
            RateLimitIdentifier::UserId(user_id) => {
                format!("rate_limit:user:{user_id}:{method}:{endpoint}")
            }
            RateLimitIdentifier::IpAddress(ip) => {
                format!("rate_limit:ip:{ip}:{method}:{endpoint}")
            }
            RateLimitIdentifier::ApiKey(key_id) => {
                format!("rate_limit:api_key:{key_id}:{method}:{endpoint}")
            }
        }
    }

    fn get_limit_for_request(
        &self,
        identifier: &RateLimitIdentifier,
        endpoint: &str,
        method: &str,
    ) -> (i64, u64) {
        // Check for method-specific pattern first (e.g., "GET:/api/streams")
        let method_specific_key = format!("{method}:{endpoint}");
        if let Some(endpoint_limit) = self.endpoint_specific_limits.get(&method_specific_key) {
            let multiplier = match identifier {
                RateLimitIdentifier::UserId(_) => endpoint_limit.authenticated_multiplier,
                _ => 1.0,
            };

            return (
                (endpoint_limit.limit as f64 * multiplier) as i64,
                endpoint_limit.window_seconds,
            );
        }

        // Check for endpoint-specific limits with prefix matching
        for (pattern, endpoint_limit) in &self.endpoint_specific_limits {
            if endpoint.starts_with(pattern)
                || pattern.ends_with('/') && endpoint.starts_with(pattern.trim_end_matches('/'))
            {
                let multiplier = match identifier {
                    RateLimitIdentifier::UserId(_) => endpoint_limit.authenticated_multiplier,
                    _ => 1.0,
                };

                return (
                    (endpoint_limit.limit as f64 * multiplier) as i64,
                    endpoint_limit.window_seconds,
                );
            }
        }

        // Default limits based on authentication status
        match identifier {
            RateLimitIdentifier::UserId(_) => (self.config.authenticated_requests_per_minute, 60),
            _ => (self.config.unauthenticated_requests_per_minute, 60),
        }
    }

    // Increment counter for successful requests
    pub async fn record_request(
        &self,
        identifier: &RateLimitIdentifier,
        endpoint: &str,
        method: &str,
    ) -> Result<()> {
        let _key = self.build_rate_limit_key(identifier, endpoint, method);

        // This is handled by the check_rate_limit function
        // but we can add additional logging/metrics here
        tracing::debug!(
            identifier = ?identifier,
            endpoint = endpoint,
            method = method,
            "Recorded API request for rate limiting"
        );

        Ok(())
    }

    // Get current rate limit status for debugging/monitoring
    #[allow(dead_code)]
    pub async fn get_rate_limit_status(
        &self,
        identifier: &RateLimitIdentifier,
        endpoint: &str,
        method: &str,
    ) -> Result<RateLimitStatus> {
        let (limit, window_seconds) = self.get_limit_for_request(identifier, endpoint, method);

        let endpoint_key = format!("{method}:{endpoint}");
        let identifier_str = identifier.as_key();

        let current_count = match self
            .cache_service
            .rate_limit_store
            .check_status(&identifier_str, &endpoint_key, limit, window_seconds)
            .await
        {
            Ok(status) => status.current_count,
            _ => 0,
        };

        Ok(RateLimitStatus {
            limit,
            used: current_count,
            remaining: limit.saturating_sub(current_count),
            reset_time: chrono::Utc::now() + chrono::Duration::seconds(window_seconds as i64),
            window_seconds,
        })
    }
}

#[derive(Debug, Clone)]
pub enum RateLimitIdentifier {
    UserId(Uuid),
    IpAddress(IpAddr),
    ApiKey(String),
}

impl RateLimitIdentifier {
    /// Convert identifier into a stable string key for rate limiting storage.
    pub fn as_key(&self) -> String {
        match self {
            RateLimitIdentifier::UserId(id) => id.to_string(),
            RateLimitIdentifier::IpAddress(ip) => ip.to_string(),
            RateLimitIdentifier::ApiKey(key_id) => key_id.clone(),
        }
    }

    #[allow(dead_code)]
    pub fn user_id(&self) -> Option<Uuid> {
        match self {
            RateLimitIdentifier::UserId(id) => Some(*id),
            _ => None,
        }
    }
}

#[allow(dead_code)]
#[derive(Debug)]
pub enum RateLimitResult {
    Allowed {
        remaining: i64,
        reset_time: chrono::DateTime<chrono::Utc>,
    },
    RateLimited {
        retry_after: u64,
        limit: i64,
    },
}

#[derive(Debug, Serialize)]
pub struct RateLimitStatus {
    pub limit: i64,
    pub used: i64,
    pub remaining: i64,
    pub reset_time: chrono::DateTime<chrono::Utc>,
    pub window_seconds: u64,
}

// Middleware function for rate limiting
pub async fn rate_limiting_middleware(
    State(rate_limiter): State<RateLimitingService>,
    headers: HeaderMap,
    request: Request,
    next: Next,
) -> Result<Response, Response> {
    let method = request.method().to_string();
    let path = request.uri().path().to_string();

    // Operational health endpoints are probed continuously by the ALB and internal monitors.
    // Keep them out of Redis-backed client rate limiting to avoid burning memory on liveness traffic.
    //
    // Also skip arbitrary non-API paths entirely. This backend sits on api.stream.fun, and random
    // scanner traffic for WordPress/sitecore/.env paths should never burn Redis memory just to
    // return a 404 on routes outside the supported API surface.
    if !should_apply_rate_limit(&method, &path) {
        return Ok(next.run(request).await);
    }

    // Allowlist third-party webhooks: they may retry aggressively and must not be blocked
    // by client-oriented rate limits.
    //
    // NOTE: Webhooks must still be authenticated via signature verification in the handler.
    if method == "POST"
        && path == "/api/v1/moonpay/webhook"
    {
        return Ok(next.run(request).await);
    }

    // Extract identifier for rate limiting
    let identifier = extract_rate_limit_identifier(&headers, &request);

    // Check rate limit
    match rate_limiter
        .check_rate_limit(&identifier, &path, &method)
        .await
    {
        Ok(RateLimitResult::Allowed {
            remaining,
            reset_time,
        }) => {
            // Record the request
            let _ = rate_limiter
                .record_request(&identifier, &path, &method)
                .await;

            // Add rate limit headers to response
            let mut response = next.run(request).await;
            let headers = response.headers_mut();

            headers.insert(
                "X-RateLimit-Remaining",
                remaining.to_string().parse().unwrap(),
            );
            headers.insert(
                "X-RateLimit-Reset",
                reset_time.timestamp().to_string().parse().unwrap(),
            );

            Ok(response)
        }
        Ok(RateLimitResult::RateLimited { retry_after, limit }) => {
            tracing::warn!(
                identifier = ?identifier,
                path = path,
                method = method,
                limit = limit,
                "Rate limit exceeded"
            );

            let error_response = json!({
                "error": "Rate limit exceeded",
                "message": format!("Too many requests. Limit: {} requests per window", limit),
                "retry_after": retry_after,
                "error_code": "RATE_LIMIT_EXCEEDED"
            });

            Err((
                StatusCode::TOO_MANY_REQUESTS,
                [
                    ("Retry-After", retry_after.to_string()),
                    ("X-RateLimit-Limit", limit.to_string()),
                    ("Content-Type", "application/json".to_string()),
                ],
                error_response.to_string(),
            )
                .into_response())
        }
        Err(e) => {
            if is_trade_write_endpoint(&method, &path) {
                tracing::error!(
                    error = %e,
                    identifier = ?identifier,
                    "Rate limiting service error on trade write"
                );
                trading_protection_metrics().increment_write_fail_closed();
                return Err(AppError::TradingProtectionUnavailable(
                    "Rate limiting protection unavailable for trade writes".to_string(),
                )
                .into_response());
            }

            if is_redis_maxmemory_oom(&e) {
                tracing::warn!(
                    error = %e,
                    identifier = ?identifier,
                    path = path,
                    method = method,
                    "Redis maxmemory reached while checking rate limit; failing open on non-trade request"
                );
            } else {
                tracing::error!(
                    error = %e,
                    identifier = ?identifier,
                    path = path,
                    method = method,
                    "Rate limiting service error"
                );
            }

            // Keep read paths fail-open to avoid cascading outages on non-mutating requests.
            Ok(next.run(request).await)
        }
    }
}

fn is_trade_write_endpoint(method: &str, path: &str) -> bool {
    method == "POST" && matches!(path, "/api/v2/trade/swap")
}

fn should_apply_rate_limit(method: &str, path: &str) -> bool {
    if method == "GET"
        && matches!(
            path,
            "/health" | "/api/health/metrics" | "/api/health/redis"
        )
    {
        return false;
    }

    path.starts_with("/api/")
        || path == "/ws/v1"
        || path == "/ws/trader/v1"
        || path.starts_with("/ws/")
}

fn is_redis_maxmemory_oom(error: &anyhow::Error) -> bool {
    let message = error.to_string().to_lowercase();
    message.contains("oom") && message.contains("maxmemory")
}

fn extract_rate_limit_identifier(headers: &HeaderMap, request: &Request) -> RateLimitIdentifier {
    // Prefer JWT user id from Authorization header (no DB call).
    if let Some(auth_header) = headers.get(axum::http::header::AUTHORIZATION) {
        if let Ok(auth_str) = auth_header.to_str() {
            if let Some(token) = auth_str.strip_prefix("Bearer ").map(str::trim) {
                if let Ok(user_id_str) = user::validate_jwt_token(token) {
                    if let Ok(user_id) = Uuid::from_str(&user_id_str) {
                        return RateLimitIdentifier::UserId(user_id);
                    }
                }
            }
        }
    }

    // Try API key authentication (only for allowlisted keys)
    if let Some(api_key) = headers.get("X-API-Key") {
        if let Ok(key_str) = api_key.to_str() {
            if is_rate_limit_api_key_allowed(key_str) {
                return RateLimitIdentifier::ApiKey(key_str.to_string());
            }
        }
    }

    // Fall back to IP address
    if let Some(ip) = extract_client_ip(headers, request) {
        return RateLimitIdentifier::IpAddress(ip);
    }

    // Ultimate fallback to a default IP (this shouldn't happen in production)
    RateLimitIdentifier::IpAddress(IpAddr::from_str("127.0.0.1").unwrap())
}

fn is_rate_limit_api_key_allowed(key: &str) -> bool {
    let allowlist = rate_limit_api_key_allowlist();
    !allowlist.is_empty() && allowlist.contains(key)
}

fn rate_limit_api_key_allowlist() -> &'static HashSet<String> {
    static ALLOWLIST: OnceLock<HashSet<String>> = OnceLock::new();
    ALLOWLIST.get_or_init(|| {
        std::env::var("RATE_LIMIT_API_KEYS")
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
            .collect()
    })
}

// Specialized rate limiting for different operations
#[allow(dead_code)]
pub struct OperationRateLimiter {
    service: RateLimitingService,
}

#[allow(dead_code)]
impl OperationRateLimiter {
    pub fn new(service: RateLimitingService) -> Self {
        Self { service }
    }

    // Rate limit WebSocket connections
    pub async fn check_websocket_connection_limit(
        &self,
        identifier: RateLimitIdentifier,
    ) -> Result<bool> {
        match self
            .service
            .check_rate_limit(&identifier, "/ws/", "CONNECT")
            .await?
        {
            RateLimitResult::Allowed { .. } => Ok(true),
            RateLimitResult::RateLimited { .. } => Ok(false),
        }
    }

    // Check if user can perform bulk operations
    pub async fn check_bulk_operation_limit(&self, user_id: Uuid, operation: &str) -> Result<bool> {
        let identifier = RateLimitIdentifier::UserId(user_id);
        let endpoint = format!("/api/bulk/{operation}");
        match self
            .service
            .check_rate_limit(&identifier, &endpoint, "POST")
            .await?
        {
            RateLimitResult::Allowed { .. } => Ok(true),
            RateLimitResult::RateLimited { .. } => Ok(false),
        }
    }
}
