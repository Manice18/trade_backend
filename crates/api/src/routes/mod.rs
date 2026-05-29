//! API routing module
//!
//! This module defines the complete routing structure for the trade-backend API.
//! Routes are organized by version (v1, v2, etc.) with shared infrastructure
//! like health checks, metrics, and WebSockets at the root level.

pub mod v1;
pub mod v2;

use axum::{
    http::{header, Method},
    middleware,
    routing::get,
    Router,
};
use tower_http::{cors::CorsLayer, trace::TraceLayer};
use utoipa::OpenApi;
use utoipa_swagger_ui::SwaggerUi;

use crate::config::CorsConfig;
#[cfg(feature = "dev-auth")]
use crate::handlers::DevAuthRequest;
use crate::handlers::{
    chart::{CandleResponse, ChartHistoryResponse, ChartInterval},
    chart_v2::{CandleResponseV2, ChartHistoryResponseV2, ChartIntervalV2},
    distributed_notifications_websocket_handler,
    health_check,
    metrics_handler,
    metrics_health_check,
    redis_health,
    unified_websocket_handler,
    user_profile::{
        AboutToken, ActivitiesSection, AggregatedProfileQuery, AggregatedProfileResponse,
        AssetEntry, AssetsSection, FeaturedTokenSummary, ProfileHeader, ProfileImageUploadQuery,
        ProfileImageUploadResponse, SetFeaturedTokenRequest, TokenHolder, TokenHoldersSection,
        TokenTradingCard, TradeActivity, UpdateAvatarRequest, UpdateCoverImageRequest,
        UpdateNotificationPreferenceRequest,
    },
    wallet::{LogoutResponse, MeResponse, MeUser},
    websocket_docs::{
        OhlcCandleData, WebSocketOhlcSnapshot, WebSocketOhlcUpdate, WebSocketRollingChangeData,
    },
    DeleteUserResponse,
    EmailExistsResponse,
    HoldingPnlResponse,
    PrivyConnectRequest,
    PrivyConnectResponse,
    TransactionHistoryResponse,
    TransactionResponse,
    UserQuery,
    VanityKeypairPoolStats,
    VanityKeypairWithSecret,
};
use crate::services::moonpay::{SignUrlRequest, SignedUrlResponse, TransactionStatus};
use crate::services::user_balance_snapshot::{TokenHoldingResponse, UserBalanceResponse};
use crate::state::AppState;
use shared::{
    correlation_middleware,
    errors::ErrorResponse,
    pin_types::{PinSetupRequest, PinStatusResponse, PinSuccessResponse, PinVerifyRequest},
    response::ResponseMeta,
    types::{User, WalletProvider},
    CorrelationIdExt,
};
use user::AuthResponse;

fn request_uri_for_span<B>(request: &axum::http::Request<B>) -> &str {
    request.uri().path()
}

#[derive(OpenApi)]
#[openapi(
    paths(
        crate::handlers::health_check,
        crate::handlers::metrics_health_check,
        crate::handlers::redis_health,
        crate::handlers::get_token_analytics,
        crate::handlers::get_token_details,
        crate::handlers::get_token_vesting_info,
        crate::handlers::claim_token_vesting,
        crate::handlers::initialize_user_token_account,
        crate::handlers::get_user_token_account_status,
        crate::handlers::get_top_traders,
        crate::handlers::get_trending_tokens,
        crate::handlers::get_new_tokens,
        crate::handlers::get_launchpad_metrics,
        crate::handlers::privy_connect,
        crate::handlers::get_user,
        crate::handlers::update_user_profile,
        // Aggregated profile endpoints
        crate::handlers::get_aggregated_profile,
        crate::handlers::update_notification_preference,
        crate::handlers::set_featured_token,
        crate::handlers::update_avatar,
        crate::handlers::update_cover_image,
        crate::handlers::upload_profile_image,
        crate::handlers::follow_user,
        crate::handlers::unfollow_user,
        crate::handlers::get_following,
        crate::handlers::get_blocked_users,
        crate::handlers::block_user,
        crate::handlers::unblock_user,
        crate::handlers::update_user_status,
        crate::handlers::export_server_wallet,
        crate::handlers::delete_account,
        crate::handlers::check_email_exists,
        crate::handlers::delete_user_by_email,
        crate::handlers::get_trending_tokens_browse,
        crate::handlers::get_browse_tokens,
        crate::handlers::get_hot_hands,
        crate::handlers::get_recommended_creators,
        crate::handlers::browse_search,
        crate::handlers::watchlist_handler,
        crate::handlers::add_watchlist_token,
        crate::handlers::remove_watchlist_token,
        crate::handlers::consume_vanity_keypair,
        crate::handlers::get_vanity_keypair_pool_stats,
        crate::handlers::preview_available_keypairs,
        crate::handlers::list_home_tokens_admin,
        crate::handlers::upsert_home_token_admin,
        crate::handlers::delete_home_token_admin,
        crate::handlers::get_token_policy_admin,
        crate::handlers::update_token_hot_path_admin,
        crate::handlers::dev_login,
        crate::handlers::trading_v2_canonical::post_trade_quote_v2,
        crate::handlers::trading_v2_canonical::swap_handler_v2,
        crate::handlers::trading_v2_canonical::get_trade_status_v2,
        crate::handlers::trading_hot_path::create_hot_trading_session,
        crate::handlers::trading_hot_path::get_hot_trading_session,
        crate::handlers::trading_hot_path::refresh_hot_trading_session,
        crate::handlers::trading_hot_path::revoke_hot_trading_session,
        crate::handlers::get_pin_status,
        crate::handlers::setup_pin,
        crate::handlers::verify_pin,
        crate::handlers::forgot_pin,
        crate::handlers::create_token,
        crate::handlers::upload_metadata,
        // Chart endpoints
        crate::handlers::get_chart_history,
        crate::handlers::get_chart_history_v2,
        // Auth endpoints (session management)
        crate::handlers::get_current_user,
        crate::handlers::logout,
        // WebSocket documentation (informational)
        crate::handlers::unified_websocket_docs,
        crate::handlers::trader_websocket_docs,
        // MoonPay endpoints
        crate::handlers::moonpay::sign_url,
        crate::handlers::moonpay::get_transaction,
        crate::handlers::moonpay::handle_webhook,
        // Gift vault endpoints
        // Wallet holdings PnL
        crate::handlers::get_holding_pnl,
        crate::handlers::get_wallet_portfolio_chart,
        // Token activity
        crate::handlers::get_token_activity,
        // Token holders
        crate::handlers::get_token_holders,
        crate::handlers::get_creator_trading_fees,
        crate::handlers::redeem_trading_fees_for_token,
        // Wallet balance & transactions
        crate::handlers::get_user_balance,
        crate::handlers::get_user_transactions,
        // Notification HTTP APIs
        crate::handlers::get_notifications,
        crate::handlers::mark_notifications_read,
        crate::handlers::get_unread_count,
        crate::handlers::send_direct_push_notification,
        crate::handlers::get_notification_settings,
        crate::handlers::update_notification_settings,
        crate::handlers::register_push_token,
        crate::handlers::unregister_push_token,
        // Assets endpoints
        crate::handlers::list_assets,
    ),
    components(
        schemas(
            // Response wrapper types
            ResponseMeta,
            ErrorResponse,
            // User types
            User,
            UserQuery,
            crate::handlers::BlockedUsersListResponse,
            crate::handlers::BlockedUserItem,
            crate::handlers::BlockUserRequest,
            crate::handlers::UpdateUserStatusRequest,
            crate::handlers::WatchlistTokenRequest,
            crate::handlers::WatchlistActionResponse,
            crate::handlers::DeleteAccountQuery,
            // Auth types
            AuthResponse,
            WalletProvider,
            // Privy auth
            PrivyConnectRequest,
            PrivyConnectResponse,
            // Vanity keypair
            VanityKeypairWithSecret,
            VanityKeypairPoolStats,
            // Dev auth
            DevAuthRequest,
            // Email
            EmailExistsResponse,
            DeleteUserResponse,
            // PIN
            PinSetupRequest,
            PinVerifyRequest,
            PinStatusResponse,
            PinSuccessResponse,
            // Token creation
            token_trading::CreateTokenRequest,
            token_trading::CreateTokenResponse,
            // Token details
            crate::handlers::TokenDetailsResponse,
            crate::handlers::TokenVestingInfoResponse,
            crate::handlers::ClaimVestingRequest,
            crate::handlers::ClaimVestingResponse,
            crate::handlers::InitializeUserTokenAccountResponse,
            crate::handlers::UserTokenAccountStatusResponse,
            crate::handlers::CreatorTokenTradingFeeItem,
            crate::handlers::GetCreatorTradingFeesResponse,
            crate::handlers::RedeemTradingFeesResponse,
            // Token activity
            crate::handlers::TokenActivityItem,
            crate::handlers::TokenActivityResponse,
            // Token holders
            crate::handlers::HolderItem,
            crate::handlers::TokenHoldersResponse,
            // Chart types
            ChartInterval,
            CandleResponse,
            ChartHistoryResponse,
            ChartIntervalV2,
            CandleResponseV2,
            ChartHistoryResponseV2,
            // Auth session types
            MeResponse,
            MeUser,
            LogoutResponse,
            // WebSocket types
            OhlcCandleData,
            WebSocketRollingChangeData,
            WebSocketOhlcSnapshot,
            WebSocketOhlcUpdate,
            shared::types::TradeSessionResponseData,
            // WebSocket gift and leaderboard types
            // Profile types
            AggregatedProfileQuery,
            AggregatedProfileResponse,
            ProfileHeader,
            FeaturedTokenSummary,
            TokenTradingCard,
            AboutToken,
            TokenHolder,
            TokenHoldersSection,
            TradeActivity,
            ActivitiesSection,
            AssetEntry,
            AssetsSection,
            UpdateNotificationPreferenceRequest,
            SetFeaturedTokenRequest,
            UpdateAvatarRequest,
            UpdateCoverImageRequest,
            crate::handlers::NotificationActorUser,
            crate::handlers::NotificationItem,
            crate::handlers::NotificationListResponse,
            crate::handlers::MarkNotificationsReadRequest,
            crate::handlers::UnreadCountResponse,
            crate::handlers::RegisterPushTokenRequest,
            crate::handlers::UnregisterPushTokenRequest,
            crate::handlers::NotificationSettingsResponse,
            crate::handlers::UpdateNotificationSettingsRequest,
            crate::handlers::DirectPushNotificationRequest,
            crate::handlers::DirectPushNotificationResponse,
            ProfileImageUploadQuery,
            ProfileImageUploadResponse,
            // MoonPay types
            SignUrlRequest,
            SignedUrlResponse,
            TransactionStatus,
            // Wallet holdings PnL
            HoldingPnlResponse,
            // Wallet balance & transactions
            TokenHoldingResponse,
            TransactionResponse,
            TransactionHistoryResponse,
            shared::types::WalletPortfolioChartCandle,
            shared::types::WalletPortfolioChartData,
            UserBalanceResponse,
            // Assets
            crate::handlers::AssetFileLink,
            crate::handlers::AssetTypeLinks,
            crate::handlers::ListAssetsData,
            crate::handlers::ListAssetsResponse
        )
    ),
    tags(
        (name = "Health", description = "Health check endpoints"),
        (name = "Authentication", description = "User authentication endpoints"),
        (name = "Users", description = "User management endpoints"),
        (name = "Watchlist", description = "Token watchlist endpoints"),
        (name = "vanity-keypair", description = "Vanity keypair pool management endpoints"),
        (name = "Admin", description = "Admin-only endpoints for trading and browse management"),
        (name = "PIN", description = "Mobile PIN authentication endpoints"),
        (name = "Chart", description = "TradingView-compatible OHLC candlestick data for token charts"),
        (name = "WebSocket", description = "Real-time WebSocket endpoints. These require WebSocket upgrade (not regular HTTP). Connect using ws:// or wss:// protocol."),
        (name = "MoonPay", description = "MoonPay fiat-to-crypto on-ramp integration endpoints"),
        (name = "Wallets", description = "Wallet holdings and PnL endpoints"),
        (name = "Assets", description = "Static asset sync and list endpoints"),
        (name = "Notifications", description = "User notification feed, settings, and push token endpoints")
    ),
    info(
        title = "trade-backend API",
        version = "1.0.0",
        description = "API for trade-backend - A Solana trading platform. All endpoints are available under /api/v1/",
        contact(
            name = "trade-backend",
            email = "support@trade-backend"
        )
    ),
    modifiers(&SecurityAddon)
)]
struct ApiDoc;

struct SecurityAddon;

impl utoipa::Modify for SecurityAddon {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        if let Some(components) = openapi.components.as_mut() {
            components.add_security_scheme(
                "bearer_auth",
                utoipa::openapi::security::SecurityScheme::Http(
                    utoipa::openapi::security::HttpBuilder::new()
                        .scheme(utoipa::openapi::security::HttpAuthScheme::Bearer)
                        .bearer_format("JWT")
                        .description(Some(
                            "Enter your JWT token from /api/v1/auth/dev/login or other auth endpoints",
                        ))
                        .build(),
                ),
            )
        }
    }
}

/// Create the main application router
///
/// This function builds the complete router with:
/// - Health and metrics endpoints (unversioned)
/// - Swagger UI documentation
/// - API v1 routes under /api/v1/*
/// - WebSocket routes under /ws/*
/// - All middleware (CORS, rate limiting, tracing, etc.)
pub fn create_router(app_state: AppState) -> Router {
    let has_rate_limiter = app_state.rate_limiter.is_some();

    let cors_config = CorsConfig::from_env(app_state.environment);
    let cors_layer = build_cors_layer(&cors_config, app_state.environment);

    tracing::info!(
        "CORS configured for {:?} environment with {} allowed origins",
        app_state.environment,
        cors_config.allowed_origins.len()
    );
    for origin in &cors_config.allowed_origins {
        tracing::info!("  Allowed origin: {}", origin);
    }

    let swagger = SwaggerUi::new("/swagger-ui").url("/api-docs/openapi.json", ApiDoc::openapi());

    // Build the router with versioned API routes
    let mut router = Router::new()
        .merge(swagger)
        // Root and health endpoints (unversioned)
        .route("/", get(|| async { "trade-backend API v1.0.0" }))
        .route("/health", get(health_check))
        .route("/metrics", get(metrics_handler))
        // Health sub-endpoints under /api for backwards compatibility during transition
        .route("/api/health/metrics", get(metrics_health_check))
        .route("/api/health/redis", get(redis_health))
        // V1 API routes
        .nest("/api/v1", v1::create_v1_router())
        // V2 API routes
        .nest("/api/v2", v2::create_v2_router())
        // WebSocket routes (unversioned)
        .route(
            "/ws/notifications",
            get(distributed_notifications_websocket_handler),
        )
        // Unified WebSocket endpoint - combines all subscriptions in one connection
        // Supports channels: ohlc:{token}:{interval_ms}, trades:{token}, notifications, wallet.*, user:*
        .route("/ws/v1", get(unified_websocket_handler))
        .route("/ws/trader/v1", get(unified_websocket_handler));

    // Add rate limiting middleware if available
    if has_rate_limiter {
        tracing::info!("Rate limiting middleware enabled");
        let rate_limiter = (*app_state.rate_limiter.clone().unwrap()).clone();
        router = router.layer(axum::middleware::from_fn_with_state(
            rate_limiter,
            crate::middleware::rate_limiting::rate_limiting_middleware,
        ));
    } else {
        tracing::warn!("Rate limiting middleware disabled (Redis not available)");
    }

    // Add client info middleware
    router = router.layer(middleware::from_fn(
        crate::middleware::client_info::client_info_middleware,
    ));

    router
        .layer(cors_layer)
        .layer(middleware::from_fn(correlation_middleware))
        .layer(middleware::from_fn(
            crate::middleware::error_correlation_middleware,
        ))
        .layer(middleware::from_fn(
            crate::middleware::sentry_capture_middleware,
        ))
        .layer(
            TraceLayer::new_for_http()
                .make_span_with(|request: &axum::extract::Request| {
                    let correlation_id = request.correlation_id().inner();
                    tracing::info_span!(
                        "http_request",
                        method = %request.method(),
                        uri = %request_uri_for_span(request),
                        correlation_id = %correlation_id,
                    )
                })
                .on_response(
                    |response: &axum::response::Response,
                     latency: std::time::Duration,
                     _span: &tracing::Span| {
                        tracing::info!(
                            status = %response.status(),
                            latency_ms = latency.as_millis(),
                            "HTTP response completed"
                        );
                    },
                ),
        )
        .with_state(app_state)
}

/// Log all available endpoints for debugging
pub fn log_endpoints() {
    tracing::info!("=== API Endpoints (v1.0.0) ===");
    tracing::info!("");
    tracing::info!("Infrastructure:");
    tracing::info!("  GET    / - API info");
    tracing::info!("  GET    /health - Health check");
    tracing::info!("  GET    /metrics - Prometheus metrics");
    tracing::info!("  GET    /swagger-ui - Swagger UI documentation");
    tracing::info!("  GET    /api-docs/openapi.json - OpenAPI spec");
    tracing::info!("");
    tracing::info!("Authentication (/api/v1/auth):");
    tracing::info!("  POST   /api/v1/auth/connect - Authenticate via Privy access token");
    #[cfg(feature = "dev-auth")]
    tracing::info!("  POST   /api/v1/auth/dev/login - Dev-only login");
    tracing::info!("");
    tracing::info!("Users (/api/v1/users):");
    tracing::info!("  GET    /api/v1/users/:id - Get user profile");
    tracing::info!("  PATCH  /api/v1/users/:id - Update user profile");
    tracing::info!("  GET    /api/v1/users/:id/storage - Get user storage");
    tracing::info!("  POST   /api/v1/users/:id/follow - Follow user");
    tracing::info!("  DELETE /api/v1/users/:id/follow - Unfollow user");
    tracing::info!("  GET    /api/v1/users/:id/following - Get following");
    tracing::info!("  GET    /api/v1/users/:id/blocked - List blocked users");
    tracing::info!("  POST   /api/v1/users/:id/block - Block user");
    tracing::info!("  DELETE /api/v1/users/:id/block/:blocked_user_id - Unblock user");
    tracing::info!("  PATCH  /api/v1/users/:id/status - Update account status (active/disabled)");
    tracing::info!("");
    tracing::info!("Token Analytics (/api/v1/token):");
    tracing::info!("  GET    /api/v1/token/analytics/:token_mint - Token analytics");
    tracing::info!("  GET    /api/v1/token/top-traders - Top traders");
    tracing::info!("  GET    /api/v1/token/trending - Trending tokens");
    tracing::info!("  GET    /api/v1/token/new - New tokens");
    tracing::info!("  POST   /api/v1/token/create - Create token with virtual pool");
    tracing::info!("");
    tracing::info!("Chart Data (/api/v1/chart):");
    tracing::info!("  GET    /api/v1/chart/history - Historical OHLC candles");
    tracing::info!("Chart Data (/api/v2/chart):");
    tracing::info!("  GET    /api/v2/chart/history - Source-aware historical OHLC candles");
    tracing::info!("");
    tracing::info!("Trading (/api/v2/trade):");
    tracing::info!("  POST   /api/v2/trade/quote - Get route-aware trade quote");
    tracing::info!("  POST   /api/v2/trade/swap - Submit canonical trade");
    tracing::info!("  GET    /api/v2/trade/:order_id/status - Get trade status");
    tracing::info!("");
    tracing::info!("PIN Authentication (/api/v1/pin) - Mobile:");
    tracing::info!("  GET    /api/v1/pin/status - Get PIN status");
    tracing::info!("  POST   /api/v1/pin/setup - Set up PIN");
    tracing::info!("  POST   /api/v1/pin/verify - Verify PIN");
    tracing::info!("  POST   /api/v1/pin/forgot - Mark PIN as forgotten");
    tracing::info!("");
    tracing::info!("MoonPay (/api/v1/moonpay):");
    tracing::info!("  POST   /api/v1/moonpay/sign-url - Sign MoonPay widget URL");
    tracing::info!("  GET    /api/v1/moonpay/transaction/:id - Get transaction status");
    tracing::info!("  POST   /api/v1/moonpay/webhook - MoonPay webhook handler");
    tracing::info!("");
    tracing::info!("Other:");
    tracing::info!("  GET    /api/v1/launchpad-metrics - Launchpad metrics");
    tracing::info!("  GET    /api/v1/watchlist - Watchlist operations");
    tracing::info!("  GET    /api/v1/assets - List downloadable static assets");
    tracing::info!("");
    tracing::info!("WebSockets:");
    tracing::info!("  WS     /ws/v1 - Unified WebSocket (multi-channel subscriptions)");
    tracing::info!("  WS     /ws/trader/v1 - Trader WebSocket (backward-compatible unified handler during migration)");
    tracing::info!("           Channels: ohlc:{{token}}:{{interval_ms}}, trades:{{token}}, token:{{mint}}, notifications, wallet.portfolio:{{user_id}}, wallet.ohlc:{{user_id}}:{{window}}");
    tracing::info!("  WS     /ws/notifications - Notifications WebSocket (legacy)");
}

fn build_cors_layer(config: &CorsConfig, environment: shared::types::Environment) -> CorsLayer {
    // Check if wildcard is specified
    let use_wildcard = config.allowed_origins.iter().any(|o| o.trim() == "*");

    let mut cors = if use_wildcard {
        tracing::info!("CORS configured with wildcard - allowing all origins");
        CorsLayer::new().allow_origin(tower_http::cors::Any)
    } else {
        let mut origins = Vec::new();
        for origin in &config.allowed_origins {
            match origin.parse::<axum::http::HeaderValue>() {
                Ok(header_value) => origins.push(header_value),
                Err(e) => {
                    tracing::warn!("Invalid CORS origin '{}': {}", origin, e);
                }
            }
        }
        CorsLayer::new().allow_origin(origins)
    };

    cors = cors
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::DELETE,
            Method::PATCH,
            Method::OPTIONS,
        ])
        .allow_headers([
            header::AUTHORIZATION,
            header::CONTENT_TYPE,
            header::ACCEPT,
            header::ORIGIN,
            // Allow client info headers
            "X-Client-Platform".parse().unwrap(),
            "X-App-Version".parse().unwrap(),
        ])
        .expose_headers([header::CONTENT_TYPE, header::AUTHORIZATION])
        .max_age(std::time::Duration::from_secs(3600));

    // Only allow credentials if NOT using wildcard (CORS spec restriction)
    if config.allow_credentials && !use_wildcard {
        cors = cors.allow_credentials(true);
    }

    if use_wildcard && config.allow_credentials {
        tracing::warn!(
            "Cannot enable credentials with wildcard CORS - credentials disabled for security"
        );
    }

    tracing::info!(
        "CORS layer built for {:?} environment (credentials: {})",
        environment,
        config.allow_credentials && !use_wildcard
    );

    cors
}

#[cfg(test)]
mod tests {
    use super::request_uri_for_span;
    use axum::{body::Body, http::Request};

    #[test]
    fn request_uri_for_span_drops_query_string() {
        let request = Request::builder()
            .uri("/ws/v1?token=sensitive-value")
            .body(Body::empty())
            .unwrap();
        assert_eq!(request_uri_for_span(&request), "/ws/v1");
    }
}
