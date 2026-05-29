use anyhow::{bail, Result};
use std::sync::Arc;
use std::sync::RwLock;

use cache::{CacheClient, DistributedCacheService, RedisManager, TradingCache};
use db::{
    AutoSeedTokenPolicyParams, BlockedUsersQueries, BrowseHomeTokenQueries, BrowseQueries,
    DatabaseConfig, DatabaseManager, DevicePinStore, DistributedUserQueries,
    NotificationQueries, NotificationSettingsQueries, PushDeviceQueries, TokenIndexingQueries,
    TradeIndexingQueries, UserMetricsQueries, VanityKeypairQueries, WatchlistQueries,
};
use privy::PrivyClient;
use shared::types::Environment;
use storage::S3Service;
use trading_stream::TradeSubmitRequestedEvent;
use user::UserService;

use crate::services::external_live_hub::ExternalLiveHub;
use crate::services::notifications_producer::NotificationsProducer;
use crate::services::token_market::{
    build_market_profile, majors_allowlist_from_env, owned_read_majors_allowlist_from_env,
    tracker_backed_external_profile,
};
use crate::services::token_policy_bootstrap::probe_jupiter_route_available;

use crate::config::S3Config;
use crate::middleware::RateLimitingService;
use crate::runtime_config::runtime_config;
use crate::services::prepared_intent_freshness::PreparedIntentFreshnessTracker;
use crate::services::trade_confirmation::{
    build_trade_confirmation_source, TradeConfirmationSource,
};
use crate::services::trade_first_seen::{build_trade_first_seen_source, TradeFirstSeenSource};
use crate::websocket::DistributedWebSocketManager;

#[derive(Clone)]
pub struct AppState {
    pub db_manager: DatabaseManager,
    pub user_service: UserService,
    pub user_queries: DistributedUserQueries,
    pub redis_manager: Option<Arc<RedisManager>>,
    pub cache_client: Option<Arc<CacheClient>>,
    pub cache_service: Option<Arc<DistributedCacheService>>,
    pub rate_limiter: Option<Arc<RateLimitingService>>,
    pub s3_service: Option<Arc<S3Service>>,
    #[allow(dead_code)]
    pub websocket_manager: Option<Arc<DistributedWebSocketManager>>,
    pub token_indexing_queries: TokenIndexingQueries,
    pub trade_indexing_queries: TradeIndexingQueries,
    pub user_metrics_queries: UserMetricsQueries,
    pub watchlist_queries: WatchlistQueries,
    pub browse_home_token_queries: BrowseHomeTokenQueries,
    pub browse_queries: BrowseQueries,
    pub blocked_users_queries: BlockedUsersQueries,
    pub environment: Environment,
    pub job_metrics_service: Option<Arc<crate::metrics::JobMetricsService>>,
    pub alert_manager: Option<Arc<crate::alerting::AlertManager>>,
    pub vanity_keypair_queries: VanityKeypairQueries,
    pub vanity_keypair_pool: Option<Arc<vanity_keypair::VanityKeypairPoolManager>>,
    // Notifications
    pub notification_queries: NotificationQueries,
    pub notification_settings_queries: NotificationSettingsQueries,
    pub push_device_queries: PushDeviceQueries,
    // Notifications Redpanda producer (optional)
    pub notifications_producer: Option<NotificationsProducer>,
    // Trading stream components
    pub trading_cache: Option<Arc<TradingCache>>,
    // PIN authentication (mobile)
    pub device_pin_store: DevicePinStore,
    // Privy authentication client
    pub privy_client: Option<Arc<PrivyClient>>,
    // Trading service for quote and trade execution
    pub trading_service: Option<Arc<token_trading::TradingService>>,
    // Yellowstone-backed STM prepared-intent freshness tracker.
    pub prepared_intent_freshness_tracker: Option<Arc<PreparedIntentFreshnessTracker>>,
    // Shared confirmation source used by submit and confirmation paths.
    pub trade_confirmation_source: Option<Arc<dyn TradeConfirmationSource>>,
    pub trade_first_seen_source: Option<Arc<dyn TradeFirstSeenSource>>,
    // Local in-process fast lane for hot STM submit events.
    pub local_hot_submit_tx:
        Arc<RwLock<Option<tokio::sync::mpsc::Sender<TradeSubmitRequestedEvent>>>>,
    // IRYS client for uploading token metadata to Arweave
    pub irys_client: Option<Arc<crate::services::IrysClient>>,
    // Chart API metrics
    pub chart_metrics: Arc<crate::chart_metrics::ChartMetrics>,
    // MoonPay client for fiat-to-crypto on-ramp
    pub moonpay_client: Option<Arc<crate::services::MoonPayClient>>,
    // In-process external/Jupiter live fanout state.
    pub external_live_hub: Arc<ExternalLiveHub>,
}

async fn reconcile_major_external_token_policies(
    trade_v2_queries: &db::TradeV2Queries,
    majors_allowlist: &std::collections::HashSet<String>,
) -> Result<usize> {
    let mut seeded = 0usize;

    for mint in majors_allowlist {
        if trade_v2_queries.get_token_policy(mint).await?.is_some() {
            continue;
        }

        trade_v2_queries
            .auto_seed_token_policy(major_external_auto_seed_params(mint, majors_allowlist))
            .await?;
        trade_v2_queries
            .enqueue_token_policy_bootstrap_request(mint)
            .await?;
        seeded += 1;
    }

    Ok(seeded)
}

fn major_external_auto_seed_params(
    mint: &str,
    majors_allowlist: &std::collections::HashSet<String>,
) -> AutoSeedTokenPolicyParams {
    let profile = tracker_backed_external_profile(mint, majors_allowlist);

    AutoSeedTokenPolicyParams {
        mint: mint.to_string(),
        symbol: None,
        name: None,
        decimals: None,
        image_url: None,
        provider_flags: serde_json::json!({
            "pump_stm": false,
            "jupiter": true,
        }),
        market_mode: profile.market_mode.clone(),
        launchpad_source: profile.launchpad_source.clone(),
        execution_provider: profile.execution_provider.clone(),
        data_provider: profile.data_provider.clone(),
        execution_tier: profile.execution_tier.clone(),
        data_tier: profile.data_tier.clone(),
        read_provider: profile.read_provider.clone(),
        read_tier: profile.read_tier.clone(),
        primary_pair_id: profile
            .primary_pair_id
            .clone()
            .or_else(|| Some(mint.to_string())),
        home_feed_hot: false,
        manual_hot_override: None,
        manual_override_updated_at: None,
        is_hot: profile.is_hot_compat,
    }
}

impl AppState {
    pub async fn new(database_url: &str) -> Result<Self> {
        let environment = Environment::from_env();
        tracing::info!(
            "Initializing distributed AppState in {} environment...",
            environment
        );

        let db_config = DatabaseConfig::single_db(database_url.to_string());
        let db_manager = DatabaseManager::new(db_config).await?;

        if startup_db_migrations_enabled(environment) {
            tracing::info!("Running database migrations...");
            match sqlx::migrate!("../../migrations")
                .run(&db_manager.write_pool)
                .await
            {
                Ok(_) => tracing::info!("Database migrations completed"),
                Err(e) => {
                    tracing::error!("Migration failed: {}", e);
                    return Err(e.into());
                }
            }
        } else {
            tracing::info!(
                environment = %environment,
                "Skipping startup database migrations; use deploy/scripts/migrate.sh or set API_RUN_DB_MIGRATIONS=true"
            );
        }

        if startup_token_policy_repair_enabled(environment) {
            let token_policy_repair_queries =
                db::TradeV2Queries::new(db_manager.write_pool().clone());
            let majors_allowlist = majors_allowlist_from_env();
            let owned_read_allowlist = owned_read_majors_allowlist_from_env();
            let seeded_external_policies = reconcile_major_external_token_policies(
                &token_policy_repair_queries,
                &majors_allowlist,
            )
            .await?;
            if seeded_external_policies > 0 {
                tracing::info!(
                    seeded_external_policies,
                    "Auto-seeded missing external token policies from majors allowlist"
                );
            }
            let external_policies = token_policy_repair_queries
                .list_external_token_policies()
                .await?;
            let mut repaired_external_policies = 0usize;
            for policy in external_policies {
                let mut profile = build_market_profile(
                    Some(&policy),
                    false,
                    &majors_allowlist,
                    &owned_read_allowlist,
                    &policy.mint,
                );
                let provider_flags = policy.provider_flags.clone();
                let jupiter_flag = provider_flags
                    .get("jupiter")
                    .and_then(|value| value.as_bool())
                    .unwrap_or(false);
                let should_probe_jupiter = policy.market_mode == "external_spl"
                    && (policy.execution_provider == "disabled"
                        || policy.tradability_status != "active"
                        || !jupiter_flag);

                let jupiter_enabled = if should_probe_jupiter {
                    probe_jupiter_route_available(&policy.mint).await
                } else {
                    false
                };

                if jupiter_enabled {
                    profile = tracker_backed_external_profile(&policy.mint, &majors_allowlist);
                }

                let normalized_primary_pair_id = profile
                    .primary_pair_id
                    .clone()
                    .or_else(|| Some(policy.mint.clone()));
                let normalized_is_hot = profile.execution_tier.eq_ignore_ascii_case("hot")
                    || profile.data_tier.eq_ignore_ascii_case("hot");
                let normalized_tradability_status = if jupiter_enabled {
                    "active".to_string()
                } else {
                    policy.tradability_status.clone()
                };
                let normalized_unsupported_reason = if jupiter_enabled {
                    None
                } else {
                    policy.unsupported_reason.clone()
                };
                let normalized_provider_flags = if jupiter_enabled {
                    serde_json::json!({
                        "pump_stm": provider_flags
                            .get("pump_stm")
                            .and_then(|value| value.as_bool())
                            .unwrap_or(false),
                        "jupiter": true,
                    })
                } else {
                    provider_flags.clone()
                };

                let changed = policy.execution_provider != profile.execution_provider
                    || policy.data_provider != profile.data_provider
                    || policy.execution_tier != profile.execution_tier
                    || policy.data_tier != profile.data_tier
                    || policy.read_provider != profile.read_provider
                    || policy.read_tier != profile.read_tier
                    || policy.primary_pair_id != normalized_primary_pair_id
                    || policy.is_hot != normalized_is_hot
                    || policy.tradability_status != normalized_tradability_status
                    || policy.unsupported_reason != normalized_unsupported_reason
                    || policy.provider_flags != normalized_provider_flags;

                if !changed {
                    continue;
                }

                token_policy_repair_queries
                    .upsert_token_policy(db::UpsertTokenPolicyParams {
                        mint: policy.mint.clone(),
                        symbol: policy.symbol.clone(),
                        name: policy.name.clone(),
                        decimals: policy.decimals,
                        image_url: policy.image_url.clone(),
                        tradability_status: normalized_tradability_status,
                        unsupported_reason: normalized_unsupported_reason,
                        risk_flags: policy.risk_flags.clone(),
                        provider_flags: normalized_provider_flags,
                        market_mode: policy.market_mode.clone(),
                        launchpad_source: policy.launchpad_source.clone(),
                        execution_provider: profile.execution_provider.clone(),
                        data_provider: profile.data_provider.clone(),
                        execution_tier: profile.execution_tier.clone(),
                        data_tier: profile.data_tier.clone(),
                        read_provider: profile.read_provider.clone(),
                        read_tier: profile.read_tier.clone(),
                        primary_pair_id: normalized_primary_pair_id,
                        home_feed_hot: policy.home_feed_hot,
                        manual_hot_override: policy.manual_hot_override,
                        manual_override_updated_at: policy.manual_override_updated_at,
                        is_hot: normalized_is_hot,
                        source: policy.source.clone(),
                    })
                    .await?;
                repaired_external_policies += 1;
            }
            if repaired_external_policies > 0 {
                tracing::info!(
                    repaired_external_policies,
                    "Normalized external token policy read routing"
                );
            }
        } else {
            tracing::info!(
                environment = %environment,
                "Skipping startup token policy normalization; use dedicated bootstrap/repair workflow or set API_RUN_TOKEN_POLICY_REPAIR=true"
            );
        }

        tracing::info!("Initializing distributed query services...");
        let user_queries = DistributedUserQueries::new(db_manager.clone());
        let token_indexing_queries = TokenIndexingQueries::new(db_manager.clone());
        let trade_indexing_queries = TradeIndexingQueries::new(db_manager.clone());
        let user_metrics_queries = UserMetricsQueries::new(db_manager.clone());
        let watchlist_queries = WatchlistQueries::new(db_manager.clone());
        let browse_home_token_queries = BrowseHomeTokenQueries::new(db_manager.clone());
        let browse_queries = BrowseQueries::new(db_manager.read_pool().clone());
        let blocked_users_queries = BlockedUsersQueries::new(db_manager.clone());
        let vanity_keypair_queries = VanityKeypairQueries::new(db_manager.write_pool.clone());
        let notification_queries = NotificationQueries::new(db_manager.clone());
        let notification_settings_queries = NotificationSettingsQueries::new(db_manager.clone());
        let push_device_queries = PushDeviceQueries::new(db_manager.clone());
        let device_pin_store = DevicePinStore::new(db_manager.clone());
        let user_service = UserService::new_distributed(user_queries.clone());

        // Initialize notifications producer (optional; logs on failure).
        // This is gated so environments can disable notification event production.
        let notifications_producer = if parse_enabled_env("NOTIFICATIONS_REDPANDA_ENABLED", false) {
            match NotificationsProducer::from_env() {
                Ok(p) => Some(p),
                Err(e) => {
                    tracing::warn!("Failed to initialize notifications Redpanda producer: {e}");
                    None
                }
            }
        } else {
            tracing::info!(
                "Notifications Redpanda producer disabled via NOTIFICATIONS_REDPANDA_ENABLED"
            );
            None
        };

        let redis_manager = Self::init_redis_unified().await;

        let (cache_client, cache_service) = if let Some(ref manager) = redis_manager {
            Self::init_redis_from_manager(manager).await
        } else {
            tracing::warn!("RedisManager initialization failed - running without cache");
            (None, None)
        };

        if !environment.is_local() && cache_service.is_none() {
            tracing::error!(
                environment = %environment,
                "Redis cache service is required in non-local environments"
            );
            bail!("Redis cache service unavailable in non-local environment");
        }

        let rate_limit_enabled = std::env::var("RATE_LIMIT_ENABLED")
            .ok()
            .map(|value| {
                let value = value.trim().to_lowercase();
                !(value == "false" || value == "0" || value == "off")
            })
            .unwrap_or(true);

        let rate_limiter = if !rate_limit_enabled {
            tracing::warn!("Rate limiter disabled via RATE_LIMIT_ENABLED");
            None
        } else if let Some(service) = &cache_service {
            tracing::info!("Initializing rate limiter...");
            let parse_i64 = |key: &str, default: i64| {
                std::env::var(key)
                    .ok()
                    .and_then(|v| v.parse::<i64>().ok())
                    .unwrap_or(default)
            };
            let rate_limit_config = crate::middleware::RateLimitConfig {
                global_requests_per_minute: parse_i64("RATE_LIMIT_REQUESTS_PER_MINUTE", 1000),
                authenticated_requests_per_minute: parse_i64(
                    "RATE_LIMIT_AUTH_REQUESTS_PER_MINUTE",
                    120,
                ),
                unauthenticated_requests_per_minute: parse_i64(
                    "RATE_LIMIT_UNAUTH_REQUESTS_PER_MINUTE",
                    60,
                ),
                websocket_connections_per_minute: parse_i64(
                    "RATE_LIMIT_WEBSOCKET_CONNECTIONS_PER_MINUTE",
                    100,
                ),
                api_calls_per_second: parse_i64("RATE_LIMIT_API_CALLS_PER_SECOND", 50),
            };
            Some(Arc::new(RateLimitingService::new(
                (**service).clone(),
                rate_limit_config,
            )))
        } else {
            tracing::warn!("Rate limiter disabled (Redis not available)");
            None
        };

        let s3_service = Self::init_s3_service().await;

        let websocket_manager = match &cache_service {
            Some(cache_service) => {
                tracing::info!("Initializing distributed WebSocket manager...");
                let manager = Arc::new(DistributedWebSocketManager::new(cache_service.clone()));

                if let Err(e) = manager.start_redis_subscriber().await {
                    tracing::warn!("Failed to start Redis subscriber for WebSockets: {}", e);
                }

                Some(manager)
            }
            None => {
                tracing::warn!("WebSocket manager disabled (cache service unavailable)");
                None
            }
        };

        // Initialize job metrics service
        let job_metrics_service = cache_service.as_ref().map(|cache| {
            tracing::info!("Initializing job metrics service...");
            Arc::new(crate::metrics::JobMetricsService::new(cache.clone()))
        });

        // Initialize alert manager
        let alert_manager = cache_service.as_ref().map(|_| {
            tracing::info!("Initializing alert manager...");
            let slack_client = crate::alerting::SlackClient::from_env();
            if slack_client.is_some() {
                tracing::info!("Slack webhook configured for alerting");
            } else {
                tracing::info!("Slack webhook not configured - alerts will be logged only");
            }
            let thresholds = crate::metrics::AlertThresholds::from_env();
            Arc::new(crate::alerting::AlertManager::new(slack_client, thresholds))
        });

        // Initialize vanity keypair pool manager
        let vanity_keypair_pool = {
            tracing::info!("Initializing vanity keypair pool manager...");

            // Configuration from environment with defaults
            let target_pool_size = std::env::var("VANITY_POOL_TARGET_SIZE")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(1000);

            let refill_threshold = std::env::var("VANITY_POOL_REFILL_THRESHOLD")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(900); // 90% of target - refill when below this

            let vanity_suffix =
                std::env::var("VANITY_SUFFIX").unwrap_or_else(|_| "STM".to_string());

            let case_sensitive = std::env::var("VANITY_CASE_SENSITIVE")
                .map(|v| v.to_lowercase() != "false")
                .unwrap_or(true); // Case-sensitive by default (exact "STM" suffix)

            // Throttling configuration to prevent CPU spikes during generation
            let max_workers = std::env::var("VANITY_GEN_MAX_WORKERS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(1); // Default: single worker to minimize CPU impact

            let generation_delay_ms = std::env::var("VANITY_GEN_DELAY_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(60_000); // Default: 60 seconds (~2hr for 100 keypairs)

            let startup_fast_mode = std::env::var("VANITY_GEN_STARTUP_FAST")
                .map(|v| v.to_lowercase() == "true")
                .unwrap_or(false);

            let startup_max_workers = std::env::var("VANITY_GEN_STARTUP_WORKERS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(2);

            let startup_delay_ms = std::env::var("VANITY_GEN_STARTUP_DELAY_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(10_000); // Default: 10 seconds for startup

            let config = vanity_keypair::PoolConfig {
                target_pool_size,
                refill_threshold,
                vanity_suffix: vanity_suffix.clone(),
                case_sensitive,
                max_workers,
                generation_delay_ms,
                startup_fast_mode,
                startup_max_workers,
                startup_delay_ms,
            };

            tracing::info!(
                target_size = target_pool_size,
                refill_threshold = refill_threshold,
                suffix = %vanity_suffix,
                case_sensitive = case_sensitive,
                max_workers = max_workers,
                delay_ms = generation_delay_ms,
                startup_fast = startup_fast_mode,
                "Vanity keypair pool manager configured with throttling"
            );

            Some(Arc::new(vanity_keypair::VanityKeypairPoolManager::new(
                config,
            )))
        };

        // Initialize trading cache if Redis hot store is enabled
        let redis_hot_store_enabled = std::env::var("TRADING_REDIS_HOT_STORE")
            .map(|v| v == "true")
            .unwrap_or(false);

        let trading_cache = if redis_hot_store_enabled {
            if let Some(ref manager) = redis_manager {
                let handle = manager.handle();
                let redis_url = runtime_config().redis.url.clone();

                // Try to create TradingCache with PubSub dispatcher for efficient WebSocket scaling
                match TradingCache::new_with_dispatcher(handle.clone(), &redis_url).await {
                    Ok(cache) => {
                        tracing::info!(
                            has_dispatcher = cache.has_dispatcher(),
                            "TradingCache initialized for Redis hot store"
                        );
                        Some(Arc::new(cache))
                    }
                    Err(e) => {
                        // Fall back to basic TradingCache without dispatcher
                        tracing::warn!(
                            error = %e,
                            "Failed to create TradingCache with dispatcher, falling back to basic"
                        );
                        Some(Arc::new(TradingCache::new(handle)))
                    }
                }
            } else {
                tracing::warn!(
                    "TRADING_REDIS_HOT_STORE=true but RedisManager unavailable - trading cache disabled"
                );
                None
            }
        } else {
            tracing::info!("Trading Redis hot store disabled (TRADING_REDIS_HOT_STORE=false)");
            None
        };

        // Initialize Privy client for delegated wallet authentication
        let privy_client = Self::init_privy_client().await;

        // Initialize trading service
        let trading_service =
            Self::init_trading_service(db_manager.clone(), cache_client.clone()).await;
        let prepared_intent_freshness_tracker = if prepared_intent_freshness_enabled(environment) {
            trading_service.as_ref().and_then(|_| {
                PreparedIntentFreshnessTracker::from_env()
                    .map(Arc::new)
                    .map_err(|error| {
                        tracing::warn!(
                            error = %error,
                            "Failed to initialize prepared-intent Yellowstone freshness tracker"
                        );
                        error
                    })
                    .ok()
            })
        } else {
            tracing::info!(
                "Prepared-intent freshness tracker disabled (TRADING_PREPARED_INTENT_FRESHNESS_ENABLED=false)"
            );
            None
        };
        let trade_confirmation_source = trading_service
            .as_ref()
            .map(|service| build_trade_confirmation_source(service.clone()));
        let trade_first_seen_source = trading_service
            .as_ref()
            .and_then(|_| build_trade_first_seen_source());

        // Initialize IRYS client for token metadata uploads to Arweave
        let irys_client = Self::init_irys_client();

        // Initialize MoonPay client for fiat-to-crypto on-ramp
        let moonpay_client = Self::init_moonpay_client();

        tracing::info!("Distributed AppState initialized successfully");

        Ok(AppState {
            db_manager,
            user_service,
            user_queries,
            token_indexing_queries,
            trade_indexing_queries,
            user_metrics_queries,
            watchlist_queries,
            browse_home_token_queries,
            browse_queries,
            blocked_users_queries,
            redis_manager,
            cache_client,
            cache_service,
            rate_limiter,
            s3_service,
            websocket_manager,
            environment,
            job_metrics_service,
            alert_manager,
            vanity_keypair_queries,
            vanity_keypair_pool,
            notification_queries,
            notification_settings_queries,
            push_device_queries,
            notifications_producer,
            trading_cache,
            device_pin_store,
            privy_client,
            trading_service,
            prepared_intent_freshness_tracker,
            trade_confirmation_source,
            trade_first_seen_source,
            local_hot_submit_tx: Arc::new(RwLock::new(None)),
            irys_client,
            chart_metrics: Arc::new(crate::chart_metrics::ChartMetrics::new()),
            moonpay_client,
            external_live_hub: Arc::new(ExternalLiveHub::new()),
        })
    }

    async fn init_privy_client() -> Option<Arc<PrivyClient>> {
        match PrivyClient::from_env() {
            Ok(client) => {
                tracing::info!(
                    app_id = %client.app_id(),
                    "Privy client initialized successfully"
                );
                Some(Arc::new(client))
            }
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "Privy client not available - Privy authentication will be disabled"
                );
                None
            }
        }
    }

    fn init_irys_client() -> Option<Arc<crate::services::IrysClient>> {
        match crate::services::IrysClient::from_env() {
            Ok(client) => {
                tracing::info!(
                    address = %client.address(),
                    network = ?client.network(),
                    "IRYS client initialized successfully"
                );
                Some(Arc::new(client))
            }
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "IRYS client not available - token metadata uploads disabled"
                );
                None
            }
        }
    }

    fn init_moonpay_client() -> Option<Arc<crate::services::MoonPayClient>> {
        match crate::services::MoonPayClient::from_env() {
            Ok(client) => {
                tracing::info!(
                    environment = %client.environment(),
                    "MoonPay client initialized"
                );
                Some(Arc::new(client))
            }
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "MoonPay client not available - fiat on-ramp disabled"
                );
                None
            }
        }
    }

    async fn init_trading_service(
        db_manager: DatabaseManager,
        cache_client: Option<Arc<CacheClient>>,
    ) -> Option<Arc<token_trading::TradingService>> {
        tracing::info!("Initializing trading service...");

        let broker_enabled = std::env::var("TRADING_REDPANDA_ENABLED")
            .map(|value| {
                matches!(
                    value.to_ascii_lowercase().as_str(),
                    "1" | "true" | "yes" | "on"
                )
            })
            .unwrap_or(false)
            || std::env::var("TRADING_ASYNC_SUBMIT_ENABLED")
                .map(|value| {
                    matches!(
                        value.to_ascii_lowercase().as_str(),
                        "1" | "true" | "yes" | "on"
                    )
                })
                .unwrap_or(false);

        if broker_enabled {
            let redpanda_config = trading_stream::RedpandaConfig::from_env();
            if let Err(error) = trading_stream::ensure_topics(&redpanda_config).await {
                tracing::warn!(
                    error = %error,
                    "Failed to ensure Redpanda trading topics during trading service init"
                );
            }
        }

        // Create Solana client from environment
        let solana_client = Arc::new(token_trading::SolanaClient::from_env());

        // Create trading service configuration
        let config = token_trading::TradingServiceConfig::from_env();

        // Create the trading service
        let service =
            token_trading::TradingService::new(solana_client, db_manager, cache_client, config);

        tracing::info!("Trading service initialized successfully");
        Some(Arc::new(service))
    }

    async fn init_s3_service() -> Option<Arc<S3Service>> {
        tracing::info!("Initializing S3 service...");

        match S3Config::from_env() {
            Ok(s3_config) => match S3Service::new(
                s3_config.bucket.clone(),
                s3_config.cloudfront_domain.clone(),
            )
            .await
            {
                Ok(service) => {
                    tracing::info!(
                        "S3 service initialized successfully for bucket: {}",
                        s3_config.bucket
                    );

                    if let Err(e) = service.health_check().await {
                        tracing::warn!("S3 health check failed: {e}");
                    }

                    Some(Arc::new(service))
                }
                Err(e) => {
                    tracing::warn!("Failed to initialize S3 service: {e}");
                    None
                }
            },
            Err(e) => {
                tracing::warn!("Failed to load S3 config: {e}");
                None
            }
        }
    }

    async fn init_redis_unified() -> Option<Arc<RedisManager>> {
        if !runtime_config().redis.unified {
            tracing::info!("REDIS_UNIFIED=0, using legacy Redis initialization");
            return None;
        }

        tracing::info!("REDIS_UNIFIED=1, initializing unified RedisManager");

        let config = shared::config::RedisConfig::from_env();
        match RedisManager::new(config).await {
            Ok(manager) => {
                tracing::info!("RedisManager initialized successfully");
                Some(Arc::new(manager))
            }
            Err(e) => {
                tracing::error!("Failed to initialize RedisManager: {}", e);
                None
            }
        }
    }

    async fn init_redis_from_manager(
        manager: &Arc<RedisManager>,
    ) -> (
        Option<Arc<CacheClient>>,
        Option<Arc<DistributedCacheService>>,
    ) {
        let handle = manager.handle();

        // Create BOTH CacheClient and DistributedCacheService
        let cache_client = Arc::new(CacheClient::from_handle(handle.clone()));
        let cache_service = Arc::new(DistributedCacheService::from_handle(handle));

        tracing::info!("CacheClient and DistributedCacheService initialized from RedisManager");
        (Some(cache_client), Some(cache_service))
    }

}

fn parse_enabled_env(name: &str, default: bool) -> bool {
    std::env::var(name)
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(default)
}

fn startup_db_migrations_enabled(environment: Environment) -> bool {
    parse_enabled_env("API_RUN_DB_MIGRATIONS", environment.is_local())
}

fn startup_token_policy_repair_enabled(environment: Environment) -> bool {
    parse_enabled_env("API_RUN_TOKEN_POLICY_REPAIR", environment.is_local())
}

fn prepared_intent_freshness_enabled(environment: Environment) -> bool {
    parse_enabled_env(
        "TRADING_PREPARED_INTENT_FRESHNESS_ENABLED",
        environment.is_local(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn major_external_auto_seed_params_builds_jupiter_policy_shape() {
        let mint = "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN";
        let allowlist = std::collections::HashSet::from([mint.to_string()]);

        let params = major_external_auto_seed_params(mint, &allowlist);

        assert_eq!(params.mint, mint);
        assert_eq!(params.market_mode, "external_spl");
        assert_eq!(params.execution_provider, "jupiter");
        assert_eq!(params.primary_pair_id.as_deref(), Some(mint));
        assert_eq!(
            params
                .provider_flags
                .get("jupiter")
                .and_then(serde_json::Value::as_bool),
            Some(true)
        );
        assert_eq!(
            params
                .provider_flags
                .get("pump_stm")
                .and_then(serde_json::Value::as_bool),
            Some(false)
        );
    }

    #[test]
    fn prepared_intent_freshness_defaults_off_outside_local() {
        let env_key = "TRADING_PREPARED_INTENT_FRESHNESS_ENABLED";
        let original = std::env::var(env_key).ok();
        std::env::remove_var(env_key);

        assert!(!prepared_intent_freshness_enabled(Environment::Production));
        assert!(!prepared_intent_freshness_enabled(Environment::Staging));
        assert!(prepared_intent_freshness_enabled(Environment::Local));

        if let Some(value) = original {
            std::env::set_var(env_key, value);
        }
    }

    #[test]
    fn prepared_intent_freshness_can_be_enabled_explicitly() {
        let env_key = "TRADING_PREPARED_INTENT_FRESHNESS_ENABLED";
        let original = std::env::var(env_key).ok();
        std::env::set_var(env_key, "true");

        assert!(prepared_intent_freshness_enabled(Environment::Production));

        if let Some(value) = original {
            std::env::set_var(env_key, value);
        } else {
            std::env::remove_var(env_key);
        }
    }
}
