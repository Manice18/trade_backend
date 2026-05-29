mod alerting;
mod chart_metrics;
mod config;
mod handlers;
mod jobs;
mod metrics;
mod middleware;
mod routes;
mod runtime_config;
mod services;
mod state;
mod websocket;

use anyhow::Result;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::config::{get_database_url, get_server_config};
use crate::handlers::trading_protection::{
    trade_confirm_batch_size, trade_confirm_lock_ttl_secs, trade_confirm_poll_interval_ms,
};
use crate::jobs::processor::{
    JobProcessor, PendingTradeChainStatus, PendingTradeConfirmationObservation,
};
use crate::jobs::{spawn_with_hub, JobExecutionContext, JobScheduler, WorkerConfig, WorkerPool};
use crate::routes::{create_router, log_endpoints};
use crate::runtime_config::runtime_config;
use crate::services::{
    chart_v2::{self, ChartReadContext},
    clickhouse::ClickHouseClient,
    external_market_feed::{self, ExternalMarketFeedContext},
    launchpad_indexer::{self, LaunchpadIndexerContext},
    market_read_indexer::{self, MarketReadIndexerContext},
    market_snapshot::{self, MarketSnapshotContext},
    token_policy_bootstrap::{self, TokenPolicyBootstrapContext},
    trade_confirmation::{PendingTradeSignature, TradeConfirmationSource},
    trade_execution_stream::{self, TradeSubmitConsumerContext, TradeSubmitRelayContext},
    trade_first_seen::TradeFirstSeenSource,
    trade_latency,
    trade_lifecycle::PendingTradePayload,
    trade_projection_stream,
    trade_realtime::{self, TradeRealtimeContext},
};
use crate::state::AppState;
use launchpad_cron::start_launchpad_cron;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ApiRuntimeRole {
    All,
    TradeApi,
    SubmitSignerGateway,
    ConfirmationWorker,
    RealtimeGateway,
    MarketSnapshotWorker,
    MarketReadIndexer,
    LaunchpadIndexer,
    ReadModelTransformer,
    ExternalMarketFeedWorker,
}

impl ApiRuntimeRole {
    fn from_env() -> Self {
        match std::env::var("API_RUNTIME_ROLE")
            .unwrap_or_else(|_| "all".to_string())
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "trade-api" => Self::TradeApi,
            "submit-signer-gateway" => Self::SubmitSignerGateway,
            "confirmation-worker" => Self::ConfirmationWorker,
            "realtime-gateway" => Self::RealtimeGateway,
            "market-snapshot-worker" => Self::MarketSnapshotWorker,
            "market-read-indexer" => Self::MarketReadIndexer,
            "launchpad-indexer" => Self::LaunchpadIndexer,
            "read-model-transformer" => Self::ReadModelTransformer,
            "external-market-feed-worker" => Self::ExternalMarketFeedWorker,
            _ => Self::All,
        }
    }

    fn starts_http(self) -> bool {
        matches!(self, Self::All | Self::TradeApi | Self::RealtimeGateway)
    }

    fn starts_general_worker_pools(self) -> bool {
        matches!(self, Self::All | Self::ConfirmationWorker)
    }

    fn starts_trade_submit_workers(self) -> bool {
        matches!(self, Self::All | Self::SubmitSignerGateway)
    }

    fn starts_confirmation_loop(self) -> bool {
        matches!(self, Self::All | Self::ConfirmationWorker)
    }

    fn starts_realtime_loop(self) -> bool {
        matches!(self, Self::All | Self::RealtimeGateway)
    }

    fn starts_market_snapshot_loops(self) -> bool {
        matches!(self, Self::All | Self::MarketSnapshotWorker)
    }

    fn starts_market_read_indexer(self) -> bool {
        matches!(self, Self::All | Self::MarketReadIndexer)
    }

    fn starts_launchpad_indexer(self) -> bool {
        matches!(self, Self::All | Self::LaunchpadIndexer)
    }

    fn starts_read_model_transformer(self) -> bool {
        matches!(self, Self::All | Self::ReadModelTransformer)
    }

    fn starts_trade_projection_pending_loop(self) -> bool {
        matches!(self, Self::All | Self::SubmitSignerGateway)
    }

    fn starts_trade_projection_execution_loop(self) -> bool {
        matches!(self, Self::All | Self::SubmitSignerGateway)
    }

    fn starts_trade_projection_completed_loop(self) -> bool {
        matches!(self, Self::All | Self::ConfirmationWorker)
    }

    fn starts_external_market_feed_loop(self) -> bool {
        matches!(
            self,
            Self::All | Self::TradeApi | Self::ExternalMarketFeedWorker
        )
    }

    fn starts_token_policy_bootstrap_loop(self) -> bool {
        matches!(self, Self::All | Self::TradeApi)
    }

    fn requires_trading_hot_store(self) -> bool {
        matches!(
            self,
            Self::All
                | Self::TradeApi
                | Self::RealtimeGateway
                | Self::ExternalMarketFeedWorker
                | Self::MarketReadIndexer
        )
    }

    fn validates_stream_fun_environment(self) -> bool {
        matches!(self, Self::All | Self::TradeApi | Self::SubmitSignerGateway)
    }

    fn requires_phase2_broker_submit(self) -> bool {
        matches!(
            self,
            Self::All | Self::TradeApi | Self::SubmitSignerGateway | Self::ConfirmationWorker
        )
    }
}

fn stream_fun_validation_required() -> bool {
    std::env::var("IS_DEVNET")
        .map(|value| value.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize rustls crypto provider before any TLS operations
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    // Initialize unified observability (tracing + Sentry)
    let _observability_guard = shared::init_observability(shared::ObservabilityConfig::api())?;

    // Initialize state
    let database_url = get_database_url();
    let app_state = AppState::new(&database_url).await?;
    let role = ApiRuntimeRole::from_env();

    if role.requires_trading_hot_store() && app_state.trading_cache.is_none() {
        anyhow::bail!(
            "Canonical v2 role {:?} requires TRADING_REDIS_HOT_STORE=true with a healthy Redis trading cache",
            role
        );
    }

    if role.validates_stream_fun_environment() && stream_fun_validation_required() {
        if let Some(trading_service) = app_state.trading_service.as_ref() {
            trading_service
                .validate_stream_fun_environment()
                .await
                .map_err(|error| {
                    anyhow::anyhow!(
                        "Failed stream.fun environment sanity validation for role {:?}: {}",
                        role,
                        error
                    )
                })?;
        }
    }

    if !app_state.environment.is_local() && role.requires_phase2_broker_submit() {
        if !trade_execution_stream::redpanda_submit_enabled() {
            anyhow::bail!(
                "Runtime role {:?} requires TRADING_REDPANDA_ENABLED=true outside local for broker-first canonical trading",
                role
            );
        }
        if !trade_projection_stream::projection_enabled() {
            anyhow::bail!(
                "Runtime role {:?} requires TRADING_BROKER_PROJECTION_ENABLED=true outside local for broker-first canonical trading",
                role
            );
        }
        if !runtime_config().trading_queue.async_submit_enabled {
            anyhow::bail!(
                "Runtime role {:?} requires TRADING_ASYNC_SUBMIT_ENABLED=true outside local for broker-first canonical trading",
                role
            );
        }
        if legacy_submit_outbox_fallback_enabled(app_state.environment) {
            anyhow::bail!(
                "Runtime role {:?} requires TRADING_LEGACY_SUBMIT_OUTBOX_FALLBACK=false outside local for broker-first canonical trading",
                role
            );
        }
    }

    tracing::info!(role = ?role, "Starting API runtime role");

    start_background_workers(&app_state, role).await;

    if matches!(role, ApiRuntimeRole::All) {
        let redis_manager = app_state.redis_manager.clone();
        if let Err(e) = start_launchpad_cron(app_state.db_manager.clone(), redis_manager).await {
            tracing::error!(error = %e, "Failed to start launchpad cron service");
        }
    }

    if matches!(role, ApiRuntimeRole::All) {
        // Vanity keypair pool startup (independent of Redis/cache)
        if app_state.vanity_keypair_pool.is_some() {
            if let Err(e) = handlers::check_and_refill_pool(app_state.clone()).await {
                tracing::error!(error = %e, "Startup vanity keypair refill failed");
            }
        } else {
            tracing::warn!("Vanity keypair pool manager not available");
        }
    }

    if role.starts_http() {
        let app = create_router(app_state);
        let (_port, addr) = get_server_config();
        let listener = tokio::net::TcpListener::bind(&addr).await?;

        tracing::info!("Server running on http://{}", addr);
        tracing::info!("Database connected");
        log_endpoints();

        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await?;
    } else {
        tracing::info!(role = ?role, "Runtime role does not start HTTP server; waiting for background tasks");
        std::future::pending::<()>().await;
    }

    Ok(())
}

async fn start_background_workers(app_state: &AppState, role: ApiRuntimeRole) {
    let needs_cache_service = role.starts_general_worker_pools()
        || role.starts_trade_submit_workers()
        || role.starts_confirmation_loop();
    let cache_service = if needs_cache_service {
        let Some(cache_service) = app_state.cache_service.clone() else {
            tracing::warn!("Redis cache unavailable; worker/confirmation background jobs disabled");
            return;
        };
        Some(cache_service)
    } else {
        app_state.cache_service.clone()
    };

    if (role.starts_general_worker_pools()
        || role.starts_trade_submit_workers()
        || role.starts_confirmation_loop())
        && app_state.websocket_manager.is_none()
    {
        tracing::warn!(
            "WebSocket manager unavailable; worker/confirmation background jobs disabled"
        );
        return;
    }

    let runtime = runtime_config();
    tracing::info!(
        async_submit_enabled = runtime.trading_queue.async_submit_enabled,
        submit_hot_concurrency = runtime.trading_queue.submit_hot_concurrency,
        submit_cold_concurrency = runtime.trading_queue.submit_cold_concurrency,
        confirm_queue_concurrency = runtime.trading_queue.confirm_queue_concurrency,
        "Trading runtime configuration loaded"
    );

    let websocket_manager = app_state.websocket_manager.clone();
    let job_context = if role.starts_general_worker_pools()
        || role.starts_trade_submit_workers()
        || role.starts_confirmation_loop()
    {
        Some(JobExecutionContext {
            cache_service: cache_service
                .clone()
                .expect("checked above when worker/confirmation loops start"),
            db_manager: app_state.db_manager.clone(),
            user_queries: app_state.user_queries.clone(),
            token_indexing_queries: app_state.token_indexing_queries.clone(),
            trade_indexing_queries: app_state.trade_indexing_queries.clone(),
            user_metrics_queries: app_state.user_metrics_queries.clone(),
            websocket_manager: websocket_manager
                .expect("checked above when worker/confirmation loops start"),
            s3_service: app_state.s3_service.clone(),
            instance_id: format!("api-instance-{}", Uuid::new_v4()),
            alert_manager: app_state.alert_manager.clone(),
            vanity_keypair_queries: app_state.vanity_keypair_queries.clone(),
            vanity_keypair_pool: app_state.vanity_keypair_pool.clone(),
            trading_service: app_state.trading_service.clone(),
            privy_client: app_state.privy_client.clone(),
            trade_completed_producer: if trade_execution_stream::redpanda_submit_enabled() {
                trading_stream::TradeCompletedProducer::new(
                    &trading_stream::RedpandaConfig::from_env(),
                )
                .ok()
                .map(Arc::new)
            } else {
                None
            },
            trade_raw_producer: if trade_execution_stream::redpanda_submit_enabled() {
                trading_stream::TradeProducer::new(&trading_stream::RedpandaConfig::from_env())
                    .ok()
                    .map(Arc::new)
            } else {
                None
            },
            notification_queries: app_state.notification_queries.clone(),
            push_device_queries: app_state.push_device_queries.clone(),
        })
    } else {
        None
    };

    if role.starts_general_worker_pools() {
        let job_context = job_context
            .clone()
            .expect("job context required when worker pools start");
        let worker_count = runtime.trading_queue.job_worker_count;

        let mut worker_config = WorkerConfig::default();
        worker_config.enabled_queues.retain(|queue| {
            !matches!(
                queue.as_str(),
                "jobs:trading" | "jobs:trading_submit_hot" | "jobs:trading_submit_cold"
            )
        });

        let worker_pool = WorkerPool::new(worker_count, worker_config, job_context.clone());
        spawn_with_hub(async move {
            tracing::info!(worker_count = worker_count, "Job worker pool starting");
            if let Err(e) = worker_pool.start_all().await {
                tracing::error!(error = %e, "Job worker pool exited unexpectedly");
            }
        });
    }

    if role.starts_trade_submit_workers() {
        let job_context = job_context
            .clone()
            .expect("job context required when trade submit workers start");

        if trade_execution_stream::redpanda_submit_enabled() {
            if legacy_submit_outbox_fallback_enabled(app_state.environment) {
                if let Some(relay_context) = TradeSubmitRelayContext::from_state(app_state) {
                    spawn_with_hub(async move {
                        trade_execution_stream::run_trade_submit_outbox_relay_loop(relay_context)
                            .await;
                    });
                }
            } else {
                tracing::info!(
                    environment = %app_state.environment,
                    "Skipping legacy trade submit outbox relay; broker-first submit is mandatory outside local"
                );
            }

            if let Some(hot_context) = TradeSubmitConsumerContext::from_state(
                app_state,
                trading_stream::TradeFlowFamily::StmHot,
            ) {
                let (local_hot_submit_tx, local_hot_submit_rx) =
                    trade_execution_stream::create_local_hot_submit_channel();
                if let Ok(mut guard) = app_state.local_hot_submit_tx.write() {
                    *guard = Some(local_hot_submit_tx);
                }
                let local_hot_context = hot_context.clone();
                spawn_with_hub(async move {
                    trade_execution_stream::run_local_hot_submit_loop(
                        local_hot_context,
                        local_hot_submit_rx,
                    )
                    .await;
                });
                spawn_with_hub(async move {
                    trade_execution_stream::run_trade_submit_consumer_loop(hot_context).await;
                });
            }

            if let Some(cold_context) = TradeSubmitConsumerContext::from_state(
                app_state,
                trading_stream::TradeFlowFamily::StmCold,
            ) {
                spawn_with_hub(async move {
                    trade_execution_stream::run_trade_submit_consumer_loop(cold_context).await;
                });
            }

            if let Some(jupiter_context) = TradeSubmitConsumerContext::from_state(
                app_state,
                trading_stream::TradeFlowFamily::JupiterManaged,
            ) {
                spawn_with_hub(async move {
                    trade_execution_stream::run_trade_submit_consumer_loop(jupiter_context).await;
                });
            }
        } else {
            tracing::error!(
                "Canonical v2 submit workers require TRADING_REDPANDA_ENABLED=true; Redis submit queues are no longer supported"
            );
        }

        if !matches!(role, ApiRuntimeRole::SubmitSignerGateway) {
            let blocking = runtime.trading_queue.worker_use_blocking_dequeue;
            let poll_interval_ms = runtime.trading_queue.worker_poll_interval_ms;
            let mut trade_maintenance_config = WorkerConfig::default();
            trade_maintenance_config.enabled_queues = vec!["jobs:trading".to_string()];
            trade_maintenance_config.max_concurrent_jobs =
                runtime.trading_queue.worker_max_concurrency;
            trade_maintenance_config.use_blocking_dequeue = blocking;
            trade_maintenance_config.blocking_timeout_secs = 1;
            trade_maintenance_config.poll_interval_ms = poll_interval_ms;
            trade_maintenance_config.drain_queues = true;

            let trade_maintenance_pool = WorkerPool::new(
                runtime.trading_queue.worker_count,
                trade_maintenance_config,
                job_context.clone(),
            );
            spawn_with_hub(async move {
                tracing::info!(
                    worker_count = runtime_config().trading_queue.worker_count,
                    max_concurrent_jobs = runtime_config().trading_queue.worker_max_concurrency,
                    "Trade maintenance worker pool starting"
                );
                if let Err(e) = trade_maintenance_pool.start_all().await {
                    tracing::error!(error = %e, "Trade maintenance worker pool exited unexpectedly");
                }
            });
        }
    }

    if role.starts_confirmation_loop()
        && job_context
            .as_ref()
            .and_then(|value| value.trading_service.as_ref())
            .is_some()
    {
        let confirm_context = job_context
            .clone()
            .expect("job context required when confirmation loop starts");
        let confirmation_source = app_state
            .trade_confirmation_source
            .clone()
            .expect("checked above when confirmation loop starts");
        let first_seen_source = app_state.trade_first_seen_source.clone();
        spawn_with_hub(async move {
            run_trade_confirmation_loop(confirm_context, confirmation_source, first_seen_source)
                .await;
        });
    }

    if role.starts_realtime_loop() {
        if let Some(trading_cache) = app_state.trading_cache.clone() {
            let realtime_context = TradeRealtimeContext::from_state(app_state, trading_cache);
            spawn_with_hub(async move {
                trade_realtime::run_trade_outbox_loop(realtime_context).await;
            });
        }
    }

    if role.starts_token_policy_bootstrap_loop() {
        if token_policy_bootstrap_loop_enabled(app_state.environment) {
            let bootstrap_context = TokenPolicyBootstrapContext::from_state(app_state);
            spawn_with_hub(async move {
                token_policy_bootstrap::run_token_policy_bootstrap_loop(bootstrap_context).await;
            });
        } else {
            tracing::info!(
                environment = %app_state.environment,
                "Skipping token policy bootstrap loop; set API_RUN_TOKEN_POLICY_BOOTSTRAP_LOOP=true to enable it"
            );
        }
    }

    if role.starts_external_market_feed_loop() {
        if let Some(feed_context) = ExternalMarketFeedContext::from_state(app_state) {
            spawn_with_hub(async move {
                external_market_feed::run_external_market_feed_loop(feed_context).await;
            });
        } else {
            tracing::warn!(
                "External market feed worker requested but TRADING_REDIS_HOT_STORE is unavailable"
            );
        }
    }

    if role.starts_market_read_indexer() {
        if let Some(indexer_context) = MarketReadIndexerContext::from_state(app_state) {
            spawn_with_hub(async move {
                market_read_indexer::run_market_read_indexer_loop(indexer_context).await;
            });
        } else {
            tracing::warn!(
                "Market read indexer requested but TRADING_REDIS_HOT_STORE is unavailable"
            );
        }
    }

    if role.starts_launchpad_indexer() {
        if let Some(indexer_context) = LaunchpadIndexerContext::from_state(app_state) {
            spawn_with_hub(async move {
                launchpad_indexer::run_launchpad_indexer_loop(indexer_context).await;
            });
        }
    }

    if role.starts_market_snapshot_loops() {
        let redpanda_read_plane = trade_execution_stream::redpanda_submit_enabled();
        let postgres_backfill_mode = read_model_postgres_backfill_enabled();
        let snapshot_context = MarketSnapshotContext::from_state(app_state);
        let snapshot_stream_context = snapshot_context.clone();
        if redpanda_read_plane {
            spawn_with_hub(async move {
                market_snapshot::run_market_snapshot_aggregation_loop(snapshot_stream_context)
                    .await;
            });

            if postgres_backfill_mode {
                tracing::warn!(
                    "READ_MODEL_POSTGRES_BACKFILL_ENABLED=true; starting legacy market snapshot refresh loop for manual correction mode"
                );
                spawn_with_hub(async move {
                    market_snapshot::run_market_snapshot_loop(snapshot_context).await;
                });
            }
        } else {
            spawn_with_hub(async move {
                market_snapshot::run_market_snapshot_loop(snapshot_context).await;
            });
        }

        let chart_context = ChartReadContext::from_state(app_state);
        spawn_with_hub(async move {
            chart_v2::run_chart_drift_reconciliation_loop(chart_context).await;
        });

        if let Some(clickhouse_client) = ClickHouseClient::from_env() {
            match clickhouse_client.ensure_schema().await {
                Ok(()) => {
                    let ohlc_client = clickhouse_client.clone();
                    let trade_client = clickhouse_client.clone();
                    let db_manager = app_state.db_manager.clone();
                    let cache_client = app_state.cache_client.clone();
                    let db_manager_for_trade = app_state.db_manager.clone();
                    let cache_client_for_trade = app_state.cache_client.clone();

                    if redpanda_read_plane {
                        spawn_with_hub(async move {
                            ohlc_client.run_ohlc_ingestion_stream_loop().await;
                        });
                        spawn_with_hub(async move {
                            trade_client.run_trade_fill_ingestion_stream_loop().await;
                        });

                        if postgres_backfill_mode {
                            tracing::warn!(
                                "READ_MODEL_POSTGRES_BACKFILL_ENABLED=true; starting legacy ClickHouse polling loops for manual correction mode"
                            );
                            spawn_with_hub(async move {
                                let clickhouse_backfill_client = ClickHouseClient::from_env()
                                    .expect("ClickHouse must remain enabled for backfill mode");
                                clickhouse_backfill_client
                                    .run_ohlc_ingestion_loop(db_manager, cache_client)
                                    .await;
                            });
                            spawn_with_hub(async move {
                                let clickhouse_backfill_client = ClickHouseClient::from_env()
                                    .expect("ClickHouse must remain enabled for backfill mode");
                                clickhouse_backfill_client
                                    .run_trade_ingestion_loop(
                                        db_manager_for_trade,
                                        cache_client_for_trade,
                                    )
                                    .await;
                            });
                        }
                    } else {
                        spawn_with_hub(async move {
                            ohlc_client
                                .run_ohlc_ingestion_loop(db_manager, cache_client)
                                .await;
                        });
                        spawn_with_hub(async move {
                            trade_client
                                .run_trade_ingestion_loop(
                                    db_manager_for_trade,
                                    cache_client_for_trade,
                                )
                                .await;
                        });
                    }
                }
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        "ClickHouse schema initialization failed; ingestion loops are disabled"
                    );
                }
            }
        } else {
            tracing::info!("ClickHouse ingestion disabled (CLICKHOUSE_ENABLED=false)");
        }
    }

    if role.starts_trade_projection_pending_loop()
        || role.starts_trade_projection_execution_loop()
        || role.starts_trade_projection_completed_loop()
    {
        if let Some(projection_context) =
            trade_projection_stream::TradeProjectionContext::from_state(app_state)
        {
            if role.starts_trade_projection_pending_loop() {
                crate::metrics::trading_lifecycle_metrics()
                    .set_trade_projection_role_owner("pending", true);
                let pending_context = projection_context.clone();
                tracing::info!(role = ?role, "Starting trade pending projection loop");
                spawn_with_hub(async move {
                    trade_projection_stream::run_trade_projection_pending_loop(pending_context)
                        .await;
                });
            }

            if role.starts_trade_projection_execution_loop() {
                crate::metrics::trading_lifecycle_metrics()
                    .set_trade_projection_role_owner("execution", true);
                let execution_context = projection_context.clone();
                tracing::info!(role = ?role, "Starting trade execution projection loop");
                spawn_with_hub(async move {
                    trade_projection_stream::run_trade_projection_execution_loop(execution_context)
                        .await;
                });
            }

            if role.starts_trade_projection_completed_loop() {
                crate::metrics::trading_lifecycle_metrics()
                    .set_trade_projection_role_owner("completed", true);
                let completed_context = projection_context.clone();
                tracing::info!(role = ?role, "Starting trade completed projection loop");
                spawn_with_hub(async move {
                    trade_projection_stream::run_trade_projection_completed_loop(completed_context)
                        .await;
                });
            }
        }
    }

    if role.starts_read_model_transformer() {
        spawn_with_hub(async move {
            if let Err(error) = trading_stream::run_read_model_transformer_service().await {
                tracing::error!(error = %error, "Read-model transformer service exited unexpectedly");
            }
        });
    }

    if role.starts_general_worker_pools() {
        let cache_service = cache_service
            .clone()
            .expect("cache service required when worker pools start");
        let scheduler = JobScheduler::new(cache_service.clone());
        spawn_with_hub(async move {
            tracing::info!("Daily maintenance cleanup scheduler starting");
            if let Err(e) = scheduler.start_daily_cleanup().await {
                tracing::error!(error = %e, "Daily maintenance cleanup scheduler stopped");
            }
        });

        let price_scheduler = JobScheduler::new(cache_service.clone());
        spawn_with_hub(async move {
            tracing::info!("SOL price refresh scheduler starting (30-second interval)");
            if let Err(e) = price_scheduler.start_sol_price_refresh().await {
                tracing::error!(error = %e, "SOL price refresh scheduler stopped");
            }
        });

        let queued_trade_sweeper = JobScheduler::new(cache_service.clone());
        let queued_trade_sweep_interval = runtime.scheduler.trade_queued_sweep_interval_secs;
        spawn_with_hub(async move {
            tracing::info!(
                interval_seconds = queued_trade_sweep_interval,
                "Queued trade timeout sweeper starting"
            );
            if let Err(e) = queued_trade_sweeper
                .start_queued_trade_timeout_sweeper(queued_trade_sweep_interval)
                .await
            {
                tracing::error!(error = %e, "Queued trade timeout sweeper stopped");
            }
        });
        let token_price_ref_scheduler = JobScheduler::new(cache_service.clone());
        spawn_with_hub(async move {
            tracing::info!("Token price reference refresh scheduler starting (60-second interval)");
            if let Err(e) = token_price_ref_scheduler
                .start_token_price_reference_refresh()
                .await
            {
                tracing::error!(error = %e, "Token price reference refresh scheduler stopped");
            }
        });

        let portfolio_ohlc_interval_seconds = std::env::var("USER_PORTFOLIO_OHLC_INTERVAL_SECONDS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(3600);
        let user_portfolio_ohlc_scheduler = JobScheduler::new(cache_service.clone());
        spawn_with_hub(async move {
            tracing::info!(
                interval_seconds = portfolio_ohlc_interval_seconds,
                "User portfolio OHLC scheduler starting (hourly)"
            );
            if let Err(e) = user_portfolio_ohlc_scheduler
                .start_user_portfolio_ohlc_refresh(portfolio_ohlc_interval_seconds)
                .await
            {
                tracing::error!(error = %e, "User portfolio OHLC scheduler stopped");
            }
        });

    }

    // Start metrics collection background task
    if let Some(job_metrics_service) = &app_state.job_metrics_service {
        let metrics_service = job_metrics_service.clone();
        let interval_secs = runtime.scheduler.metrics_collection_interval_seconds;

        spawn_with_hub(async move {
            tracing::info!(
                interval_seconds = interval_secs,
                "Metrics collection task starting"
            );
            metrics_service
                .start_metrics_collection(interval_secs)
                .await;
        });
    }

    // Start alert checking background task
    if let (Some(alert_manager), Some(job_metrics_service)) =
        (&app_state.alert_manager, &app_state.job_metrics_service)
    {
        let alert_manager = alert_manager.clone();
        let metrics_service = job_metrics_service.clone();
        let check_interval_secs = std::env::var("ALERT_CHECK_INTERVAL_SECONDS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(60);

        spawn_with_hub(async move {
            tracing::info!(
                interval_seconds = check_interval_secs,
                "Alert checking task starting"
            );
            let mut interval =
                tokio::time::interval(std::time::Duration::from_secs(check_interval_secs));

            loop {
                interval.tick().await;

                match metrics_service.get_all_queue_metrics().await {
                    Ok(queue_metrics) => {
                        alert_manager
                            .check_metrics_alerts(&queue_metrics, None)
                            .await;
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "Failed to get queue metrics for alerting");
                    }
                }
            }
        });
    }
}

fn token_policy_bootstrap_loop_enabled(environment: shared::types::Environment) -> bool {
    std::env::var("API_RUN_TOKEN_POLICY_BOOTSTRAP_LOOP")
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(environment.is_local())
}

fn legacy_submit_outbox_fallback_enabled(environment: shared::types::Environment) -> bool {
    std::env::var("TRADING_LEGACY_SUBMIT_OUTBOX_FALLBACK")
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(environment.is_local())
}

fn read_model_postgres_backfill_enabled() -> bool {
    std::env::var("READ_MODEL_POSTGRES_BACKFILL_ENABLED")
        .map(|value| value.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

async fn run_trade_confirmation_loop(
    context: JobExecutionContext,
    confirmation_source: Arc<dyn TradeConfirmationSource>,
    first_seen_source: Option<Arc<dyn TradeFirstSeenSource>>,
) {
    let trading_cache = Arc::new(context.cache_service.trading_cache());
    let cache_service = context.cache_service.clone();
    let metrics_context = context.clone();
    let processor = JobProcessor::new(context);
    let poll_interval_ms = trade_confirm_poll_interval_ms();
    let batch_size = trade_confirm_batch_size();
    let confirm_lock_ttl_secs = trade_confirm_lock_ttl_secs();
    let confirm_queue_concurrency = runtime_config().trading_queue.confirm_queue_concurrency;
    let healthy_fallback_delay_ms = std::env::var("TRADING_CONFIRM_FALLBACK_DELAY_MS")
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .unwrap_or(1_000)
        .max(50);
    let unhealthy_fallback_delay_ms = std::env::var("TRADING_CONFIRM_UNHEALTHY_FALLBACK_DELAY_MS")
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .unwrap_or(100)
        .max(50);
    let manual_assigned_shards = assigned_confirmation_shards_override();
    let worker_id = confirmation_worker_id();
    let shard_count = confirmation_shard_count();
    let target_shards_per_worker = confirmation_target_shards_per_worker()
        .min(shard_count as usize)
        .max(1);
    let shard_lease_ttl_secs = confirmation_shard_lease_ttl_secs();
    let shard_lease_refresh_secs = confirmation_shard_lease_refresh_secs();
    let mut owned_shards = manual_assigned_shards.clone().unwrap_or_default();
    let mut last_shard_refresh_at = Instant::now()
        .checked_sub(Duration::from_secs(shard_lease_refresh_secs.max(1)))
        .unwrap_or_else(Instant::now);
    let mut interval = tokio::time::interval(Duration::from_millis(poll_interval_ms));

    tracing::info!(
        confirmation_source = confirmation_source.source_name(),
        poll_interval_ms = poll_interval_ms,
        healthy_fallback_delay_ms = healthy_fallback_delay_ms,
        unhealthy_fallback_delay_ms = unhealthy_fallback_delay_ms,
        batch_size = batch_size,
        lock_ttl_secs = confirm_lock_ttl_secs,
        confirm_queue_concurrency = confirm_queue_concurrency,
        confirmation_worker_id = %worker_id,
        confirmation_shard_count = shard_count,
        manual_assigned_shards = ?manual_assigned_shards,
        target_shards_per_worker = target_shards_per_worker,
        shard_lease_ttl_secs = shard_lease_ttl_secs,
        shard_lease_refresh_secs = shard_lease_refresh_secs,
        "Trade confirmation loop started"
    );
    crate::metrics::trading_lifecycle_metrics()
        .set_confirm_config(poll_interval_ms, healthy_fallback_delay_ms);

    loop {
        interval.tick().await;

        let active_shards = if let Some(manual_shards) = manual_assigned_shards.as_ref() {
            manual_shards.clone()
        } else {
            if owned_shards.is_empty()
                || last_shard_refresh_at.elapsed()
                    >= Duration::from_secs(shard_lease_refresh_secs.max(1))
            {
                owned_shards = refresh_confirmation_shard_leases(
                    trading_cache.as_ref(),
                    &worker_id,
                    shard_count,
                    target_shards_per_worker,
                    shard_lease_ttl_secs,
                    &owned_shards,
                )
                .await;
                last_shard_refresh_at = Instant::now();
            }
            owned_shards.clone()
        };
        crate::metrics::trading_lifecycle_metrics()
            .set_confirmation_shard_owned_count(active_shards.len() as u64);
        let owned_confirmation_registry_keys =
            confirmation_registry_keys_for_shards(&active_shards);

        let signatures = match trading_cache
            .get_pending_signature_entries_batch_for_registries(
                &owned_confirmation_registry_keys,
                batch_size,
            )
            .await
        {
            Ok(signatures) => signatures,
            Err(e) => {
                tracing::warn!(error = %e, "Failed to read pending signature registry");
                continue;
            }
        };

        if signatures.is_empty() {
            crate::metrics::trading_lifecycle_metrics().set_yellowstone_stream_healthy(
                confirmation_source
                    .stream_health()
                    .unwrap_or(confirmation_source.source_name() != "yellowstone"),
            );
            crate::metrics::trading_lifecycle_metrics().set_pending_confirm_lag_ms(0);
            crate::metrics::trading_lifecycle_metrics().set_stale_pending_registry_depth(0);
            if let Ok(depth) = trading_cache.count_pending_signatures().await {
                crate::metrics::trading_lifecycle_metrics().set_pending_registry_depth(depth);
            }
            if let Ok(depth) = trading_cache.count_queued_orders().await {
                crate::metrics::trading_lifecycle_metrics().set_queued_registry_depth(depth);
            }
            let (hot_depth, cold_depth) =
                current_submit_queue_depths(&cache_service, &metrics_context).await;
            crate::metrics::trading_lifecycle_metrics()
                .set_submit_queue_depths(hot_depth, cold_depth);
            continue;
        }

        let now_ms = chrono::Utc::now().timestamp_millis();
        let pending_confirm_lag_ms = signatures
            .iter()
            .map(|(_, created_at_ms)| now_ms.saturating_sub(*created_at_ms).max(0) as u64)
            .max()
            .unwrap_or(0);
        let stale_pending_registry_depth = signatures
            .iter()
            .filter(|(_, created_at_ms)| {
                now_ms.saturating_sub(*created_at_ms).max(0) as u64 >= healthy_fallback_delay_ms
            })
            .count() as u64;
        crate::metrics::trading_lifecycle_metrics()
            .set_pending_confirm_lag_ms(pending_confirm_lag_ms);
        crate::metrics::trading_lifecycle_metrics()
            .set_stale_pending_registry_depth(stale_pending_registry_depth);
        crate::metrics::trading_lifecycle_metrics().set_yellowstone_stream_healthy(
            confirmation_source
                .stream_health()
                .unwrap_or(confirmation_source.source_name() != "yellowstone"),
        );

        let pending_payloads = match trading_cache
            .get_pending_trade_payloads_by_ids(
                &signatures
                    .iter()
                    .map(|(signature, _)| signature.clone())
                    .collect::<Vec<_>>(),
            )
            .await
        {
            Ok(payloads) => payloads,
            Err(error) => {
                tracing::debug!(
                    error = %error,
                    "Failed to batch fetch pending trade payloads for confirmation loop"
                );
                Default::default()
            }
        };
        let signature_values = signatures
            .iter()
            .map(|(signature, _)| signature.clone())
            .collect::<Vec<_>>();
        if let Some(source) = first_seen_source.as_ref() {
            let first_seen_wallets = pending_payloads
                .values()
                .filter_map(|payload| {
                    serde_json::from_value::<PendingTradePayload>(payload.clone())
                        .ok()
                        .map(|resolved| resolved.wallet_address)
                })
                .filter(|wallet| !wallet.is_empty())
                .collect::<Vec<_>>();
            source.register_wallets(&first_seen_wallets).await;
            source.register_signatures(&signature_values).await;
            let first_seen_observations =
                source.get_signature_observations(&signature_values).await;
            for (signature, observation) in signature_values.iter().zip(first_seen_observations) {
                let Some(observation) = observation else {
                    continue;
                };
                let Some(payload_json) = pending_payloads.get(signature) else {
                    continue;
                };
                let Ok(payload) =
                    serde_json::from_value::<PendingTradePayload>(payload_json.clone())
                else {
                    continue;
                };
                if payload.order_id.is_empty() {
                    continue;
                }
                trade_latency::update_v2_order_trace(
                    Some(trading_cache.as_ref()),
                    &payload.order_id,
                    |trace| {
                        trace
                            .shred_first_seen_at_ms
                            .get_or_insert(observation.observed_at_ms);
                    },
                )
                .await;
                trade_latency::mirror_v2_order_trace_to_signature(
                    Some(trading_cache.as_ref()),
                    &payload.order_id,
                    signature,
                )
                .await;
            }
        }
        let rpc_start = std::time::Instant::now();
        let observations = match confirmation_source
            .get_signature_observations(
                &signatures
                    .iter()
                    .map(|(signature, created_at_ms)| PendingTradeSignature {
                        signature: signature.clone(),
                        created_at_ms: *created_at_ms,
                        wallet_address: pending_payloads
                            .get(signature)
                            .and_then(|payload| {
                                serde_json::from_value::<PendingTradePayload>(payload.clone()).ok()
                            })
                            .map(|payload| payload.wallet_address),
                    })
                    .collect::<Vec<_>>(),
            )
            .await
        {
            Ok(statuses) => statuses,
            Err(e) => {
                tracing::warn!(error = %e, "Batch signature status fetch failed");
                continue;
            }
        };
        let rpc_latency_ms = rpc_start.elapsed().as_millis() as u64;
        crate::metrics::trading_lifecycle_metrics()
            .record_trade_confirm_batch(signatures.len() as u64, rpc_latency_ms);

        let mut reconciliation_tasks = JoinSet::new();

        for (idx, (signature, _created_at_ms)) in signatures.iter().enumerate() {
            let observation = observations.get(idx).cloned().unwrap_or_else(|| {
                crate::services::trade_confirmation::TradeConfirmationObservation {
                    status: None,
                    observed_at_ms: None,
                    source: confirmation_source.source_name(),
                    rpc_latency_ms: None,
                    used_rpc_fallback: false,
                }
            });
            let lock_acquired = match trading_cache
                .try_acquire_confirmation_lock(signature, confirm_lock_ttl_secs)
                .await
            {
                Ok(acquired) => acquired,
                Err(e) => {
                    tracing::debug!(
                        signature = %signature,
                        error = %e,
                        "Failed to acquire confirmation lock"
                    );
                    false
                }
            };
            if !lock_acquired {
                continue;
            }

            while reconciliation_tasks.len() >= confirm_queue_concurrency.max(1) {
                if let Some(result) = reconciliation_tasks.join_next().await {
                    if let Err(error) = result {
                        tracing::warn!(error = %error, "Trade confirmation worker task failed");
                    }
                }
            }

            let chain_status = match observation.status.clone() {
                Some(status) if status.err.is_none() => PendingTradeChainStatus::Confirmed,
                Some(status) => {
                    PendingTradeChainStatus::Failed(format!("Transaction failed: {:?}", status.err))
                }
                None => PendingTradeChainStatus::PendingUnknown,
            };

            let processor = processor.clone();
            let trading_cache = trading_cache.clone();
            let signature = signature.clone();
            let yellowstone_stream_healthy = confirmation_source.stream_health();
            let source_name = confirmation_source.source_name();
            reconciliation_tasks.spawn(async move {
                let reconciliation = processor
                    .reconcile_pending_trade_signature(
                        &signature,
                        PendingTradeConfirmationObservation {
                            chain_status,
                            detected_at_ms: observation.observed_at_ms,
                            source_name,
                            source_used: observation.source,
                            yellowstone_stream_healthy,
                            rpc_latency_ms: observation.rpc_latency_ms.or(Some(rpc_latency_ms)),
                            fallback_delay_ms: if yellowstone_stream_healthy
                                .unwrap_or(source_name != "yellowstone")
                            {
                                healthy_fallback_delay_ms
                            } else {
                                unhealthy_fallback_delay_ms
                            },
                            used_rpc_fallback: observation.used_rpc_fallback,
                        },
                    )
                    .await;
                if let Err(e) = reconciliation {
                    tracing::warn!(signature = %signature, error = %e, "Failed to reconcile trade");
                }
                let _ = trading_cache.release_confirmation_lock(&signature).await;
            });
        }

        while let Some(result) = reconciliation_tasks.join_next().await {
            if let Err(error) = result {
                tracing::warn!(error = %error, "Trade confirmation worker task failed");
            }
        }

        if let Ok(depth) = trading_cache.count_pending_signatures().await {
            crate::metrics::trading_lifecycle_metrics().set_pending_registry_depth(depth);
        }
        if let Ok(depth) = trading_cache.count_queued_orders().await {
            crate::metrics::trading_lifecycle_metrics().set_queued_registry_depth(depth);
        }
        let (hot_depth, cold_depth) =
            current_submit_queue_depths(&cache_service, &metrics_context).await;
        crate::metrics::trading_lifecycle_metrics().set_submit_queue_depths(hot_depth, cold_depth);
    }
}

fn confirmation_shard_count() -> u16 {
    std::env::var("TRADING_CONFIRMATION_SHARD_COUNT")
        .ok()
        .and_then(|raw| raw.parse::<u16>().ok())
        .unwrap_or(32)
        .max(1)
}

fn assigned_confirmation_shards_override() -> Option<Vec<u16>> {
    let shard_count = confirmation_shard_count();
    match std::env::var("TRADING_CONFIRMATION_ASSIGNED_SHARDS") {
        Ok(raw) => {
            let mut shards = raw
                .split(',')
                .filter_map(|value| value.trim().parse::<u16>().ok())
                .filter(|value| *value < shard_count)
                .collect::<Vec<_>>();
            shards.sort_unstable();
            shards.dedup();
            if shards.is_empty() {
                None
            } else {
                Some(shards)
            }
        }
        Err(_) => None,
    }
}

fn confirmation_worker_id() -> String {
    std::env::var("TRADING_CONFIRMATION_WORKER_ID")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| std::env::var("HOSTNAME").ok())
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| format!("confirmation-worker-{}", Uuid::new_v4()))
}

fn confirmation_target_shards_per_worker() -> usize {
    std::env::var("TRADING_CONFIRMATION_TARGET_SHARDS_PER_WORKER")
        .ok()
        .and_then(|raw| raw.parse::<usize>().ok())
        .unwrap_or(16)
        .max(1)
}

fn confirmation_shard_lease_ttl_secs() -> u64 {
    std::env::var("TRADING_CONFIRMATION_SHARD_LEASE_TTL_SECS")
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .unwrap_or(30)
        .max(5)
}

fn confirmation_shard_lease_refresh_secs() -> u64 {
    std::env::var("TRADING_CONFIRMATION_SHARD_LEASE_REFRESH_SECS")
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .unwrap_or(10)
        .max(1)
}

fn confirmation_registry_keys_for_shards(shards: &[u16]) -> Vec<String> {
    let mut keys = Vec::new();
    for shard in shards {
        keys.push(
            cache::TradingCache::pending_signature_registry_key_for_family(
                trading_stream::TradeFlowFamily::StmHot.as_str(),
                *shard,
            ),
        );
        keys.push(
            cache::TradingCache::pending_signature_registry_key_for_family(
                trading_stream::TradeFlowFamily::StmCold.as_str(),
                *shard,
            ),
        );
        keys.push(
            cache::TradingCache::pending_signature_registry_key_for_family(
                trading_stream::TradeFlowFamily::JupiterManaged.as_str(),
                *shard,
            ),
        );
    }
    keys
}

async fn refresh_confirmation_shard_leases(
    trading_cache: &cache::TradingCache,
    worker_id: &str,
    shard_count: u16,
    target_shards_per_worker: usize,
    shard_lease_ttl_secs: u64,
    current_owned_shards: &[u16],
) -> Vec<u16> {
    let mut owned = current_owned_shards.to_vec();
    owned.sort_unstable();
    owned.dedup();

    let mut refreshed = Vec::new();
    for shard in owned {
        match trading_cache
            .renew_confirmation_shard_lease(shard, worker_id, shard_lease_ttl_secs)
            .await
        {
            Ok(true) => {
                crate::metrics::trading_lifecycle_metrics()
                    .record_confirmation_shard_lease_renewed();
                refreshed.push(shard);
            }
            Ok(false) => {
                crate::metrics::trading_lifecycle_metrics().record_confirmation_shard_lease_lost();
                match trading_cache
                    .get_confirmation_shard_lease_owner(shard)
                    .await
                {
                    Ok(Some(owner)) if owner != worker_id => {
                        crate::metrics::trading_lifecycle_metrics()
                            .record_confirmation_shard_lease_stolen();
                    }
                    Ok(_) => {}
                    Err(error) => {
                        tracing::debug!(
                            error = %error,
                            shard,
                            "Failed to inspect confirmation shard lease owner after renew miss"
                        );
                    }
                }
            }
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    shard,
                    "Failed to renew confirmation shard lease"
                );
            }
        }
    }

    if refreshed.len() < target_shards_per_worker {
        for shard in 0..shard_count {
            if refreshed.len() >= target_shards_per_worker {
                break;
            }
            if refreshed.contains(&shard) {
                continue;
            }
            match trading_cache
                .try_acquire_confirmation_shard_lease(shard, worker_id, shard_lease_ttl_secs)
                .await
            {
                Ok(true) => {
                    crate::metrics::trading_lifecycle_metrics()
                        .record_confirmation_shard_lease_acquired();
                    refreshed.push(shard);
                }
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(
                        error = %error,
                        shard,
                        "Failed to acquire confirmation shard lease"
                    );
                }
            }
        }
    }

    refreshed.sort_unstable();
    refreshed
}

async fn current_submit_queue_depths(
    cache_service: &std::sync::Arc<cache::DistributedCacheService>,
    context: &JobExecutionContext,
) -> (u64, u64) {
    if trade_execution_stream::redpanda_submit_enabled() {
        if trade_projection_stream::projection_enabled() {
            let trading_cache = cache_service.trading_cache();
            let queued = trading_cache.count_queued_orders().await.unwrap_or(0);
            let pending = trading_cache.count_pending_signatures().await.unwrap_or(0);
            return (queued, pending);
        }

        let trade_v2_queries = db::TradeV2Queries::new(context.db_manager.read_pool().clone());
        match trade_v2_queries.get_submit_outbox_backlog_stats().await {
            Ok(rows) => {
                let mut hot = 0_u64;
                let mut cold = 0_u64;
                for row in rows {
                    if row.is_hot {
                        hot = row.pending_count.max(0) as u64;
                    } else {
                        cold = row.pending_count.max(0) as u64;
                    }
                }
                (hot, cold)
            }
            Err(_) => (0, 0),
        }
    } else {
        let hot = cache_service
            .job_queue
            .get_queue_depth("jobs:trading_submit_hot")
            .await
            .unwrap_or(0)
            .max(0) as u64;
        let cold = cache_service
            .job_queue
            .get_queue_depth("jobs:trading_submit_cold")
            .await
            .unwrap_or(0)
            .max(0) as u64;
        (hot, cold)
    }
}
