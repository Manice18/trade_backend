use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use chrono::Utc;
use db::{TradeV2Queries, TRADE_OUTBOX_NOTIFY_CHANNEL};
use shared::types::Environment;
use sqlx::postgres::PgListener;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, Semaphore};
use trading_stream::{
    RedpandaConfig, TradeExecutionAttemptEvent, TradeExecutionAttemptProducer, TradeFlowFamily,
    TradeSubmitRequestedConsumer, TradeSubmitRequestedConsumerConfig, TradeSubmitRequestedEvent,
    TradeSubmitRequestedProducer,
};
use uuid::Uuid;

use crate::config::get_database_url;
use crate::metrics::trading_lifecycle_metrics;
use crate::runtime_config::runtime_config;
use crate::services::trade_latency;
use crate::services::trading_v2_core::{
    QueuedSwapExecutionRequest, QueuedSwapPreparationResult, TradeSubmitContext,
    TradingV2Orchestrator,
};
use crate::state::AppState;

const TRADE_SUBMIT_REQUESTED_OUTBOX_TOPIC: &str = "trade.submit.requested";

#[derive(Clone)]
pub struct TradeSubmitRelayContext {
    trade_v2_queries: TradeV2Queries,
    producer: TradeSubmitRequestedProducer,
    trading_cache: Option<Arc<cache::TradingCache>>,
    poll_interval: Duration,
    max_batch: i64,
}

impl TradeSubmitRelayContext {
    pub fn from_state(state: &AppState) -> Option<Self> {
        if !redpanda_submit_enabled() {
            return None;
        }
        let config = RedpandaConfig::from_env();
        let producer = TradeSubmitRequestedProducer::new(&config).ok()?;
        Some(Self {
            trade_v2_queries: TradeV2Queries::new(state.db_manager.write_pool().clone()),
            producer,
            trading_cache: state.trading_cache.clone(),
            poll_interval: Duration::from_millis(submit_relay_poll_ms()),
            max_batch: submit_relay_batch_size(),
        })
    }
}

#[derive(Clone)]
pub struct TradeSubmitConsumerContext {
    orchestrator: TradingV2Orchestrator,
    trading_cache: Option<Arc<cache::TradingCache>>,
    retry_producer: TradeSubmitRequestedProducer,
    execution_producer: TradeExecutionAttemptProducer,
    local_hot_submit_tx: Arc<RwLock<Option<mpsc::Sender<TradeSubmitRequestedEvent>>>>,
    flow_family: TradeFlowFamily,
    group_id: String,
    topics: Vec<String>,
}

impl TradeSubmitConsumerContext {
    pub fn from_state(state: &AppState, flow_family: TradeFlowFamily) -> Option<Self> {
        if !redpanda_submit_enabled() {
            return None;
        }

        let config = RedpandaConfig::from_env();
        let retry_producer = TradeSubmitRequestedProducer::new(&config).ok()?;
        let execution_producer = TradeExecutionAttemptProducer::new(&config).ok()?;
        let submit_context = TradeSubmitContext::from_state(state).ok()?;

        Some(Self {
            orchestrator: TradingV2Orchestrator::from_context(submit_context),
            trading_cache: state.trading_cache.clone(),
            retry_producer,
            execution_producer,
            local_hot_submit_tx: state.local_hot_submit_tx.clone(),
            flow_family,
            group_id: match flow_family {
                TradeFlowFamily::StmHot => {
                    std::env::var("TRADING_SUBMIT_STM_HOT_CONSUMER_GROUP_ID")
                        .or_else(|_| std::env::var("TRADING_SUBMIT_HOT_CONSUMER_GROUP_ID"))
                        .unwrap_or_else(|_| "streamfun-trade-submit-stm-hot".to_string())
                }
                TradeFlowFamily::StmCold => {
                    std::env::var("TRADING_SUBMIT_STM_COLD_CONSUMER_GROUP_ID")
                        .or_else(|_| std::env::var("TRADING_SUBMIT_COLD_CONSUMER_GROUP_ID"))
                        .unwrap_or_else(|_| "streamfun-trade-submit-stm-cold".to_string())
                }
                TradeFlowFamily::JupiterManaged => {
                    std::env::var("TRADING_SUBMIT_JUPITER_CONSUMER_GROUP_ID")
                        .unwrap_or_else(|_| "streamfun-trade-submit-jupiter".to_string())
                }
            },
            topics: vec![flow_family.pending_topic().to_string()],
        })
    }
}

pub async fn run_trade_submit_outbox_relay_loop(context: TradeSubmitRelayContext) {
    tracing::info!(
        poll_interval_ms = context.poll_interval.as_millis(),
        max_batch = context.max_batch,
        "Trade submit outbox relay loop started"
    );

    let mut listener = connect_listener().await;

    loop {
        match flush_due_submit_outbox(&context).await {
            Ok(processed) if processed > 0 => continue,
            Ok(_) => {}
            Err(e) => tracing::warn!(error = %e, "Failed reading trade submit outbox batch"),
        }

        if let Some(active_listener) = listener.as_mut() {
            match tokio::time::timeout(context.poll_interval, active_listener.recv()).await {
                Ok(Ok(_)) => continue,
                Ok(Err(e)) => {
                    tracing::warn!(
                        error = %e,
                        "Trade submit outbox listener failed; falling back to polling"
                    );
                    listener = connect_listener().await;
                }
                Err(_) => continue,
            }
        } else {
            tokio::time::sleep(context.poll_interval).await;
            listener = connect_listener().await;
        }
    }
}

pub async fn run_trade_submit_consumer_loop(context: TradeSubmitConsumerContext) {
    let config = RedpandaConfig::from_env();
    let consumer = match TradeSubmitRequestedConsumer::new(
        &config,
        &TradeSubmitRequestedConsumerConfig {
            group_id: context.group_id.clone(),
            topics: context.topics.clone(),
            ..TradeSubmitRequestedConsumerConfig::default()
        },
    ) {
        Ok(consumer) => consumer,
        Err(error) => {
            tracing::error!(
                error = %error,
                flow_family = context.flow_family.as_str(),
                "Failed to initialize trade submit consumer"
            );
            return;
        }
    };

    tracing::info!(
        flow_family = context.flow_family.as_str(),
        group_id = %context.group_id,
        concurrency = broker_submit_concurrency(context.flow_family),
        "Trade submit consumer loop started"
    );

    let _ = consumer
        .consume_parallel(
            broker_submit_concurrency(context.flow_family),
            move |event| {
                let context = context.clone();
                async move { process_submit_requested_event(&context, event, false).await }
            },
        )
        .await;
}

pub fn create_local_hot_submit_channel() -> (
    mpsc::Sender<TradeSubmitRequestedEvent>,
    mpsc::Receiver<TradeSubmitRequestedEvent>,
) {
    mpsc::channel(local_hot_submit_channel_capacity())
}

pub async fn run_local_hot_submit_loop(
    context: TradeSubmitConsumerContext,
    mut receiver: mpsc::Receiver<TradeSubmitRequestedEvent>,
) {
    let build_concurrency = local_hot_build_concurrency();
    let broadcast_concurrency = local_hot_broadcast_concurrency();
    let build_permits = Arc::new(Semaphore::new(build_concurrency));
    let broadcast_permits = Arc::new(Semaphore::new(broadcast_concurrency));
    let fair_scheduling = local_hot_submit_fair_scheduling_enabled();
    let per_user_concurrency = local_hot_submit_per_user_concurrency();
    let per_user_permits: Arc<Mutex<HashMap<Uuid, Arc<Semaphore>>>> =
        Arc::new(Mutex::new(HashMap::new()));

    tracing::info!(
        flow_family = context.flow_family.as_str(),
        build_concurrency = build_concurrency,
        broadcast_concurrency = broadcast_concurrency,
        fair_scheduling = fair_scheduling,
        per_user_concurrency = per_user_concurrency,
        "Local hot trade submit loop started"
    );

    while let Some(event) = receiver.recv().await {
        let context = context.clone();
        if fair_scheduling {
            let build_permits = build_permits.clone();
            let broadcast_permits = broadcast_permits.clone();
            let per_user_permits = per_user_permits.clone();
            tokio::spawn(async move {
                let user_permit_pool = {
                    let mut guard = per_user_permits
                        .lock()
                        .expect("local hot submit per-user permit map poisoned");
                    guard
                        .entry(event.user_id)
                        .or_insert_with(|| Arc::new(Semaphore::new(per_user_concurrency)))
                        .clone()
                };

                let Ok(user_permit) = user_permit_pool.acquire_owned().await else {
                    return;
                };
                let _user_permit = user_permit;
                if let Err(error) = process_local_hot_submit_event_staged(
                    &context,
                    event,
                    build_permits,
                    broadcast_permits,
                    true,
                )
                .await
                {
                    tracing::warn!(error = %error, "Local hot submit event failed");
                }
            });
        } else {
            let build_permits = build_permits.clone();
            let broadcast_permits = broadcast_permits.clone();
            tokio::spawn(async move {
                if let Err(error) = process_local_hot_submit_event_staged(
                    &context,
                    event,
                    build_permits,
                    broadcast_permits,
                    true,
                )
                .await
                {
                    tracing::warn!(error = %error, "Local hot submit event failed");
                }
            });
        }
    }
}

async fn process_submit_requested_event(
    context: &TradeSubmitConsumerContext,
    event: TradeSubmitRequestedEvent,
    claim_already_acquired: bool,
) -> anyhow::Result<()> {
    if event.resolved_flow_family() != context.flow_family {
        return Ok(());
    }

    if !event.has_required_create_order() {
        return reject_invalid_submit_requested_event(
            context,
            &event,
            "missing_create_order",
            "Trade submit event missing create_order payload for attempt 0",
        )
        .await;
    }

    if !ensure_submit_claim(
        context,
        &event,
        claim_already_acquired,
        "Skipping duplicate trade submit event after existing claim",
    )
    .await
    {
        return Ok(());
    }

    if context.flow_family == TradeFlowFamily::StmHot
        && broker_hot_consumer_forwarding_enabled()
        && try_forward_hot_broker_event(context, &event)
    {
        return Ok(());
    }

    let queue_wait_ms = Utc::now()
        .timestamp_millis()
        .saturating_sub(event.enqueued_at_ms)
        .max(0) as u64;
    let submit_started_at_ms = Utc::now().timestamp_millis();
    trading_lifecycle_metrics().record_submit_source(&event.submit_source);
    trading_lifecycle_metrics().record_trade_queue_wait_ms(queue_wait_ms);
    trading_lifecycle_metrics().record_stage_latency_ms("v2", "ack_to_submit_start", queue_wait_ms);
    trade_latency::update_v2_order_trace(
        context.trading_cache.as_deref(),
        &event.order_id.to_string(),
        |trace| {
            trace.order_id = Some(event.order_id.to_string());
            trace.token_mint = Some(event.token_mint.clone());
            trace.submit_started_at_ms = Some(submit_started_at_ms);
            trace.submit_source = Some(event.submit_source.clone());
        },
    )
    .await;

    publish_execution_event(
        &context.execution_producer,
        &event,
        "started",
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        Some(queue_wait_ms),
        crate::services::trading_v2_core::SwapStageLatencies::default(),
    )
    .await?;

    let request = QueuedSwapExecutionRequest {
        order_id: event.order_id,
        user_id: event.user_id,
        server_wallet_id: event.server_wallet_id.clone(),
        server_wallet_address: event.server_wallet_address.clone(),
        priority_fee: event.priority_fee,
        allow_server_reroute: event.allow_server_reroute,
        enqueued_at_ms: event.enqueued_at_ms,
        create_order: event.create_order.clone(),
    };

    match context.orchestrator.execute_queued_swap(request).await {
        Ok(outcome) => {
            handle_queued_swap_outcome(
                context,
                &event,
                submit_started_at_ms,
                queue_wait_ms,
                outcome,
            )
            .await
        }
        Err(error) => {
            let error_message = error.to_string();
            let retryable = event.attempt < 2;
            publish_execution_event(
                &context.execution_producer,
                &event,
                if retryable {
                    "retry_scheduled"
                } else {
                    "failed"
                },
                None,
                event
                    .create_order
                    .as_ref()
                    .and_then(|value| value.expected_out.map(|raw| raw.to_string())),
                None,
                Some(2),
                None,
                None,
                None,
                Some("submit_worker_error".to_string()),
                Some(error_message.clone()),
                Some(retryable),
                Some(queue_wait_ms),
                crate::services::trading_v2_core::SwapStageLatencies::default(),
            )
            .await?;

            if retryable {
                let retry_event = TradeSubmitRequestedEvent {
                    attempt: event.attempt + 1,
                    enqueued_at_ms: Utc::now().timestamp_millis(),
                    submit_source: "retry".to_string(),
                    ..event
                };
                if let Some(trading_cache) = context.trading_cache.as_deref() {
                    let _ = trading_cache
                        .release_trade_submit_claim(&retry_event.order_id.to_string())
                        .await;
                }
                context.retry_producer.send(&retry_event).await?;
                return Ok(());
            }

            let _ = context
                .orchestrator
                .fail_queued_order(
                    event.order_id,
                    event.create_order.as_ref(),
                    "submit_worker_error".to_string(),
                    false,
                    error_message,
                )
                .await;
            Ok(())
        }
    }
}

async fn process_local_hot_submit_event_staged(
    context: &TradeSubmitConsumerContext,
    event: TradeSubmitRequestedEvent,
    build_permits: Arc<Semaphore>,
    broadcast_permits: Arc<Semaphore>,
    claim_already_acquired: bool,
) -> anyhow::Result<()> {
    if event.resolved_flow_family() != context.flow_family {
        return Ok(());
    }

    if !event.has_required_create_order() {
        return reject_invalid_submit_requested_event(
            context,
            &event,
            "missing_create_order",
            "Local hot submit event missing create_order payload for attempt 0",
        )
        .await;
    }

    if !ensure_submit_claim(
        context,
        &event,
        claim_already_acquired,
        "Skipping duplicate local hot trade submit event after existing claim",
    )
    .await
    {
        return Ok(());
    }

    let queue_wait_ms = Utc::now()
        .timestamp_millis()
        .saturating_sub(event.enqueued_at_ms)
        .max(0) as u64;
    let submit_started_at_ms = Utc::now().timestamp_millis();
    trading_lifecycle_metrics().record_submit_source(&event.submit_source);
    trading_lifecycle_metrics().record_trade_queue_wait_ms(queue_wait_ms);
    trading_lifecycle_metrics().record_stage_latency_ms("v2", "ack_to_submit_start", queue_wait_ms);
    trade_latency::update_v2_order_trace(
        context.trading_cache.as_deref(),
        &event.order_id.to_string(),
        |trace| {
            trace.order_id = Some(event.order_id.to_string());
            trace.token_mint = Some(event.token_mint.clone());
            trace.submit_started_at_ms = Some(submit_started_at_ms);
            trace.submit_source = Some(event.submit_source.clone());
        },
    )
    .await;

    publish_execution_event(
        &context.execution_producer,
        &event,
        "started",
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        Some(queue_wait_ms),
        crate::services::trading_v2_core::SwapStageLatencies::default(),
    )
    .await?;

    let request = QueuedSwapExecutionRequest {
        order_id: event.order_id,
        user_id: event.user_id,
        server_wallet_id: event.server_wallet_id.clone(),
        server_wallet_address: event.server_wallet_address.clone(),
        priority_fee: event.priority_fee,
        allow_server_reroute: event.allow_server_reroute,
        enqueued_at_ms: event.enqueued_at_ms,
        create_order: event.create_order.clone(),
    };

    let stage_sla_ms = local_hot_stage_sla_reject_ms();
    let build_wait_started = Instant::now();
    let build_permit = match tokio::time::timeout(
        Duration::from_millis(stage_sla_ms),
        build_permits.acquire_owned(),
    )
    .await
    {
        Ok(Ok(permit)) => permit,
        Ok(Err(_)) => return Ok(()),
        Err(_) => {
            return reject_hot_stage_wait(
                context,
                &event,
                queue_wait_ms,
                "build_stage_sla_exceeded",
                stage_sla_ms,
            )
            .await;
        }
    };
    let build_queue_wait_ms = build_wait_started.elapsed().as_millis() as u64;
    trading_lifecycle_metrics().record_stage_latency_ms(
        "v2",
        "hot_build_queue_wait",
        build_queue_wait_ms,
    );
    trade_latency::update_v2_order_trace(
        context.trading_cache.as_deref(),
        &event.order_id.to_string(),
        |trace| {
            trace.build_queue_wait_ms = Some(build_queue_wait_ms);
        },
    )
    .await;
    let build_started_at_ms = Utc::now().timestamp_millis();

    let preparation = match context
        .orchestrator
        .prepare_queued_swap_for_submit(request)
        .await
    {
        Ok(preparation) => preparation,
        Err(error) => {
            drop(build_permit);
            return Err(anyhow::Error::new(error));
        }
    };
    drop(build_permit);

    match preparation {
        QueuedSwapPreparationResult::Completed(outcome) => {
            handle_queued_swap_outcome(
                context,
                &event,
                submit_started_at_ms,
                queue_wait_ms,
                outcome,
            )
            .await
        }
        QueuedSwapPreparationResult::Prepared(prepared) => {
            let broadcast_wait_started = Instant::now();
            let broadcast_permit = match tokio::time::timeout(
                Duration::from_millis(stage_sla_ms),
                broadcast_permits.acquire_owned(),
            )
            .await
            {
                Ok(Ok(permit)) => permit,
                Ok(Err(_)) => return Ok(()),
                Err(_) => {
                    return reject_hot_stage_wait(
                        context,
                        &event,
                        queue_wait_ms,
                        "broadcast_stage_sla_exceeded",
                        stage_sla_ms,
                    )
                    .await;
                }
            };
            let broadcast_queue_wait_ms = broadcast_wait_started.elapsed().as_millis() as u64;
            trading_lifecycle_metrics().record_stage_latency_ms(
                "v2",
                "hot_broadcast_queue_wait",
                broadcast_queue_wait_ms,
            );
            trade_latency::update_v2_order_trace(
                context.trading_cache.as_deref(),
                &event.order_id.to_string(),
                |trace| {
                    trace.build_queue_wait_ms = Some(build_queue_wait_ms);
                    trace.broadcast_queue_wait_ms = Some(broadcast_queue_wait_ms);
                },
            )
            .await;
            let broadcast_started_at_ms = Utc::now().timestamp_millis();
            let outcome = match context
                .orchestrator
                .submit_prepared_queued_swap(
                    prepared,
                    submit_started_at_ms,
                    build_started_at_ms,
                    broadcast_started_at_ms,
                )
                .await
            {
                Ok(outcome) => outcome,
                Err(error) => {
                    drop(broadcast_permit);
                    return Err(anyhow::Error::new(error));
                }
            };
            drop(broadcast_permit);
            handle_queued_swap_outcome(
                context,
                &event,
                submit_started_at_ms,
                queue_wait_ms,
                outcome,
            )
            .await
        }
    }
}

async fn handle_queued_swap_outcome(
    context: &TradeSubmitConsumerContext,
    event: &TradeSubmitRequestedEvent,
    submit_started_at_ms: i64,
    queue_wait_ms: u64,
    outcome: crate::services::trading_v2_core::QueuedSwapExecutionOutcome,
) -> anyhow::Result<()> {
    if outcome.response.status == "pending" {
        publish_execution_event(
            &context.execution_producer,
            event,
            "submitted",
            outcome.response.signature,
            Some(outcome.response.expected_out.clone()),
            None,
            Some(2),
            outcome.response.accepted_rail.clone(),
            outcome.response.optimistic_state.clone(),
            outcome.response.jito_accepted_at_ms,
            None,
            None,
            Some(false),
            Some(queue_wait_ms),
            outcome.stage_latencies,
        )
        .await?;
        return Ok(());
    }

    if outcome.response.status == "failed" {
        let build_completed_at_ms = outcome
            .stage_latencies
            .build_latency_ms
            .map(|value| submit_started_at_ms.saturating_add(value as i64));
        let sign_completed_at_ms = outcome.stage_latencies.sign_latency_ms.map(|value| {
            build_completed_at_ms
                .unwrap_or(submit_started_at_ms)
                .saturating_add(value as i64)
        });
        let rpc_sent_at_ms = outcome.stage_latencies.submit_latency_ms.map(|value| {
            sign_completed_at_ms
                .unwrap_or(build_completed_at_ms.unwrap_or(submit_started_at_ms))
                .saturating_add(value as i64)
        });
        trade_latency::update_v2_order_trace(
            context.trading_cache.as_deref(),
            &event.order_id.to_string(),
            |trace| {
                trace.order_id = Some(event.order_id.to_string());
                trace.token_mint = Some(event.token_mint.clone());
                trace.submit_started_at_ms = Some(submit_started_at_ms);
                trace.build_completed_at_ms = build_completed_at_ms;
                trace.sign_completed_at_ms = sign_completed_at_ms;
                trace.rpc_sent_at_ms = rpc_sent_at_ms;
                trace.effective_signer_mode = outcome.response.effective_signer_mode.clone();
                trace.signer_fallback_to_privy = outcome.response.fallback_to_privy;
                trace.signer_fallback_reason = outcome.response.fallback_reason.clone();
                trace.final_status = Some("failed".to_string());
                trace.error_message = outcome.response.error_message.clone();
            },
        )
        .await;
        publish_execution_event(
            &context.execution_producer,
            event,
            "failed",
            outcome.response.signature,
            Some(outcome.response.expected_out.clone()),
            outcome.response.actual_out.clone(),
            Some(2),
            outcome.response.accepted_rail.clone(),
            outcome.response.optimistic_state.clone(),
            outcome.response.jito_accepted_at_ms,
            outcome.response.error_class,
            outcome.response.error_message,
            outcome.response.retryable,
            Some(queue_wait_ms),
            outcome.stage_latencies,
        )
        .await?;
        return Ok(());
    }

    publish_execution_event(
        &context.execution_producer,
        event,
        "skipped",
        outcome.response.signature,
        Some(outcome.response.expected_out.clone()),
        outcome.response.actual_out.clone(),
        None,
        outcome.response.accepted_rail.clone(),
        outcome.response.optimistic_state.clone(),
        outcome.response.jito_accepted_at_ms,
        outcome.response.error_class,
        None,
        outcome.response.retryable,
        Some(queue_wait_ms),
        outcome.stage_latencies,
    )
    .await?;
    Ok(())
}

async fn ensure_submit_claim(
    context: &TradeSubmitConsumerContext,
    event: &TradeSubmitRequestedEvent,
    claim_already_acquired: bool,
    duplicate_log: &'static str,
) -> bool {
    if claim_already_acquired {
        return true;
    }

    let Some(trading_cache) = context.trading_cache.as_deref() else {
        return true;
    };

    let claimed = trading_cache
        .try_acquire_trade_submit_claim(
            &event.order_id.to_string(),
            Duration::from_secs(trade_submit_claim_ttl_secs()),
        )
        .await
        .unwrap_or(true);
    if claimed {
        return true;
    }

    tracing::debug!(
        order_id = %event.order_id,
        submit_source = %event.submit_source,
        "{duplicate_log}"
    );
    false
}

fn try_forward_hot_broker_event(
    context: &TradeSubmitConsumerContext,
    event: &TradeSubmitRequestedEvent,
) -> bool {
    let Some(sender) = context
        .local_hot_submit_tx
        .read()
        .ok()
        .and_then(|guard| guard.as_ref().cloned())
    else {
        return false;
    };

    match sender.try_send(event.clone()) {
        Ok(()) => {
            tracing::debug!(
                order_id = %event.order_id,
                token_mint = %event.token_mint,
                submit_source = %event.submit_source,
                "Forwarded hot broker submit event into local staged executor"
            );
            true
        }
        Err(TrySendError::Full(_)) => {
            tracing::warn!(
                order_id = %event.order_id,
                token_mint = %event.token_mint,
                "Local hot staged executor channel full; processing hot broker event inline"
            );
            false
        }
        Err(TrySendError::Closed(_)) => {
            tracing::warn!(
                order_id = %event.order_id,
                token_mint = %event.token_mint,
                "Local hot staged executor channel closed; processing hot broker event inline"
            );
            false
        }
    }
}

async fn reject_invalid_submit_requested_event(
    context: &TradeSubmitConsumerContext,
    event: &TradeSubmitRequestedEvent,
    error_class: &str,
    error_message: &str,
) -> anyhow::Result<()> {
    tracing::error!(
        order_id = %event.order_id,
        attempt = event.attempt,
        submit_source = %event.submit_source,
        error_class,
        error_message,
        "Rejecting invalid trade submit event"
    );

    let _ = context
        .orchestrator
        .fail_queued_order(
            event.order_id,
            event.create_order.as_ref(),
            error_class.to_string(),
            false,
            error_message.to_string(),
        )
        .await;

    publish_execution_event(
        &context.execution_producer,
        event,
        "failed",
        None,
        event
            .create_order
            .as_ref()
            .and_then(|value| value.expected_out.map(|raw| raw.to_string())),
        None,
        Some(2),
        None,
        None,
        None,
        Some(error_class.to_string()),
        Some(error_message.to_string()),
        Some(false),
        None,
        crate::services::trading_v2_core::SwapStageLatencies::default(),
    )
    .await?;

    Ok(())
}

async fn reject_hot_stage_wait(
    context: &TradeSubmitConsumerContext,
    event: &TradeSubmitRequestedEvent,
    queue_wait_ms: u64,
    reason: &str,
    stage_sla_ms: u64,
) -> anyhow::Result<()> {
    trading_lifecycle_metrics().record_stage_latency_ms("v2", "hot_stage_sla_rejected", 1);
    let error_message = format!("hot stage wait exceeded {}ms ({reason})", stage_sla_ms);
    trade_latency::update_v2_order_trace(
        context.trading_cache.as_deref(),
        &event.order_id.to_string(),
        |trace| {
            trace.sla_rejected_at_ms = Some(Utc::now().timestamp_millis());
            trace.hot_stage_reject_reason = Some(reason.to_string());
            trace.final_status = Some("failed".to_string());
            trace.error_message = Some(error_message.clone());
        },
    )
    .await;
    let _ = context
        .orchestrator
        .fail_queued_order(
            event.order_id,
            event.create_order.as_ref(),
            "hot_stage_sla_reject".to_string(),
            false,
            error_message.clone(),
        )
        .await;
    publish_execution_event(
        &context.execution_producer,
        event,
        "failed",
        None,
        event
            .create_order
            .as_ref()
            .and_then(|value| value.expected_out.map(|raw| raw.to_string())),
        None,
        Some(2),
        None,
        None,
        None,
        Some("hot_stage_sla_reject".to_string()),
        Some(error_message),
        Some(false),
        Some(queue_wait_ms),
        crate::services::trading_v2_core::SwapStageLatencies::default(),
    )
    .await?;
    Ok(())
}

async fn publish_execution_event(
    producer: &TradeExecutionAttemptProducer,
    event: &TradeSubmitRequestedEvent,
    status: &str,
    signature: Option<String>,
    expected_out: Option<String>,
    actual_out: Option<String>,
    lifecycle_seq: Option<u64>,
    accepted_rail: Option<String>,
    optimistic_state: Option<String>,
    jito_accepted_at_ms: Option<i64>,
    error_class: Option<String>,
    error_message: Option<String>,
    retryable: Option<bool>,
    queue_wait_ms: Option<u64>,
    stage_latencies: crate::services::trading_v2_core::SwapStageLatencies,
) -> anyhow::Result<()> {
    producer
        .send(&TradeExecutionAttemptEvent {
            execution_id: Uuid::new_v4(),
            order_id: event.order_id,
            user_id: event.user_id,
            token_mint: event.token_mint.clone(),
            input_mint: event.input_mint.clone(),
            output_mint: event.output_mint.clone(),
            side: event.side.clone(),
            adapter: event.adapter.clone(),
            provider: event.provider.clone(),
            flow_family: event.resolved_flow_family(),
            submit_shard: event.resolved_submit_shard(),
            confirmation_shard: Some(event.resolved_submit_shard()),
            status: status.to_string(),
            lifecycle_seq,
            attempt: event.attempt,
            submit_source: Some(event.submit_source.clone()),
            signature,
            expected_out,
            actual_out,
            quote_id: event
                .create_order
                .as_ref()
                .and_then(|value| value.quote_id.clone()),
            route_fingerprint: event
                .create_order
                .as_ref()
                .and_then(|value| value.route_fingerprint.clone()),
            token_decimals: event
                .create_order
                .as_ref()
                .and_then(|value| value.token_decimals.map(|raw| raw as u8)),
            quote_asset_decimals: event
                .create_order
                .as_ref()
                .map(|value| value.quote_asset_decimals as u8),
            accepted_rail,
            optimistic_state,
            jito_accepted_at_ms,
            error_class,
            error_message,
            retryable,
            unsupported_reason: None,
            queue_wait_ms,
            build_latency_ms: stage_latencies.build_latency_ms,
            sign_latency_ms: stage_latencies.sign_latency_ms,
            submit_latency_ms: stage_latencies.submit_latency_ms,
            created_at_ms: Utc::now().timestamp_millis(),
            create_order: event.create_order.clone(),
        })
        .await
}

async fn connect_listener() -> Option<PgListener> {
    let database_url = get_database_url();
    match PgListener::connect(&database_url).await {
        Ok(mut listener) => match listener.listen(TRADE_OUTBOX_NOTIFY_CHANNEL).await {
            Ok(()) => Some(listener),
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    channel = TRADE_OUTBOX_NOTIFY_CHANNEL,
                    "Failed to subscribe to trade outbox notifications"
                );
                None
            }
        },
        Err(error) => {
            tracing::warn!(error = %error, "Failed to connect trade outbox listener");
            None
        }
    }
}

async fn flush_due_submit_outbox(context: &TradeSubmitRelayContext) -> Result<usize, sqlx::Error> {
    let events = context
        .trade_v2_queries
        .claim_due_outbox_for_topic(
            TRADE_SUBMIT_REQUESTED_OUTBOX_TOPIC,
            context.max_batch,
            chrono::Duration::seconds(outbox_processing_timeout_secs()),
        )
        .await?;
    if events.is_empty() {
        return Ok(0);
    }

    let mut processed = 0usize;
    for outbox in events {
        let submit_requested =
            match serde_json::from_value::<TradeSubmitRequestedEvent>(outbox.payload.clone()) {
                Ok(event) => event,
                Err(error) => {
                    let _ = context
                        .trade_v2_queries
                        .mark_outbox_failed_retry(
                            outbox.id,
                            &format!("Invalid submit requested payload: {error}"),
                            chrono::Duration::seconds(30),
                        )
                        .await;
                    continue;
                }
            };

        match context.producer.send(&submit_requested).await {
            Ok(()) => {
                trade_latency::update_v2_order_trace(
                    context.trading_cache.as_deref(),
                    &submit_requested.order_id.to_string(),
                    |trace| {
                        trace.order_id = Some(submit_requested.order_id.to_string());
                        trace.token_mint = Some(submit_requested.token_mint.clone());
                        trace.submit_relayed_at_ms = Some(Utc::now().timestamp_millis());
                        if trace.submit_source.is_none() {
                            trace.submit_source = Some(submit_requested.submit_source.clone());
                        }
                    },
                )
                .await;
                let relay_lag_ms =
                    (Utc::now() - outbox.created_at).num_milliseconds().max(0) as u64;
                trading_lifecycle_metrics().record_submit_relay_lag_ms(relay_lag_ms);
                trading_lifecycle_metrics().record_stage_latency_ms(
                    "v2",
                    "ack_to_submit_relayed",
                    relay_lag_ms,
                );
                if let Err(error) = context
                    .trade_v2_queries
                    .mark_outbox_published(outbox.id)
                    .await
                {
                    tracing::warn!(
                        error = %error,
                        outbox_id = outbox.id,
                        "Failed to mark trade submit outbox as published"
                    );
                }
                processed += 1;
            }
            Err(error) => {
                let attempts = outbox.publish_attempts.max(0) as i64;
                let retry_secs = (2_i64.pow((attempts as u32).min(5))).max(1).min(60);
                let _ = context
                    .trade_v2_queries
                    .mark_outbox_failed_retry(
                        outbox.id,
                        &error.to_string(),
                        chrono::Duration::seconds(retry_secs),
                    )
                    .await;
            }
        }
    }

    Ok(processed)
}

fn submit_relay_batch_size() -> i64 {
    std::env::var("TRADING_SUBMIT_RELAY_BATCH_SIZE")
        .ok()
        .and_then(|raw| raw.parse::<i64>().ok())
        .unwrap_or(128)
        .max(1)
}

fn submit_relay_poll_ms() -> u64 {
    std::env::var("TRADING_SUBMIT_RELAY_POLL_MS")
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .unwrap_or(250)
        .max(25)
}

fn trade_submit_claim_ttl_secs() -> u64 {
    std::env::var("TRADING_SUBMIT_CLAIM_TTL_SECS")
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .unwrap_or(15)
        .clamp(5, 120)
}

fn local_hot_submit_channel_capacity() -> usize {
    std::env::var("TRADING_LOCAL_HOT_SUBMIT_CHANNEL_CAPACITY")
        .ok()
        .and_then(|raw| raw.parse::<usize>().ok())
        .unwrap_or(1024)
        .max(32)
}

fn local_hot_submit_concurrency() -> usize {
    std::env::var("TRADING_LOCAL_HOT_SUBMIT_CONCURRENCY")
        .ok()
        .and_then(|raw| raw.parse::<usize>().ok())
        .unwrap_or(runtime_config().trading_queue.submit_hot_concurrency)
        .max(1)
}

fn local_hot_build_concurrency() -> usize {
    std::env::var("TRADING_LOCAL_HOT_BUILD_CONCURRENCY")
        .ok()
        .and_then(|raw| raw.parse::<usize>().ok())
        .unwrap_or_else(local_hot_submit_concurrency)
        .max(1)
}

fn local_hot_broadcast_concurrency() -> usize {
    std::env::var("TRADING_LOCAL_HOT_BROADCAST_CONCURRENCY")
        .ok()
        .and_then(|raw| raw.parse::<usize>().ok())
        .unwrap_or_else(local_hot_submit_concurrency)
        .max(1)
}

fn local_hot_submit_fair_scheduling_enabled() -> bool {
    std::env::var("TRADING_LOCAL_HOT_SUBMIT_FAIR_SCHEDULING")
        .map(|raw| !raw.eq_ignore_ascii_case("false"))
        .unwrap_or(true)
}

fn local_hot_submit_per_user_concurrency() -> usize {
    std::env::var("TRADING_LOCAL_HOT_SUBMIT_PER_USER_CONCURRENCY")
        .ok()
        .and_then(|raw| raw.parse::<usize>().ok())
        .unwrap_or(1)
        .max(1)
}

fn local_hot_stage_sla_reject_ms() -> u64 {
    std::env::var("TRADING_LOCAL_HOT_STAGE_SLA_REJECT_MS")
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .unwrap_or(1_500)
        .max(100)
}

fn broker_submit_concurrency(flow_family: TradeFlowFamily) -> usize {
    let (env_name, default) = match flow_family {
        TradeFlowFamily::StmHot => (
            "TRADE_SUBMIT_QUEUE_STM_HOT_CONCURRENCY",
            runtime_config().trading_queue.submit_hot_concurrency,
        ),
        TradeFlowFamily::StmCold => (
            "TRADE_SUBMIT_QUEUE_STM_COLD_CONCURRENCY",
            runtime_config().trading_queue.submit_cold_concurrency,
        ),
        TradeFlowFamily::JupiterManaged => (
            "TRADE_SUBMIT_QUEUE_JUPITER_CONCURRENCY",
            runtime_config().trading_queue.submit_hot_concurrency,
        ),
    };

    std::env::var(env_name)
        .ok()
        .and_then(|raw| raw.parse::<usize>().ok())
        .unwrap_or(default)
        .max(1)
}

pub fn redpanda_submit_enabled() -> bool {
    std::env::var("TRADING_REDPANDA_ENABLED")
        .map(|value| value.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

fn outbox_processing_timeout_secs() -> i64 {
    std::env::var("TRADING_OUTBOX_PROCESSING_TIMEOUT_SECS")
        .ok()
        .and_then(|raw| raw.parse::<i64>().ok())
        .unwrap_or(30)
        .clamp(5, 300)
}

fn broker_hot_consumer_forwarding_enabled() -> bool {
    std::env::var("TRADING_BROKER_HOT_FORWARDING_ENABLED")
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(!Environment::from_env().is_local())
}
