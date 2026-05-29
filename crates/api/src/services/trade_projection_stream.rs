use std::collections::HashMap;
use std::str::FromStr;
use std::time::{Duration as StdDuration, Instant};

use anyhow::Result;
use cache::TradingCache;
use db::{
    CreateTradeOrderV2Params, ProjectTradeOrderTransitionParams, TradeOrderV2, TradeV2Queries,
};
use rust_decimal::Decimal;
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use trading_stream::{
    QueuedTradeOrderCreatePayload, RedpandaConfig, TradeCompletedConsumer,
    TradeCompletedConsumerConfig, TradeCompletedEvent, TradeExecutionAttemptConsumer,
    TradeExecutionAttemptConsumerConfig, TradeExecutionAttemptEvent, TradeFlowFamily,
    TradeSubmitRequestedConsumer, TradeSubmitRequestedConsumerConfig, TradeSubmitRequestedEvent,
};

use crate::metrics::trading_lifecycle_metrics;
use crate::services::{trade_latency, trade_lifecycle};
use crate::state::AppState;

#[derive(Clone)]
pub struct TradeProjectionContext {
    trade_v2_queries: TradeV2Queries,
    trading_cache: Option<Arc<TradingCache>>,
    writer_limits: ProjectionWriterLimits,
}

#[derive(Clone)]
struct ProjectionWriterLimits {
    stm_hot: Arc<Semaphore>,
    stm_cold: Arc<Semaphore>,
    jupiter: Arc<Semaphore>,
}

impl ProjectionWriterLimits {
    fn from_env() -> Self {
        Self {
            stm_hot: Arc::new(Semaphore::new(projection_writer_concurrency(
                "TRADING_PROJECTION_STM_HOT_DB_CONCURRENCY",
                4,
            ))),
            stm_cold: Arc::new(Semaphore::new(projection_writer_concurrency(
                "TRADING_PROJECTION_STM_COLD_DB_CONCURRENCY",
                4,
            ))),
            jupiter: Arc::new(Semaphore::new(projection_writer_concurrency(
                "TRADING_PROJECTION_JUPITER_DB_CONCURRENCY",
                4,
            ))),
        }
    }

    fn semaphore(&self, flow_family: TradeFlowFamily) -> Arc<Semaphore> {
        match flow_family {
            TradeFlowFamily::StmHot => self.stm_hot.clone(),
            TradeFlowFamily::StmCold => self.stm_cold.clone(),
            TradeFlowFamily::JupiterManaged => self.jupiter.clone(),
        }
    }
}

impl TradeProjectionContext {
    pub fn from_state(state: &AppState) -> Option<Self> {
        if !projection_enabled() || !redpanda_enabled() {
            return None;
        }

        Some(Self {
            trade_v2_queries: TradeV2Queries::new(state.db_manager.write_pool().clone()),
            trading_cache: state.trading_cache.clone(),
            writer_limits: ProjectionWriterLimits::from_env(),
        })
    }
}

pub async fn run_trade_projection_pending_loop(context: TradeProjectionContext) {
    let config = RedpandaConfig::from_env();
    let consumer = match TradeSubmitRequestedConsumer::new(
        &config,
        &TradeSubmitRequestedConsumerConfig {
            group_id: std::env::var("TRADING_PROJECTION_PENDING_GROUP_ID")
                .unwrap_or_else(|_| "streamfun-trade-projection-pending".to_string()),
            ..TradeSubmitRequestedConsumerConfig::default()
        },
    ) {
        Ok(consumer) => consumer,
        Err(error) => {
            tracing::error!(error = %error, "Failed to initialize pending projection consumer");
            return;
        }
    };

    tracing::info!(
        batch_size = projection_batch_size(),
        flush_interval_ms = projection_flush_interval_ms(),
        "Trade pending projection loop started"
    );
    loop {
        let events = match consumer
            .consume_batch(
                projection_batch_size(),
                StdDuration::from_millis(projection_flush_interval_ms()),
            )
            .await
        {
            Ok(events) => events,
            Err(error) => {
                tracing::error!(error = %error, "Failed to consume pending projection batch");
                return;
            }
        };
        if events.is_empty() {
            continue;
        }

        if let Err(error) = project_submit_requested_batch(&context, events).await {
            tracing::error!(error = %error, "Pending projection batch failed");
            return;
        }
        if let Err(error) = consumer.commit().await {
            tracing::error!(error = %error, "Failed to commit pending projection batch");
            return;
        }
    }
}

pub async fn run_trade_projection_execution_loop(context: TradeProjectionContext) {
    let config = RedpandaConfig::from_env();
    let consumer = match TradeExecutionAttemptConsumer::new(
        &config,
        &TradeExecutionAttemptConsumerConfig {
            group_id: std::env::var("TRADING_PROJECTION_EXECUTION_GROUP_ID")
                .unwrap_or_else(|_| "streamfun-trade-projection-execution".to_string()),
            ..TradeExecutionAttemptConsumerConfig::default()
        },
    ) {
        Ok(consumer) => consumer,
        Err(error) => {
            tracing::error!(error = %error, "Failed to initialize execution projection consumer");
            return;
        }
    };

    tracing::info!(
        batch_size = projection_batch_size(),
        flush_interval_ms = projection_flush_interval_ms(),
        "Trade execution projection loop started"
    );
    loop {
        let events = match consumer
            .consume_batch(
                projection_batch_size(),
                StdDuration::from_millis(projection_flush_interval_ms()),
            )
            .await
        {
            Ok(events) => events,
            Err(error) => {
                tracing::error!(error = %error, "Failed to consume execution projection batch");
                return;
            }
        };
        if events.is_empty() {
            continue;
        }

        if let Err(error) = project_execution_attempt_batch(&context, events).await {
            tracing::error!(error = %error, "Execution projection batch failed");
            return;
        }
        if let Err(error) = consumer.commit().await {
            tracing::error!(error = %error, "Failed to commit execution projection batch");
            return;
        }
    }
}

pub async fn run_trade_projection_completed_loop(context: TradeProjectionContext) {
    let config = RedpandaConfig::from_env();
    let consumer = match TradeCompletedConsumer::new(
        &config,
        &TradeCompletedConsumerConfig {
            group_id: std::env::var("TRADING_PROJECTION_COMPLETED_GROUP_ID")
                .unwrap_or_else(|_| "streamfun-trade-projection-completed".to_string()),
            ..TradeCompletedConsumerConfig::default()
        },
    ) {
        Ok(consumer) => consumer,
        Err(error) => {
            tracing::error!(error = %error, "Failed to initialize completed projection consumer");
            return;
        }
    };

    tracing::info!(
        batch_size = projection_batch_size(),
        flush_interval_ms = projection_flush_interval_ms(),
        "Trade completed projection loop started"
    );
    loop {
        let events = match consumer
            .consume_batch(
                projection_batch_size(),
                StdDuration::from_millis(projection_flush_interval_ms()),
            )
            .await
        {
            Ok(events) => events,
            Err(error) => {
                tracing::error!(error = %error, "Failed to consume completed projection batch");
                return;
            }
        };
        if events.is_empty() {
            continue;
        }

        if let Err(error) = project_completed_trade_batch(&context, events).await {
            tracing::error!(error = %error, "Completed projection batch failed");
            return;
        }
        if let Err(error) = consumer.commit().await {
            tracing::error!(error = %error, "Failed to commit completed projection batch");
            return;
        }
    }
}

async fn project_submit_requested(
    context: &TradeProjectionContext,
    event: TradeSubmitRequestedEvent,
) -> Result<()> {
    let Some(create_order) = required_create_order_payload(&event)? else {
        return Ok(());
    };

    let _ = context
        .trade_v2_queries
        .project_create_order_with_event_and_outbox(
            create_params_from_payload(create_order),
            json!({"state": "queued"}),
            "trade.order.lifecycle",
            queued_outbox_payload(create_order, event.created_at_ms),
        )
        .await?;

    Ok(())
}

async fn project_submit_requested_batch(
    context: &TradeProjectionContext,
    events: Vec<TradeSubmitRequestedEvent>,
) -> Result<()> {
    run_grouped_family_batch(
        context,
        group_submit_events_by_family(events),
        "projection_pending",
        |context, family, batch| async move {
            apply_submit_requested_family_batch(context, family, batch).await
        },
    )
    .await
}

async fn project_execution_attempt(
    context: &TradeProjectionContext,
    event: TradeExecutionAttemptEvent,
) -> Result<()> {
    match event.status.as_str() {
        "started" | "skipped" => return Ok(()),
        _ => {}
    }

    ensure_order_exists(
        context,
        event.create_order.as_ref(),
        event.created_at_ms,
        "queued",
        1,
        None,
    )
    .await?;

    let Some(current) = context.trade_v2_queries.get_order(event.order_id).await? else {
        return Ok(());
    };

    let maybe_params = match event.status.as_str() {
        "submitted" => Some(ProjectTradeOrderTransitionParams {
            order_id: event.order_id,
            lifecycle_seq: event.lifecycle_seq.unwrap_or(2) as i64,
            to_status: "pending".to_string(),
            event_type: "trade.pending".to_string(),
            signature: event.signature.clone(),
            expected_out: event
                .expected_out
                .as_deref()
                .and_then(parse_raw_decimal_opt)
                .or(current.expected_out),
            actual_out: None,
            error_class: None,
            retryable: None,
            unsupported_reason: None,
            error_message: None,
            payload: json!({
                "state": "pending",
                "signature": event.signature.clone(),
                "expected_out": event.expected_out.clone(),
                "accepted_rail": event.accepted_rail.clone(),
                "optimistic_state": event.optimistic_state.clone(),
                "jito_accepted_at_ms": event.jito_accepted_at_ms,
            }),
            confirmed_at_ms: None,
        }),
        "failed" => Some(ProjectTradeOrderTransitionParams {
            order_id: event.order_id,
            lifecycle_seq: event.lifecycle_seq.unwrap_or(2) as i64,
            to_status: "failed".to_string(),
            event_type: "trade.failed".to_string(),
            signature: event.signature.clone(),
            expected_out: event
                .expected_out
                .as_deref()
                .and_then(parse_raw_decimal_opt)
                .or(current.expected_out),
            actual_out: None,
            error_class: event.error_class.clone(),
            retryable: event.retryable,
            unsupported_reason: event.unsupported_reason.clone(),
            error_message: event.error_message.clone(),
            payload: json!({
                "state": "failed",
                "signature": event.signature.clone(),
                "error_message": event.error_message.clone(),
                "accepted_rail": event.accepted_rail.clone(),
                "optimistic_state": event.optimistic_state.clone(),
                "jito_accepted_at_ms": event.jito_accepted_at_ms,
            }),
            confirmed_at_ms: None,
        }),
        "retry_scheduled" => Some(ProjectTradeOrderTransitionParams {
            order_id: event.order_id,
            lifecycle_seq: event.lifecycle_seq.unwrap_or(2) as i64,
            to_status: "queued".to_string(),
            event_type: "trade.retry_scheduled".to_string(),
            signature: None,
            expected_out: current.expected_out,
            actual_out: None,
            error_class: event.error_class.clone(),
            retryable: event.retryable.or(Some(true)),
            unsupported_reason: event.unsupported_reason.clone(),
            error_message: event.error_message.clone(),
            payload: json!({
                "state": "queued",
                "retryable": event.retryable.or(Some(true)),
                "error_message": event.error_message,
            }),
            confirmed_at_ms: None,
        }),
        _ => None,
    };

    let Some(params) = maybe_params else {
        return Ok(());
    };

    let _ = context
        .trade_v2_queries
        .project_transition_order_with_event_and_outbox(
            params,
            "trade.order.lifecycle",
            execution_outbox_payload(&current, &event),
        )
        .await?;

    Ok(())
}

async fn project_execution_attempt_batch(
    context: &TradeProjectionContext,
    events: Vec<TradeExecutionAttemptEvent>,
) -> Result<()> {
    run_grouped_family_batch(
        context,
        group_execution_events_by_family(events),
        "projection_execution",
        |context, family, batch| async move {
            apply_execution_attempt_family_batch(context, family, batch).await
        },
    )
    .await
}

async fn project_completed_trade(
    context: &TradeProjectionContext,
    event: TradeCompletedEvent,
) -> Result<()> {
    ensure_order_exists(
        context,
        event.create_order.as_ref(),
        event.created_at_ms,
        "pending",
        2,
        event.signature.as_deref(),
    )
    .await?;

    let Some(current) = context.trade_v2_queries.get_order(event.order_id).await? else {
        return Ok(());
    };

    let event_type = if event.status == "confirmed" {
        "trade.confirmed"
    } else {
        "trade.failed"
    };

    let _ = context
        .trade_v2_queries
        .project_transition_order_with_event_and_outbox(
            ProjectTradeOrderTransitionParams {
                order_id: event.order_id,
                lifecycle_seq: event.lifecycle_seq as i64,
                to_status: event.status.clone(),
                event_type: event_type.to_string(),
                signature: event.signature.clone(),
                expected_out: event
                    .expected_out
                    .as_deref()
                    .and_then(parse_raw_decimal_opt)
                    .or(current.expected_out),
                actual_out: event.actual_out.as_deref().and_then(parse_raw_decimal_opt),
                error_class: event.error_class.clone(),
                retryable: event.retryable,
                unsupported_reason: event.unsupported_reason.clone(),
                error_message: event.error_message.clone(),
                payload: json!({
                    "state": event.status.clone(),
                    "signature": event.signature.clone(),
                    "actual_out": event.actual_out.clone(),
                    "error_message": event.error_message.clone(),
                    "accepted_rail": event.accepted_rail.clone(),
                    "optimistic_state": event.optimistic_state.clone(),
                    "jito_accepted_at_ms": event.jito_accepted_at_ms,
                }),
                confirmed_at_ms: event.confirmed_at_ms,
            },
            "trade.order.lifecycle",
            completed_outbox_payload(&current, &event),
        )
        .await?;

    let applied_at_ms = chrono::Utc::now().timestamp_millis();
    let order_id = event.order_id.to_string();
    if let Some(trading_cache) = context.trading_cache.as_deref() {
        trade_lifecycle::delete_terminal_trade_payloads(
            trading_cache,
            &order_id,
            event.signature.as_deref(),
        )
        .await;

        trade_latency::update_v2_order_trace(Some(trading_cache), &order_id, |trace| {
            trace.completed_projection_applied_at_ms = Some(applied_at_ms);
            trace.final_status = Some(event.status.clone());
            trace.error_message = event.error_message.clone();
            trace.confirmed_source = Some("completed_projection".to_string());
            if event.status == "confirmed" {
                trace.order_confirmed_at_ms = Some(applied_at_ms);
            }
        })
        .await;
        if let Some(signature) = event.signature.as_deref() {
            trade_latency::mirror_v2_order_trace_to_signature(
                Some(trading_cache),
                &order_id,
                signature,
            )
            .await;
        }

        if let Ok(Some(trace)) = trading_cache
            .get_trade_latency_trace(&trade_latency::v2_order_trace_key(&order_id))
            .await
        {
            if let Some(confirmation_detected_at_ms) = trace.confirmation_detected_at_ms {
                let lag_ms = applied_at_ms
                    .saturating_sub(confirmation_detected_at_ms)
                    .max(0) as u64;
                trading_lifecycle_metrics().record_stage_latency_ms(
                    "v2",
                    "confirmation_detected_to_completed_projection",
                    lag_ms,
                );
            }
        }
    }

    match event.status.as_str() {
        "confirmed" => {
            trading_lifecycle_metrics().record_lifecycle_transition("pending", "confirmed")
        }
        "failed" => trading_lifecycle_metrics().record_lifecycle_transition("pending", "failed"),
        _ => {}
    }

    Ok(())
}

async fn project_completed_trade_batch(
    context: &TradeProjectionContext,
    events: Vec<TradeCompletedEvent>,
) -> Result<()> {
    run_grouped_family_batch(
        context,
        group_completed_events_by_family(events),
        "projection_completed",
        |context, family, batch| async move {
            apply_completed_trade_family_batch(context, family, batch).await
        },
    )
    .await
}

async fn run_grouped_family_batch<T, F, Fut>(
    context: &TradeProjectionContext,
    groups: HashMap<TradeFlowFamily, Vec<T>>,
    pipeline: &'static str,
    handler: F,
) -> Result<()>
where
    T: Send + 'static,
    F: Fn(TradeProjectionContext, TradeFlowFamily, Vec<T>) -> Fut + Clone + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<()>> + Send + 'static,
{
    let mut tasks = JoinSet::new();
    for (family, batch) in groups {
        if batch.is_empty() {
            continue;
        }
        let context = context.clone();
        let handler = handler.clone();
        tasks.spawn(async move {
            let semaphore = context.writer_limits.semaphore(family);
            let _permit = semaphore
                .acquire_owned()
                .await
                .map_err(|_| anyhow::anyhow!("projection writer semaphore closed"))?;
            let started_at = Instant::now();
            let batch_len = batch.len();
            let result = handler(context.clone(), family, batch).await;
            let elapsed_ms = started_at.elapsed().as_millis() as u64;
            trading_lifecycle_metrics().record_projection_batch(
                pipeline,
                family.as_str(),
                batch_len as u64,
                elapsed_ms,
            );
            result
        });
    }

    while let Some(result) = tasks.join_next().await {
        result??;
    }

    Ok(())
}

fn group_submit_events_by_family(
    events: Vec<TradeSubmitRequestedEvent>,
) -> HashMap<TradeFlowFamily, Vec<TradeSubmitRequestedEvent>> {
    let mut grouped = HashMap::new();
    for event in events {
        grouped
            .entry(event.resolved_flow_family())
            .or_insert_with(Vec::new)
            .push(event);
    }
    grouped
}

fn group_execution_events_by_family(
    events: Vec<TradeExecutionAttemptEvent>,
) -> HashMap<TradeFlowFamily, Vec<TradeExecutionAttemptEvent>> {
    let mut grouped = HashMap::new();
    for event in events {
        grouped
            .entry(event.flow_family)
            .or_insert_with(Vec::new)
            .push(event);
    }
    grouped
}

fn group_completed_events_by_family(
    events: Vec<TradeCompletedEvent>,
) -> HashMap<TradeFlowFamily, Vec<TradeCompletedEvent>> {
    let mut grouped = HashMap::new();
    for event in events {
        grouped
            .entry(event.flow_family)
            .or_insert_with(Vec::new)
            .push(event);
    }
    grouped
}

async fn apply_submit_requested_family_batch(
    context: TradeProjectionContext,
    family: TradeFlowFamily,
    batch: Vec<TradeSubmitRequestedEvent>,
) -> Result<()> {
    let mut entries = Vec::new();
    for event in &batch {
        let Some(create_order) = required_create_order_payload(event)? else {
            continue;
        };
        entries.push((
            create_params_from_payload(create_order),
            json!({"state": "queued"}),
            "trade.order.lifecycle".to_string(),
            queued_outbox_payload(create_order, event.created_at_ms),
        ));
    }

    match context
        .trade_v2_queries
        .project_create_orders_with_event_and_outbox_batch(entries)
        .await
    {
        Ok(_) => Ok(()),
        Err(error) => {
            tracing::warn!(error = %error, flow_family = family.as_str(), "Pending projection batch failed; retrying per-event");
            for event in batch {
                project_submit_requested(&context, event).await?;
            }
            Ok(())
        }
    }
}

async fn apply_execution_attempt_family_batch(
    context: TradeProjectionContext,
    family: TradeFlowFamily,
    batch: Vec<TradeExecutionAttemptEvent>,
) -> Result<()> {
    let mut transition_entries = Vec::new();
    for event in &batch {
        match event.status.as_str() {
            "started" | "skipped" => continue,
            _ => {}
        }

        ensure_order_exists(
            &context,
            event.create_order.as_ref(),
            event.created_at_ms,
            "queued",
            1,
            None,
        )
        .await?;

        let Some(current) = context.trade_v2_queries.get_order(event.order_id).await? else {
            continue;
        };

        let maybe_params = match event.status.as_str() {
            "submitted" => Some(ProjectTradeOrderTransitionParams {
                order_id: event.order_id,
                lifecycle_seq: event.lifecycle_seq.unwrap_or(2) as i64,
                to_status: "pending".to_string(),
                event_type: "trade.pending".to_string(),
                signature: event.signature.clone(),
                expected_out: event
                    .expected_out
                    .as_deref()
                    .and_then(parse_raw_decimal_opt)
                    .or(current.expected_out),
                actual_out: None,
                error_class: None,
                retryable: None,
                unsupported_reason: None,
                error_message: None,
                payload: json!({
                    "state": "pending",
                    "signature": event.signature.clone(),
                    "expected_out": event.expected_out.clone(),
                    "accepted_rail": event.accepted_rail.clone(),
                    "optimistic_state": event.optimistic_state.clone(),
                    "jito_accepted_at_ms": event.jito_accepted_at_ms,
                }),
                confirmed_at_ms: None,
            }),
            "failed" => Some(ProjectTradeOrderTransitionParams {
                order_id: event.order_id,
                lifecycle_seq: event.lifecycle_seq.unwrap_or(2) as i64,
                to_status: "failed".to_string(),
                event_type: "trade.failed".to_string(),
                signature: event.signature.clone(),
                expected_out: event
                    .expected_out
                    .as_deref()
                    .and_then(parse_raw_decimal_opt)
                    .or(current.expected_out),
                actual_out: None,
                error_class: event.error_class.clone(),
                retryable: event.retryable,
                unsupported_reason: event.unsupported_reason.clone(),
                error_message: event.error_message.clone(),
                payload: json!({
                    "state": "failed",
                    "signature": event.signature.clone(),
                    "error_message": event.error_message.clone(),
                    "accepted_rail": event.accepted_rail.clone(),
                    "optimistic_state": event.optimistic_state.clone(),
                    "jito_accepted_at_ms": event.jito_accepted_at_ms,
                }),
                confirmed_at_ms: None,
            }),
            "retry_scheduled" => Some(ProjectTradeOrderTransitionParams {
                order_id: event.order_id,
                lifecycle_seq: event.lifecycle_seq.unwrap_or(2) as i64,
                to_status: "queued".to_string(),
                event_type: "trade.retry_scheduled".to_string(),
                signature: None,
                expected_out: current.expected_out,
                actual_out: None,
                error_class: event.error_class.clone(),
                retryable: event.retryable.or(Some(true)),
                unsupported_reason: event.unsupported_reason.clone(),
                error_message: event.error_message.clone(),
                payload: json!({
                    "state": "queued",
                    "retryable": event.retryable.or(Some(true)),
                    "error_message": event.error_message,
                }),
                confirmed_at_ms: None,
            }),
            _ => None,
        };

        if let Some(params) = maybe_params {
            transition_entries.push((
                params,
                "trade.order.lifecycle".to_string(),
                execution_outbox_payload(&current, event),
            ));
        }
    }

    match context
        .trade_v2_queries
        .project_transition_orders_with_event_and_outbox_batch(transition_entries)
        .await
    {
        Ok(_) => Ok(()),
        Err(error) => {
            tracing::warn!(error = %error, flow_family = family.as_str(), "Execution projection batch failed; retrying per-event");
            for event in batch {
                project_execution_attempt(&context, event).await?;
            }
            Ok(())
        }
    }
}

async fn apply_completed_trade_family_batch(
    context: TradeProjectionContext,
    family: TradeFlowFamily,
    batch: Vec<TradeCompletedEvent>,
) -> Result<()> {
    let mut transition_entries = Vec::new();
    let mut post_apply = Vec::new();
    for event in &batch {
        ensure_order_exists(
            &context,
            event.create_order.as_ref(),
            event.created_at_ms,
            "pending",
            2,
            event.signature.as_deref(),
        )
        .await?;

        let Some(current) = context.trade_v2_queries.get_order(event.order_id).await? else {
            continue;
        };
        let event_type = if event.status == "confirmed" {
            "trade.confirmed"
        } else {
            "trade.failed"
        };
        transition_entries.push((
            ProjectTradeOrderTransitionParams {
                order_id: event.order_id,
                lifecycle_seq: event.lifecycle_seq as i64,
                to_status: event.status.clone(),
                event_type: event_type.to_string(),
                signature: event.signature.clone(),
                expected_out: event
                    .expected_out
                    .as_deref()
                    .and_then(parse_raw_decimal_opt)
                    .or(current.expected_out),
                actual_out: event.actual_out.as_deref().and_then(parse_raw_decimal_opt),
                error_class: event.error_class.clone(),
                retryable: event.retryable,
                unsupported_reason: event.unsupported_reason.clone(),
                error_message: event.error_message.clone(),
                payload: json!({
                    "state": event.status.clone(),
                    "signature": event.signature.clone(),
                    "actual_out": event.actual_out.clone(),
                    "error_message": event.error_message.clone(),
                    "accepted_rail": event.accepted_rail.clone(),
                    "optimistic_state": event.optimistic_state.clone(),
                    "jito_accepted_at_ms": event.jito_accepted_at_ms,
                }),
                confirmed_at_ms: event.confirmed_at_ms,
            },
            "trade.order.lifecycle".to_string(),
            completed_outbox_payload(&current, event),
        ));
        post_apply.push((event.clone(), current));
    }

    match context
        .trade_v2_queries
        .project_transition_orders_with_event_and_outbox_batch(transition_entries)
        .await
    {
        Ok(_) => {
            for (event, _current) in post_apply {
                finalize_completed_projection(&context, &event).await;
            }
            Ok(())
        }
        Err(error) => {
            tracing::warn!(error = %error, flow_family = family.as_str(), "Completed projection batch failed; retrying per-event");
            for event in batch {
                project_completed_trade(&context, event).await?;
            }
            Ok(())
        }
    }
}

async fn finalize_completed_projection(
    context: &TradeProjectionContext,
    event: &TradeCompletedEvent,
) {
    let applied_at_ms = chrono::Utc::now().timestamp_millis();
    let order_id = event.order_id.to_string();
    if let Some(trading_cache) = context.trading_cache.as_deref() {
        trade_lifecycle::delete_terminal_trade_payloads(
            trading_cache,
            &order_id,
            event.signature.as_deref(),
        )
        .await;

        trade_latency::update_v2_order_trace(Some(trading_cache), &order_id, |trace| {
            trace.completed_projection_applied_at_ms = Some(applied_at_ms);
            trace.final_status = Some(event.status.clone());
            trace.error_message = event.error_message.clone();
            trace.confirmed_source = Some("completed_projection".to_string());
            if event.status == "confirmed" {
                trace.order_confirmed_at_ms = Some(applied_at_ms);
            }
        })
        .await;
        if let Some(signature) = event.signature.as_deref() {
            trade_latency::mirror_v2_order_trace_to_signature(
                Some(trading_cache),
                &order_id,
                signature,
            )
            .await;
        }

        if let Ok(Some(trace)) = trading_cache
            .get_trade_latency_trace(&trade_latency::v2_order_trace_key(&order_id))
            .await
        {
            if let Some(confirmation_detected_at_ms) = trace.confirmation_detected_at_ms {
                let lag_ms = applied_at_ms
                    .saturating_sub(confirmation_detected_at_ms)
                    .max(0) as u64;
                trading_lifecycle_metrics().record_stage_latency_ms(
                    "v2",
                    "confirmation_detected_to_completed_projection",
                    lag_ms,
                );
            }
        }
    }

    match event.status.as_str() {
        "confirmed" => {
            trading_lifecycle_metrics().record_lifecycle_transition("pending", "confirmed")
        }
        "failed" => trading_lifecycle_metrics().record_lifecycle_transition("pending", "failed"),
        _ => {}
    }
}

async fn ensure_order_exists(
    context: &TradeProjectionContext,
    create_order: Option<&QueuedTradeOrderCreatePayload>,
    created_at_ms: i64,
    status: &str,
    lifecycle_seq: i64,
    signature: Option<&str>,
) -> Result<()> {
    let Some(create_order) = create_order else {
        return Ok(());
    };

    let mut params = create_params_from_payload(create_order);
    params.status = status.to_string();

    let _ = context
        .trade_v2_queries
        .repair_missing_projected_order(
            params,
            lifecycle_seq,
            signature.map(ToString::to_string),
            created_at_ms,
        )
        .await?;

    Ok(())
}

fn required_create_order_payload(
    event: &TradeSubmitRequestedEvent,
) -> Result<Option<&QueuedTradeOrderCreatePayload>> {
    if event.has_required_create_order() {
        return Ok(event.create_order.as_ref());
    }

    anyhow::bail!(
        "trade submit event {} attempt {} missing required create_order payload",
        event.order_id,
        event.attempt
    );
}

fn create_params_from_payload(payload: &QueuedTradeOrderCreatePayload) -> CreateTradeOrderV2Params {
    CreateTradeOrderV2Params {
        order_id: payload.order_id,
        user_id: payload.user_id,
        idempotency_key: payload.idempotency_key.clone(),
        token_mint: payload.token_mint.clone(),
        side: payload.side.clone(),
        amount_in: payload.amount_in,
        minimum_out: payload.minimum_out,
        expected_out: payload.expected_out,
        status: payload.status.clone(),
        adapter: payload.adapter.clone(),
        provider: payload.provider.clone(),
        quote_id: payload.quote_id.clone(),
        route_fingerprint: payload.route_fingerprint.clone(),
        valid_until_ms: payload.valid_until_ms,
        token_decimals: payload.token_decimals,
        quote_asset_decimals: payload.quote_asset_decimals,
        fee_breakdown: payload.fee_breakdown.clone(),
        execution_constraints: payload.execution_constraints.clone(),
        policy_snapshot: payload.policy_snapshot.clone(),
    }
}

fn queued_outbox_payload(payload: &QueuedTradeOrderCreatePayload, created_at_ms: i64) -> Value {
    json!({
        "order_id": payload.order_id,
        "user_id": payload.user_id,
        "status": payload.status,
        "token_mint": payload.token_mint,
        "side": payload.side,
        "amount_in": payload.amount_in.to_string(),
        "minimum_out": payload.minimum_out.to_string(),
        "expected_out": payload.expected_out.map(|value| value.to_string()),
        "actual_out": Value::Null,
        "token_decimals": payload.token_decimals,
        "quote_asset_decimals": payload.quote_asset_decimals,
        "adapter": payload.adapter,
        "provider": payload.provider,
        "lifecycle_seq": 1u64,
        "signature": Value::Null,
        "error_class": Value::Null,
        "retryable": Value::Null,
        "unsupported_reason": Value::Null,
        "error_message": Value::Null,
        "created_at": created_at_ms,
        "confirmed_at": Value::Null,
    })
}

fn execution_outbox_payload(order: &TradeOrderV2, event: &TradeExecutionAttemptEvent) -> Value {
    json!({
        "order_id": order.order_id,
        "user_id": order.user_id,
        "status": if event.status == "submitted" { "pending" } else if event.status == "failed" { "failed" } else { "queued" },
        "token_mint": order.token_mint,
        "side": order.side,
        "amount_in": order.amount_in.to_string(),
        "minimum_out": order.minimum_out.to_string(),
        "expected_out": event.expected_out.clone().or_else(|| order.expected_out.map(|value| value.to_string())),
        "actual_out": event.actual_out,
        "token_decimals": event.token_decimals.or_else(|| order.token_decimals.map(|value| value as u8)),
        "quote_asset_decimals": event.quote_asset_decimals.unwrap_or(order.quote_asset_decimals as u8),
        "adapter": order.adapter,
        "provider": order.provider,
        "lifecycle_seq": event.lifecycle_seq.unwrap_or(2),
        "signature": event.signature,
        "accepted_rail": event.accepted_rail,
        "optimistic_state": event.optimistic_state,
        "jito_accepted_at_ms": event.jito_accepted_at_ms,
        "error_class": event.error_class,
        "retryable": event.retryable,
        "unsupported_reason": event.unsupported_reason,
        "error_message": event.error_message,
        "created_at": order.created_at.timestamp_millis(),
        "confirmed_at": Value::Null,
    })
}

fn completed_outbox_payload(order: &TradeOrderV2, event: &TradeCompletedEvent) -> Value {
    json!({
        "order_id": order.order_id,
        "user_id": order.user_id,
        "status": event.status,
        "token_mint": order.token_mint,
        "side": order.side,
        "amount_in": order.amount_in.to_string(),
        "minimum_out": order.minimum_out.to_string(),
        "expected_out": event.expected_out.clone().or_else(|| order.expected_out.map(|value| value.to_string())),
        "actual_out": event.actual_out,
        "token_decimals": event.token_decimals.or_else(|| order.token_decimals.map(|value| value as u8)),
        "quote_asset_decimals": event.quote_asset_decimals.unwrap_or(order.quote_asset_decimals as u8),
        "adapter": order.adapter,
        "provider": order.provider,
        "lifecycle_seq": event.lifecycle_seq,
        "signature": event.signature,
        "accepted_rail": event.accepted_rail,
        "optimistic_state": event.optimistic_state,
        "jito_accepted_at_ms": event.jito_accepted_at_ms,
        "error_class": event.error_class,
        "retryable": event.retryable,
        "unsupported_reason": event.unsupported_reason,
        "error_message": event.error_message,
        "created_at": order.created_at.timestamp_millis(),
        "confirmed_at": event.confirmed_at_ms,
    })
}

fn parse_raw_decimal_opt(raw: &str) -> Option<Decimal> {
    raw.parse::<u128>().ok().map(Decimal::from)
}

fn projection_batch_size() -> usize {
    std::env::var("TRADING_PROJECTION_MAX_BATCH_SIZE")
        .ok()
        .and_then(|raw| usize::from_str(&raw).ok())
        .unwrap_or(100)
        .max(1)
}

fn projection_flush_interval_ms() -> u64 {
    std::env::var("TRADING_PROJECTION_FLUSH_INTERVAL_MS")
        .ok()
        .and_then(|raw| u64::from_str(&raw).ok())
        .unwrap_or(25)
        .max(1)
}

fn projection_writer_concurrency(env_name: &str, default: usize) -> usize {
    std::env::var(env_name)
        .ok()
        .and_then(|raw| usize::from_str(&raw).ok())
        .unwrap_or(default)
        .max(1)
}

pub fn projection_enabled() -> bool {
    std::env::var("TRADING_BROKER_PROJECTION_ENABLED")
        .map(|value| !value.eq_ignore_ascii_case("false"))
        .unwrap_or(true)
}

fn redpanda_enabled() -> bool {
    std::env::var("TRADING_REDPANDA_ENABLED")
        .map(|value| value.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}
