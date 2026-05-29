use std::time::Duration;

use cache::TradingCache;
use db::{TradeV2Queries, TRADE_OUTBOX_NOTIFY_CHANNEL};
use sqlx::postgres::PgListener;

use crate::config::get_database_url;
use crate::metrics::trading_lifecycle_metrics;
use crate::services::trade_lifecycle;
use crate::services::user_transactions_cache::user_transactions_pubsub_channel;
use crate::state::AppState;

#[derive(Clone)]
pub struct TradeRealtimeContext {
    trade_v2_queries: TradeV2Queries,
    trading_cache: std::sync::Arc<TradingCache>,
    poll_interval: Duration,
    max_batch: i64,
}

impl TradeRealtimeContext {
    pub fn from_state(state: &AppState, trading_cache: std::sync::Arc<TradingCache>) -> Self {
        Self {
            trade_v2_queries: TradeV2Queries::new(state.db_manager.write_pool().clone()),
            trading_cache,
            poll_interval: Duration::from_millis(1000),
            max_batch: 128,
        }
    }
}

pub async fn run_trade_outbox_loop(context: TradeRealtimeContext) {
    tracing::info!(
        poll_interval_ms = context.poll_interval.as_millis(),
        max_batch = context.max_batch,
        "Trade outbox relay loop started"
    );

    let mut listener = connect_listener().await;

    loop {
        match flush_due_outbox(&context).await {
            Ok(processed) if processed > 0 => {
                continue;
            }
            Ok(_) => {}
            Err(e) => {
                tracing::warn!(error = %e, "Failed reading trade outbox batch");
            }
        }

        if let Some(active_listener) = listener.as_mut() {
            match tokio::time::timeout(context.poll_interval, active_listener.recv()).await {
                Ok(Ok(_)) => continue,
                Ok(Err(e)) => {
                    tracing::warn!(error = %e, "Trade outbox listener failed; falling back to polling");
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

async fn connect_listener() -> Option<PgListener> {
    let database_url = get_database_url();
    match PgListener::connect(&database_url).await {
        Ok(mut listener) => match listener.listen(TRADE_OUTBOX_NOTIFY_CHANNEL).await {
            Ok(()) => Some(listener),
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    channel = TRADE_OUTBOX_NOTIFY_CHANNEL,
                    "Failed to subscribe to trade outbox notifications"
                );
                None
            }
        },
        Err(e) => {
            tracing::warn!(error = %e, "Failed to connect trade outbox listener");
            None
        }
    }
}

async fn flush_due_outbox(context: &TradeRealtimeContext) -> Result<usize, sqlx::Error> {
    let events = context
        .trade_v2_queries
        .claim_due_outbox_for_topic(
            "trade.order.lifecycle",
            context.max_batch,
            chrono::Duration::seconds(outbox_processing_timeout_secs()),
        )
        .await?;
    if events.is_empty() {
        return Ok(0);
    }

    let mut processed = 0usize;
    for outbox in events {
        let order = match context.trade_v2_queries.get_order(outbox.order_id).await? {
            Some(order) => order,
            None => {
                let _ = context
                    .trade_v2_queries
                    .mark_outbox_failed_retry(
                        outbox.id,
                        "Outbox order missing",
                        chrono::Duration::seconds(30),
                    )
                    .await;
                continue;
            }
        };

        let lifecycle_event = match context.trade_v2_queries.get_event(outbox.event_id).await? {
            Some(event) => event,
            None => {
                let _ = context
                    .trade_v2_queries
                    .mark_outbox_failed_retry(
                        outbox.id,
                        "Outbox lifecycle event missing",
                        chrono::Duration::seconds(30),
                    )
                    .await;
                continue;
            }
        };

        let msg = trade_lifecycle::user_transaction_message_from_order_event(
            &order,
            &lifecycle_event,
            Some(outbox.id as u64),
        );
        let channel = user_transactions_pubsub_channel(order.user_id);

        let publish_result = match serde_json::to_string(&msg) {
            Ok(body) => context
                .trading_cache
                .publish_user_channel(&channel, &body)
                .await
                .map_err(|e| e.to_string()),
            Err(e) => Err(e.to_string()),
        };

        match publish_result {
            Ok(()) => {
                let live_publish_lag_ms = (chrono::Utc::now() - outbox.created_at)
                    .num_milliseconds()
                    .max(0) as u64;
                trading_lifecycle_metrics().record_live_publish_lag_ms(live_publish_lag_ms);
                if let Err(e) = context
                    .trade_v2_queries
                    .mark_outbox_published(outbox.id)
                    .await
                {
                    tracing::warn!(
                        error = %e,
                        outbox_id = outbox.id,
                        "Failed to mark outbox event as published"
                    );
                }
                processed += 1;
            }
            Err(err) => {
                let attempts = outbox.publish_attempts.max(0) as i64;
                let backoff = (2_i64.pow((attempts as u32).min(5))).max(1);
                let retry_secs = backoff.min(60);
                let _ = context
                    .trade_v2_queries
                    .mark_outbox_failed_retry(
                        outbox.id,
                        &err,
                        chrono::Duration::seconds(retry_secs),
                    )
                    .await;
            }
        }
    }

    Ok(processed)
}

fn outbox_processing_timeout_secs() -> i64 {
    std::env::var("TRADING_OUTBOX_PROCESSING_TIMEOUT_SECS")
        .ok()
        .and_then(|raw| raw.parse::<i64>().ok())
        .unwrap_or(30)
        .clamp(5, 300)
}
