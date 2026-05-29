use std::sync::Arc;
use std::sync::RwLock;
use std::time::Duration;

use chrono::Utc;
use tokio::sync::mpsc;
use trading_stream::{TradeSubmitRequestedEvent, TradeSubmitRequestedProducer};

use crate::metrics::trading_lifecycle_metrics;
use crate::services::trade_latency;

#[derive(Clone, Default)]
pub struct HotExecutionGateway {
    submit_producer: Option<TradeSubmitRequestedProducer>,
    trading_cache: Option<Arc<cache::TradingCache>>,
    local_hot_submit_tx: Arc<RwLock<Option<mpsc::Sender<TradeSubmitRequestedEvent>>>>,
}

impl HotExecutionGateway {
    pub fn new(
        submit_producer: Option<TradeSubmitRequestedProducer>,
        trading_cache: Option<Arc<cache::TradingCache>>,
        local_hot_submit_tx: Arc<RwLock<Option<mpsc::Sender<TradeSubmitRequestedEvent>>>>,
    ) -> Self {
        Self {
            submit_producer,
            trading_cache,
            local_hot_submit_tx,
        }
    }

    pub fn eligible_for_fast_lane(market_mode: &str, execution_tier: &str, adapter: &str) -> bool {
        market_mode.eq_ignore_ascii_case("stream_native")
            && execution_tier.eq_ignore_ascii_case("hot")
            && adapter.eq_ignore_ascii_case("pump_stm")
    }

    pub fn can_dispatch_fast_lane(
        &self,
        market_mode: &str,
        execution_tier: &str,
        adapter: &str,
    ) -> bool {
        Self::eligible_for_fast_lane(market_mode, execution_tier, adapter)
            && (self
                .local_hot_submit_tx
                .read()
                .ok()
                .and_then(|guard| guard.as_ref().cloned())
                .is_some()
                || self.submit_producer.is_some())
    }

    pub fn dispatch_hot_submit(&self, submit_requested: TradeSubmitRequestedEvent) {
        let trading_cache = self.trading_cache.clone();
        let local_hot_submit_tx = self
            .local_hot_submit_tx
            .read()
            .ok()
            .and_then(|guard| guard.as_ref().cloned());
        let producer = self.submit_producer.clone();
        tokio::spawn(async move {
            let mut fast_lane_event = submit_requested.clone();
            fast_lane_event.submit_source = "fast_lane".to_string();
            let mut dispatched = false;

            if let (Some(sender), Some(trading_cache)) =
                (local_hot_submit_tx, trading_cache.as_deref())
            {
                let claimed = trading_cache
                    .try_acquire_trade_submit_claim(
                        &submit_requested.order_id.to_string(),
                        Duration::from_secs(local_hot_submit_claim_ttl_secs()),
                    )
                    .await
                    .unwrap_or(true);

                if claimed {
                    match sender.send(fast_lane_event.clone()).await {
                        Ok(()) => {
                            dispatched = true;
                        }
                        Err(error) => {
                            let _ = trading_cache
                                .release_trade_submit_claim(&submit_requested.order_id.to_string())
                                .await;
                            tracing::warn!(
                                error = %error,
                                order_id = %submit_requested.order_id,
                                token_mint = %submit_requested.token_mint,
                                "Local hot submit dispatch failed; falling back to broker"
                            );
                        }
                    }
                } else {
                    dispatched = true;
                }
            }

            if !dispatched {
                let Some(producer) = producer.as_ref() else {
                    trading_lifecycle_metrics().increment_fast_lane_fallback_total();
                    return;
                };
                match producer.send(&fast_lane_event).await {
                    Ok(()) => {
                        dispatched = true;
                    }
                    Err(error) => {
                        trading_lifecycle_metrics().increment_fast_lane_fallback_total();
                        tracing::warn!(
                            error = %error,
                            order_id = %submit_requested.order_id,
                            token_mint = %submit_requested.token_mint,
                            "Hot execution gateway publish failed; falling back to outbox relay"
                        );
                    }
                }
            }

            if dispatched {
                trading_lifecycle_metrics().increment_fast_lane_total();
                let dispatched_at_ms = Utc::now().timestamp_millis();
                trade_latency::update_v2_order_trace(
                    trading_cache.as_deref(),
                    &submit_requested.order_id.to_string(),
                    |trace| {
                        trace.order_id = Some(submit_requested.order_id.to_string());
                        trace.token_mint = Some(submit_requested.token_mint.clone());
                        trace.submit_relayed_at_ms = Some(dispatched_at_ms);
                        trace.submit_source = Some("fast_lane".to_string());
                    },
                )
                .await;
                trading_lifecycle_metrics().record_stage_latency_ms(
                    "v2",
                    "ack_to_submit_dispatched",
                    dispatched_at_ms
                        .saturating_sub(submit_requested.created_at_ms)
                        .max(0) as u64,
                );
            }
        });
    }
}

fn local_hot_submit_claim_ttl_secs() -> u64 {
    std::env::var("TRADING_SUBMIT_CLAIM_TTL_SECS")
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .unwrap_or(15)
        .clamp(5, 120)
}

#[cfg(test)]
mod tests {
    use super::HotExecutionGateway;

    #[test]
    fn fast_lane_is_only_for_hot_stream_native_stm() {
        assert!(HotExecutionGateway::eligible_for_fast_lane(
            "stream_native",
            "hot",
            "pump_stm"
        ));
        assert!(!HotExecutionGateway::eligible_for_fast_lane(
            "external_spl",
            "hot",
            "pump_stm"
        ));
        assert!(!HotExecutionGateway::eligible_for_fast_lane(
            "stream_native",
            "cold",
            "pump_stm"
        ));
        assert!(!HotExecutionGateway::eligible_for_fast_lane(
            "stream_native",
            "hot",
            "jupiter"
        ));
    }
}
