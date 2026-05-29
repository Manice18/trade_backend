use crate::config::{topics, RedpandaConfig};
use crate::schema::market_snapshot_event::MarketSnapshotEvent;
use anyhow::Result;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::Message;
use std::time::Duration;
use tokio_stream::StreamExt;
use tracing::{error, info, warn};

pub struct MarketSnapshotConsumerConfig {
    pub group_id: String,
    pub auto_offset_reset: String,
    pub max_poll_interval_ms: u32,
    pub session_timeout_ms: u32,
    pub heartbeat_interval_ms: u32,
}

impl Default for MarketSnapshotConsumerConfig {
    fn default() -> Self {
        Self {
            group_id: "streamfun-market-snapshots".to_string(),
            auto_offset_reset: "earliest".to_string(),
            max_poll_interval_ms: 300000,
            session_timeout_ms: 30000,
            heartbeat_interval_ms: 10000,
        }
    }
}

pub struct MarketSnapshotConsumer {
    consumer: StreamConsumer,
}

impl MarketSnapshotConsumer {
    pub fn new(
        redpanda_config: &RedpandaConfig,
        consumer_config: &MarketSnapshotConsumerConfig,
    ) -> Result<Self> {
        let mut client_config = ClientConfig::new();
        client_config
            .set("bootstrap.servers", &redpanda_config.brokers)
            .set("group.id", &consumer_config.group_id)
            .set("auto.offset.reset", &consumer_config.auto_offset_reset)
            .set("enable.auto.commit", "false")
            .set(
                "max.poll.interval.ms",
                consumer_config.max_poll_interval_ms.to_string(),
            )
            .set(
                "session.timeout.ms",
                consumer_config.session_timeout_ms.to_string(),
            )
            .set(
                "heartbeat.interval.ms",
                consumer_config.heartbeat_interval_ms.to_string(),
            );

        if redpanda_config.security_protocol != "plaintext" {
            client_config.set("security.protocol", &redpanda_config.security_protocol);
            if let (Some(mechanism), Some(username), Some(password)) = (
                &redpanda_config.sasl_mechanism,
                &redpanda_config.sasl_username,
                &redpanda_config.sasl_password,
            ) {
                client_config
                    .set("sasl.mechanism", mechanism)
                    .set("sasl.username", username)
                    .set("sasl.password", password);
            }
        }

        let consumer: StreamConsumer = client_config.create()?;
        consumer.subscribe(&[topics::DERIVED_MARKET_SNAPSHOTS])?;

        info!(group_id = %consumer_config.group_id, "Market snapshot consumer created");
        Ok(Self { consumer })
    }

    pub async fn consume_batch(
        &self,
        max_messages: usize,
        timeout: Duration,
    ) -> Vec<MarketSnapshotEvent> {
        let mut events = Vec::with_capacity(max_messages);
        let mut stream = self.consumer.stream();
        let deadline = tokio::time::Instant::now() + timeout;

        while events.len() < max_messages {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }

            match tokio::time::timeout(remaining, stream.next()).await {
                Ok(Some(Ok(message))) => {
                    if let Some(payload) = message.payload() {
                        match serde_json::from_slice::<MarketSnapshotEvent>(payload) {
                            Ok(event) => events.push(event),
                            Err(error) => {
                                warn!(?error, "Failed to deserialize market snapshot event");
                            }
                        }
                    }
                }
                Ok(Some(Err(error))) => {
                    error!(?error, "Error receiving market snapshot message");
                    break;
                }
                _ => break,
            }
        }

        events
    }

    pub async fn commit(&self) -> Result<()> {
        self.consumer.commit_consumer_state(CommitMode::Sync)?;
        Ok(())
    }
}
