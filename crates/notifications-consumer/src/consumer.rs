use anyhow::Result;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::types::RDKafkaErrorCode;
use std::time::Duration;
use tokio_stream::StreamExt;
use tracing::{error, info, warn};

use crate::config::{topics, NotificationsConfig};
use crate::context::AppContext;
use crate::events::NotificationEvent;
use crate::handler::handle_event;

pub struct NotificationsConsumer {
    consumer: StreamConsumer,
    context: AppContext,
}

impl NotificationsConsumer {
    pub async fn ensure_topics(config: &NotificationsConfig) -> Result<()> {
        let client_config = build_client_config(config);
        let admin: AdminClient<_> = client_config.create()?;

        let topic_names = [
            topics::WALLET_EVENTS,
            topics::TOKEN_EVENTS,
            topics::USER_EVENTS,
        ];
        let new_topics: Vec<NewTopic<'_>> = topic_names
            .iter()
            .map(|topic| NewTopic::new(topic, 1, TopicReplication::Fixed(1)))
            .collect();

        let admin_opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(15)));
        let results = admin.create_topics(&new_topics, &admin_opts).await?;
        for result in results {
            match result {
                Ok(topic) => info!(topic = topic, "Created notification topic"),
                Err((topic, code)) if code == RDKafkaErrorCode::TopicAlreadyExists => {
                    info!(topic = topic, "Notification topic already exists")
                }
                Err((topic, code)) => {
                    anyhow::bail!(
                        "Failed to ensure notification topic {topic}: {}",
                        code.to_string()
                    );
                }
            }
        }

        Ok(())
    }

    pub fn new(config: &NotificationsConfig, context: AppContext) -> Result<Self> {
        let mut client_config = build_client_config(config);
        client_config
            .set("group.id", &config.group_id)
            .set("auto.offset.reset", "earliest")
            .set("enable.auto.commit", "false")
            // Allow long-running message processing without triggering MAXPOLL/SESSTMOUT
            .set("max.poll.interval.ms", "900000") // 15 minutes
            .set("session.timeout.ms", "45000"); // 45 seconds

        let consumer: StreamConsumer = client_config.create()?;

        let topics = &[
            topics::WALLET_EVENTS,
            topics::TOKEN_EVENTS,
            topics::USER_EVENTS,
        ];
        consumer.subscribe(topics)?;

        info!(?topics, group_id = %config.group_id, "Notifications consumer created");

        Ok(Self { consumer, context })
    }

    pub async fn run(&self) -> Result<()> {
        let mut stream = self.consumer.stream();

        while let Some(message_result) = stream.next().await {
            match message_result {
                Ok(message) => {
                    if let Some(payload) = message.payload() {
                        // Log raw payload for debugging visibility
                        if let Ok(text) = std::str::from_utf8(payload) {
                            info!(payload = %text, "Received notification event payload");
                        }
                        match serde_json::from_slice::<NotificationEvent>(payload) {
                            Ok(event) => {
                                info!(?event, "Deserialized NotificationEvent");
                                if let Err(e) = handle_event(&self.context, event).await {
                                    error!(?e, "Error processing notification event");
                                }
                            }
                            Err(e) => {
                                warn!(?e, "Failed to deserialize notification event");
                            }
                        }
                    }

                    if let Err(e) = self.consumer.commit_message(&message, CommitMode::Async) {
                        error!(?e, "Failed to commit offset");
                    }
                }
                Err(e) => {
                    error!(?e, "Error receiving message");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }

        Ok(())
    }
}

fn build_client_config(config: &NotificationsConfig) -> ClientConfig {
    let mut client_config = ClientConfig::new();
    client_config.set("bootstrap.servers", &config.redpanda.brokers);

    if config.redpanda.security_protocol != "plaintext" {
        client_config.set("security.protocol", &config.redpanda.security_protocol);
        if let (Some(mechanism), Some(username), Some(password)) = (
            &config.redpanda.sasl_mechanism,
            &config.redpanda.sasl_username,
            &config.redpanda.sasl_password,
        ) {
            client_config
                .set("sasl.mechanism", mechanism)
                .set("sasl.username", username)
                .set("sasl.password", password);
        }
    }

    client_config
}
