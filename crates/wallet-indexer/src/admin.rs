use std::time::Duration;

use anyhow::Result;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::config::ClientConfig;
use rdkafka::types::RDKafkaErrorCode;
use tracing::info;

use crate::config::RedpandaConfig;

const WALLET_EVENTS_TOPIC: &str = "streamfun.wallet.events";

pub async fn ensure_topics(config: &RedpandaConfig) -> Result<()> {
    let mut client_config = ClientConfig::new();
    client_config.set("bootstrap.servers", &config.brokers);

    if config.security_protocol != "plaintext" {
        client_config.set("security.protocol", &config.security_protocol);
        if let (Some(mechanism), Some(username), Some(password)) = (
            &config.sasl_mechanism,
            &config.sasl_username,
            &config.sasl_password,
        ) {
            client_config
                .set("sasl.mechanism", mechanism)
                .set("sasl.username", username)
                .set("sasl.password", password);
        }
    }

    let admin: AdminClient<_> = client_config.create()?;
    let new_topic = NewTopic::new(WALLET_EVENTS_TOPIC, 3, TopicReplication::Fixed(1));
    let options = AdminOptions::new().operation_timeout(Some(Duration::from_secs(15)));

    for result in admin.create_topics(&[new_topic], &options).await? {
        match result {
            Ok(topic) => info!(topic, "Created Redpanda topic"),
            Err((topic, code)) if code == RDKafkaErrorCode::TopicAlreadyExists => {
                info!(topic, "Redpanda topic already exists");
            }
            Err((topic, code)) => {
                anyhow::bail!(
                    "Failed to ensure Redpanda topic {topic}: {}",
                    code.to_string()
                );
            }
        }
    }

    Ok(())
}
