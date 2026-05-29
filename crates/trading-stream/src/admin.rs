use std::time::Duration;

use anyhow::Result;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::config::ClientConfig;
use rdkafka::types::RDKafkaErrorCode;
use tracing::info;

use crate::config::{topics, RedpandaConfig};

const DEFAULT_TOPIC_PARTITIONS: i32 = 3;
const DEFAULT_TOPIC_REPLICATION: i32 = 1;

fn topic_partition_count(topic: &str) -> i32 {
    match topic {
        topics::ORDERS_PENDING_STM_HOT => 32,
        topics::ORDERS_PENDING_STM_COLD => 16,
        topics::ORDERS_PENDING_JUPITER => 32,
        topics::ORDERS_EXECUTION | topics::ORDERS_COMPLETED => 64,
        _ => DEFAULT_TOPIC_PARTITIONS,
    }
}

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
    let topic_names = [
        topics::RAW_TRADES,
        topics::RAW_TOKENS,
        topics::DERIVED_OHLC,
        topics::DERIVED_AGGREGATIONS,
        topics::DERIVED_MARKET_SNAPSHOTS,
        topics::TRADE_CONFIRMATIONS,
        topics::ORDERS_PENDING,
        topics::ORDERS_PENDING_STM_HOT,
        topics::ORDERS_PENDING_STM_COLD,
        topics::ORDERS_PENDING_JUPITER,
        topics::ORDERS_EXECUTION,
        topics::ORDERS_COMPLETED,
    ];

    let new_topics: Vec<NewTopic<'_>> = topic_names
        .iter()
        .map(|topic| {
            NewTopic::new(
                topic,
                topic_partition_count(topic),
                TopicReplication::Fixed(DEFAULT_TOPIC_REPLICATION),
            )
        })
        .collect();

    let options = AdminOptions::new().operation_timeout(Some(Duration::from_secs(15)));
    let results = admin.create_topics(&new_topics, &options).await?;
    for result in results {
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
