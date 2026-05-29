use crate::config::{topics, RedpandaConfig};
use crate::schema::trade_event::TradeEvent;
use anyhow::Result;
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::time::Duration;
use tracing::{error, info, instrument};

#[derive(Clone)]
pub struct TradeProducer {
    producer: FutureProducer,
    topic: String,
}

impl TradeProducer {
    pub fn new(config: &RedpandaConfig) -> Result<Self> {
        let mut client_config = ClientConfig::new();
        client_config
            .set("bootstrap.servers", &config.brokers)
            .set("message.timeout.ms", "5000")
            .set("queue.buffering.max.messages", "100000")
            .set("queue.buffering.max.kbytes", "1048576") // 1GB buffer
            .set("batch.num.messages", "10000")
            .set("linger.ms", "5");

        // Add security if configured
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

        let producer: FutureProducer = client_config.create()?;

        Ok(Self {
            producer,
            topic: topics::RAW_TRADES.to_string(),
        })
    }

    #[instrument(skip(self, event), fields(token_mint = %event.token_mint, tx_hash = %event.transaction_hash))]
    pub async fn send(&self, event: &TradeEvent) -> Result<()> {
        let payload = serde_json::to_string(event)?;
        let key = event.partition_key();

        let record = FutureRecord::to(&self.topic).payload(&payload).key(key);

        match self.producer.send(record, Duration::from_secs(5)).await {
            Ok((partition, offset)) => {
                info!(partition, offset, "Trade event produced");
                Ok(())
            }
            Err((err, _)) => {
                error!(?err, "Failed to produce trade event");
                Err(err.into())
            }
        }
    }

    /// Batch send for high throughput
    pub async fn send_batch(&self, events: &[TradeEvent]) -> Result<usize> {
        let mut success_count = 0;

        for event in events {
            if self.send(event).await.is_ok() {
                success_count += 1;
            }
        }

        Ok(success_count)
    }
}
