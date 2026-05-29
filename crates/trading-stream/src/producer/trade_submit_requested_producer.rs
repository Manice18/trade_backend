use crate::config::RedpandaConfig;
use crate::schema::trade_submit_requested_event::TradeSubmitRequestedEvent;
use anyhow::Result;
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::time::Duration;
use tracing::{error, info, instrument};

#[derive(Clone)]
pub struct TradeSubmitRequestedProducer {
    producer: FutureProducer,
}

impl TradeSubmitRequestedProducer {
    pub fn new(config: &RedpandaConfig) -> Result<Self> {
        let mut client_config = ClientConfig::new();
        client_config
            .set("bootstrap.servers", &config.brokers)
            .set("message.timeout.ms", "5000")
            .set("queue.buffering.max.messages", "100000")
            .set("queue.buffering.max.kbytes", "1048576")
            .set("batch.num.messages", "10000")
            .set("linger.ms", "1");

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

        Ok(Self { producer })
    }

    #[instrument(skip(self, event), fields(order_id = %event.order_id, attempt = event.attempt))]
    pub async fn send(&self, event: &TradeSubmitRequestedEvent) -> Result<()> {
        let payload = serde_json::to_string(event)?;
        let key = event.partition_key();
        let topic = event.submit_topic();
        let record = FutureRecord::to(topic).payload(&payload).key(&key);

        match self.producer.send(record, Duration::from_secs(5)).await {
            Ok((partition, offset)) => {
                info!(
                    topic,
                    partition, offset, "Trade submit requested event produced"
                );
                Ok(())
            }
            Err((err, _)) => {
                error!(?err, "Failed to produce trade submit requested event");
                Err(err.into())
            }
        }
    }
}
