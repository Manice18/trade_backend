use crate::config::{topics, RedpandaConfig};
use crate::schema::ohlc_event::OhlcEvent;
use anyhow::Result;
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::time::Duration;
use tracing::{error, info, instrument};

#[derive(Clone)]
pub struct OhlcProducer {
    producer: FutureProducer,
    topic: String,
}

impl OhlcProducer {
    pub fn new(config: &RedpandaConfig) -> Result<Self> {
        let mut client_config = ClientConfig::new();
        client_config
            .set("bootstrap.servers", &config.brokers)
            .set("message.timeout.ms", "5000")
            .set("queue.buffering.max.messages", "100000")
            .set("queue.buffering.max.kbytes", "1048576")
            .set("batch.num.messages", "10000")
            .set("linger.ms", "5");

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
            topic: topics::DERIVED_OHLC.to_string(),
        })
    }

    #[instrument(skip(self, event), fields(token_mint = %event.token_mint, interval_ms = event.interval_ms, bucket_ts = event.bucket_ts))]
    pub async fn send(&self, event: &OhlcEvent) -> Result<()> {
        let payload = serde_json::to_string(event)?;
        let key = event.key();
        let record = FutureRecord::to(&self.topic).payload(&payload).key(&key);

        match self.producer.send(record, Duration::from_secs(5)).await {
            Ok((partition, offset)) => {
                info!(partition, offset, "OHLC event produced");
                Ok(())
            }
            Err((err, _)) => {
                error!(?err, "Failed to produce OHLC event");
                Err(err.into())
            }
        }
    }
}
