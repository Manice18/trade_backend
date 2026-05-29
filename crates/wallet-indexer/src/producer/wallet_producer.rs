use std::time::Duration;

use anyhow::Result;
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use tracing::{error, info, instrument};

use crate::config::RedpandaConfig;
use crate::schema::wallet_event::WalletEvent;

/// Topic name for wallet events.
pub const WALLET_EVENTS_TOPIC: &str = "streamfun.wallet.events";

/// Producer for wallet events.
#[derive(Clone)]
pub struct WalletProducer {
    producer: FutureProducer,
    topic: String,
}

impl WalletProducer {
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
            topic: WALLET_EVENTS_TOPIC.to_string(),
        })
    }

    #[instrument(
        skip(self, event),
        fields(wallet = %event.wallet_address, signature = %event.signature)
    )]
    pub async fn send(&self, event: &WalletEvent) -> Result<()> {
        let payload = serde_json::to_string(event)?;
        let key = event.partition_key();

        let record = FutureRecord::to(&self.topic).payload(&payload).key(key);

        match self.producer.send(record, Duration::from_secs(5)).await {
            Ok((partition, offset)) => {
                info!(partition, offset, "Wallet event produced");
                Ok(())
            }
            Err((err, _)) => {
                error!(?err, "Failed to produce wallet event");
                Err(err.into())
            }
        }
    }
}
