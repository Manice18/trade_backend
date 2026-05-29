use anyhow::Result;
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde::Serialize;
use std::time::Duration;
use tracing::{error, info};
use uuid::Uuid;

use crate::config::RedpandaConfig;

const WALLET_NOTIFICATIONS_TOPIC: &str = "streamfun.notifications.wallet_events";

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum NotificationEvent {
    WalletTransaction {
        user_id: Uuid,
        direction: String,
        amount: f64,
        currency: String,
        high_value: bool,
    },
}

#[derive(Clone)]
pub struct NotificationsProducer {
    producer: FutureProducer,
}

impl NotificationsProducer {
    pub fn new(config: &RedpandaConfig) -> Result<Self> {
        let mut cfg = ClientConfig::new();
        cfg.set("bootstrap.servers", &config.brokers)
            .set("message.timeout.ms", "5000");

        if config.security_protocol != "plaintext" {
            cfg.set("security.protocol", &config.security_protocol);
            if let (Some(mech), Some(user), Some(pass)) = (
                config.sasl_mechanism.as_deref(),
                config.sasl_username.as_deref(),
                config.sasl_password.as_deref(),
            ) {
                cfg.set("sasl.mechanism", mech)
                    .set("sasl.username", user)
                    .set("sasl.password", pass);
            }
        }

        let producer: FutureProducer = cfg.create()?;
        Ok(Self { producer })
    }

    pub async fn send_wallet_transaction_received(
        &self,
        user_id: Uuid,
        amount: f64,
        currency: String,
    ) -> Result<()> {
        let event = NotificationEvent::WalletTransaction {
            user_id,
            direction: "received".to_string(),
            amount,
            currency,
            high_value: false,
        };
        let payload = serde_json::to_string(&event)?;
        let key = user_id.to_string();

        let record = FutureRecord::to(WALLET_NOTIFICATIONS_TOPIC)
            .payload(&payload)
            .key(&key);

        match self.producer.send(record, Duration::from_secs(5)).await {
            Ok((partition, offset)) => {
                info!(
                    partition,
                    offset, "Produced wallet_transaction(received) notification event"
                );
                Ok(())
            }
            Err((err, _)) => {
                error!(
                    ?err,
                    "Failed to produce wallet_transaction(received) notification event"
                );
                Err(err.into())
            }
        }
    }
}
