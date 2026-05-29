use anyhow::Result;
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde::Serialize;
use std::time::Duration;
use tracing::{error, info};

const STREAM_EVENTS_TOPIC: &str = "streamfun.notifications.stream_events";
const WALLET_EVENTS_TOPIC: &str = "streamfun.notifications.wallet_events";

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum NotificationEvent {
    GoLive {
        streamer_id: uuid::Uuid,
        stream_id: uuid::Uuid,
        title: String,
    },
    TokenEventLaunch {
        creator_id: uuid::Uuid,
        token_mint: String,
        token_symbol: String,
    },
    Follow {
        follower_id: uuid::Uuid,
        followed_id: uuid::Uuid,
    },
    WalletTransaction {
        user_id: uuid::Uuid,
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
    pub fn from_env() -> Result<Self> {
        let brokers =
            std::env::var("REDPANDA_BROKERS").unwrap_or_else(|_| "localhost:19092".to_string());
        let security_protocol =
            std::env::var("REDPANDA_SECURITY_PROTOCOL").unwrap_or_else(|_| "plaintext".to_string());
        let sasl_mechanism = std::env::var("REDPANDA_SASL_MECHANISM").ok();
        let sasl_username = std::env::var("REDPANDA_SASL_USERNAME").ok();
        let sasl_password = std::env::var("REDPANDA_SASL_PASSWORD").ok();

        let mut cfg = ClientConfig::new();
        cfg.set("bootstrap.servers", &brokers)
            .set("message.timeout.ms", "5000");

        if security_protocol != "plaintext" {
            cfg.set("security.protocol", &security_protocol);
            if let (Some(mech), Some(user), Some(pass)) = (
                sasl_mechanism.as_deref(),
                sasl_username.as_deref(),
                sasl_password.as_deref(),
            ) {
                cfg.set("sasl.mechanism", mech)
                    .set("sasl.username", user)
                    .set("sasl.password", pass);
            }
        }

        let producer: FutureProducer = cfg.create()?;
        Ok(Self { producer })
    }

    pub async fn send_go_live(
        &self,
        streamer_id: uuid::Uuid,
        stream_id: uuid::Uuid,
        title: String,
    ) -> Result<()> {
        let event = NotificationEvent::GoLive {
            streamer_id,
            stream_id,
            title,
        };
        let payload = serde_json::to_string(&event)?;
        let key = streamer_id.to_string();

        let record = FutureRecord::to(STREAM_EVENTS_TOPIC)
            .payload(&payload)
            .key(&key);

        match self.producer.send(record, Duration::from_secs(5)).await {
            Ok((partition, offset)) => {
                info!(partition, offset, "Produced go_live notification event");
                Ok(())
            }
            Err((err, _)) => {
                error!(?err, "Failed to produce go_live notification event");
                Err(err.into())
            }
        }
    }

    pub async fn send_token_event_launch(
        &self,
        creator_id: uuid::Uuid,
        token_mint: String,
        token_symbol: String,
    ) -> Result<()> {
        let event = NotificationEvent::TokenEventLaunch {
            creator_id,
            token_mint: token_mint.clone(),
            token_symbol: token_symbol.clone(),
        };
        let payload = serde_json::to_string(&event)?;
        let key = creator_id.to_string();

        let record = FutureRecord::to(STREAM_EVENTS_TOPIC)
            .payload(&payload)
            .key(&key);

        match self.producer.send(record, Duration::from_secs(5)).await {
            Ok((partition, offset)) => {
                info!(
                    partition,
                    offset, "Produced token_event_launch notification event"
                );
                Ok(())
            }
            Err((err, _)) => {
                error!(
                    ?err,
                    "Failed to produce token_event_launch notification event"
                );
                Err(err.into())
            }
        }
    }

    pub async fn send_follow(
        &self,
        follower_id: uuid::Uuid,
        followed_id: uuid::Uuid,
    ) -> Result<()> {
        let event = NotificationEvent::Follow {
            follower_id,
            followed_id,
        };
        let payload = serde_json::to_string(&event)?;
        let key = followed_id.to_string();

        let record = FutureRecord::to(STREAM_EVENTS_TOPIC)
            .payload(&payload)
            .key(&key);

        match self.producer.send(record, Duration::from_secs(5)).await {
            Ok((partition, offset)) => {
                info!(partition, offset, "Produced follow notification event");
                Ok(())
            }
            Err((err, _)) => {
                error!(?err, "Failed to produce follow notification event");
                Err(err.into())
            }
        }
    }

    pub async fn send_wallet_transaction_received(
        &self,
        user_id: uuid::Uuid,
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

        let record = FutureRecord::to(WALLET_EVENTS_TOPIC)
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

    pub async fn send_wallet_transaction_sent(
        &self,
        user_id: uuid::Uuid,
        amount: f64,
        currency: String,
    ) -> Result<()> {
        let event = NotificationEvent::WalletTransaction {
            user_id,
            direction: "sent".to_string(),
            amount,
            currency,
            high_value: false,
        };
        let payload = serde_json::to_string(&event)?;
        let key = user_id.to_string();

        let record = FutureRecord::to(WALLET_EVENTS_TOPIC)
            .payload(&payload)
            .key(&key);

        match self.producer.send(record, Duration::from_secs(5)).await {
            Ok((partition, offset)) => {
                info!(
                    partition,
                    offset, "Produced wallet_transaction(sent) notification event"
                );
                Ok(())
            }
            Err((err, _)) => {
                error!(
                    ?err,
                    "Failed to produce wallet_transaction(sent) notification event"
                );
                Err(err.into())
            }
        }
    }
}
