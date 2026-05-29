use std::collections::{BTreeSet, HashMap};

use crate::config::{topics, RedpandaConfig};
use crate::schema::trade_submit_requested_event::TradeSubmitRequestedEvent;
use anyhow::Result;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::{Message, OwnedMessage};
use rdkafka::{Offset, TopicPartitionList};
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tracing::{error, info, warn};

pub struct TradeSubmitRequestedConsumerConfig {
    pub group_id: String,
    pub topics: Vec<String>,
    pub auto_offset_reset: String,
    pub max_poll_interval_ms: u32,
    pub session_timeout_ms: u32,
    pub heartbeat_interval_ms: u32,
}

impl Default for TradeSubmitRequestedConsumerConfig {
    fn default() -> Self {
        Self {
            group_id: "streamfun-trade-submit".to_string(),
            topics: vec![
                topics::ORDERS_PENDING_STM_HOT.to_string(),
                topics::ORDERS_PENDING_STM_COLD.to_string(),
                topics::ORDERS_PENDING_JUPITER.to_string(),
            ],
            auto_offset_reset: "earliest".to_string(),
            max_poll_interval_ms: 300000,
            session_timeout_ms: 30000,
            heartbeat_interval_ms: 10000,
        }
    }
}

pub struct TradeSubmitRequestedConsumer {
    consumer: StreamConsumer,
}

#[derive(Debug)]
struct Completion {
    topic: String,
    partition: i32,
    offset: i64,
}

#[derive(Debug, Default)]
struct PartitionCommitState {
    next_commit_offset: Option<i64>,
    completed_offsets: BTreeSet<i64>,
}

impl TradeSubmitRequestedConsumer {
    pub fn new(
        redpanda_config: &RedpandaConfig,
        consumer_config: &TradeSubmitRequestedConsumerConfig,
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
        let topics = if consumer_config.topics.is_empty() {
            vec![topics::ORDERS_PENDING.to_string()]
        } else {
            consumer_config.topics.clone()
        };
        let topic_refs = topics.iter().map(String::as_str).collect::<Vec<_>>();
        consumer.subscribe(&topic_refs)?;

        info!(
            group_id = %consumer_config.group_id,
            topics = ?topics,
            "Trade submit requested consumer created"
        );

        Ok(Self { consumer })
    }

    pub async fn consume<F, Fut>(&self, handler: F) -> Result<()>
    where
        F: Fn(TradeSubmitRequestedEvent) -> Fut + Clone + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<()>> + Send + 'static,
    {
        self.consume_parallel(1, handler).await
    }

    pub async fn consume_parallel<F, Fut>(&self, concurrency: usize, handler: F) -> Result<()>
    where
        F: Fn(TradeSubmitRequestedEvent) -> Fut + Clone + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<()>> + Send + 'static,
    {
        let stream = self.consumer.stream();
        tokio::pin!(stream);

        let max_inflight = concurrency.max(1);
        let (completion_tx, mut completion_rx) = mpsc::channel::<Completion>(max_inflight * 4);
        let mut inflight = 0usize;
        let mut stream_exhausted = false;
        let mut commit_state: HashMap<(String, i32), PartitionCommitState> = HashMap::new();

        while !stream_exhausted || inflight > 0 {
            if inflight >= max_inflight {
                if let Some(completion) = completion_rx.recv().await {
                    inflight = inflight.saturating_sub(1);
                    self.handle_completion(&mut commit_state, completion);
                }
                continue;
            }

            tokio::select! {
                Some(completion) = completion_rx.recv(), if inflight > 0 => {
                    inflight = inflight.saturating_sub(1);
                    self.handle_completion(&mut commit_state, completion);
                }
                message_result = stream.next(), if !stream_exhausted => {
                    match message_result {
                        Some(Ok(message)) => {
                            let owned_message = message.detach();
                            self.note_dispatched_message(&mut commit_state, &owned_message);
                            inflight += 1;

                            let completion_tx = completion_tx.clone();
                            let handler = handler.clone();
                            tokio::spawn(async move {
                                process_owned_message(handler, owned_message, completion_tx).await;
                            });
                        }
                        Some(Err(e)) => {
                            error!(?e, "Error receiving submit requested message");
                        }
                        None => {
                            stream_exhausted = true;
                        }
                    }
                }
            }
        }

        Ok(())
    }

    pub async fn consume_batch(
        &self,
        max_messages: usize,
        timeout: std::time::Duration,
    ) -> Result<Vec<TradeSubmitRequestedEvent>> {
        let mut events = Vec::with_capacity(max_messages.max(1));
        let mut stream = self.consumer.stream();
        let deadline = tokio::time::Instant::now() + timeout;

        while events.len() < max_messages.max(1) {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }

            match tokio::time::timeout(remaining, stream.next()).await {
                Ok(Some(Ok(message))) => {
                    if let Some(payload) = message.payload() {
                        match serde_json::from_slice::<TradeSubmitRequestedEvent>(payload) {
                            Ok(event) => events.push(event),
                            Err(e) => warn!(?e, "Failed to deserialize submit requested event"),
                        }
                    }
                }
                Ok(Some(Err(e))) => {
                    error!(?e, "Error receiving submit requested message");
                    break;
                }
                _ => break,
            }
        }

        Ok(events)
    }

    pub async fn commit(&self) -> Result<()> {
        self.consumer.commit_consumer_state(CommitMode::Sync)?;
        Ok(())
    }

    fn note_dispatched_message(
        &self,
        commit_state: &mut HashMap<(String, i32), PartitionCommitState>,
        message: &OwnedMessage,
    ) {
        let key = (message.topic().to_string(), message.partition());
        let entry = commit_state.entry(key).or_default();
        if entry.next_commit_offset.is_none() {
            entry.next_commit_offset = Some(message.offset());
        }
    }

    fn handle_completion(
        &self,
        commit_state: &mut HashMap<(String, i32), PartitionCommitState>,
        completion: Completion,
    ) {
        let key = (completion.topic.clone(), completion.partition);
        let entry = commit_state.entry(key).or_default();
        if entry.next_commit_offset.is_none() {
            entry.next_commit_offset = Some(completion.offset);
        }
        entry.completed_offsets.insert(completion.offset);

        let Some(mut next_offset) = entry.next_commit_offset else {
            return;
        };

        let mut advanced = false;
        while entry.completed_offsets.remove(&next_offset) {
            next_offset = next_offset.saturating_add(1);
            advanced = true;
        }

        if !advanced {
            return;
        }

        entry.next_commit_offset = Some(next_offset);

        let mut tpl = TopicPartitionList::new();
        if let Err(e) = tpl.add_partition_offset(
            &completion.topic,
            completion.partition,
            Offset::Offset(next_offset),
        ) {
            error!(
                ?e,
                topic = %completion.topic,
                partition = completion.partition,
                offset = next_offset,
                "Failed to build submit requested commit offset"
            );
            return;
        }

        if let Err(e) = self.consumer.commit(&tpl, CommitMode::Async) {
            error!(
                ?e,
                topic = %completion.topic,
                partition = completion.partition,
                offset = next_offset,
                "Failed to commit submit requested offset"
            );
        }
    }
}

async fn process_owned_message<F, Fut>(
    handler: F,
    message: OwnedMessage,
    completion_tx: mpsc::Sender<Completion>,
) where
    F: Fn(TradeSubmitRequestedEvent) -> Fut + Clone + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<()>> + Send + 'static,
{
    if let Some(payload) = message.payload() {
        match serde_json::from_slice::<TradeSubmitRequestedEvent>(payload) {
            Ok(event) => {
                if let Err(e) = handler(event).await {
                    error!(?e, "Error processing trade submit requested event");
                }
            }
            Err(e) => {
                warn!(?e, "Failed to deserialize trade submit requested event");
            }
        }
    }

    let completion = Completion {
        topic: message.topic().to_string(),
        partition: message.partition(),
        offset: message.offset(),
    };
    if let Err(e) = completion_tx.send(completion).await {
        error!(?e, "Failed to report submit requested completion");
    }
}
