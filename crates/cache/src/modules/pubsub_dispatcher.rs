//! PubSub Dispatcher for efficient WebSocket scaling.
//!
//! This module provides a shared PubSub connection that multiplexes messages
//! to multiple WebSocket clients, preventing the connection explosion problem
//! where each client would create its own Redis PubSub connection.
//!
//! Architecture:
//! ```text
//!                    ┌─────────────────────────────────┐
//!                    │   PubSubDispatcher              │
//!                    │   (Single Redis Connection)     │
//!                    └────────────┬────────────────────┘
//!                                 │
//!              ┌──────────────────┼──────────────────┐
//!              ▼                  ▼                  ▼
//!     ┌─────────────┐    ┌─────────────┐    ┌─────────────┐
//!     │ WebSocket 1 │    │ WebSocket 2 │    │ WebSocket N │
//!     │ (channel A) │    │ (channel A) │    │ (channel B) │
//!     └─────────────┘    └─────────────┘    └─────────────┘
//! ```

use anyhow::Result;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc, RwLock};
use tracing::{debug, error, info, warn};

/// Configuration for the PubSub dispatcher.
#[derive(Debug, Clone)]
pub struct PubSubDispatcherConfig {
    /// Whether the dispatcher is enabled (feature flag)
    pub enabled: bool,
    /// Maximum number of channels to subscribe to
    pub max_channels: usize,
    /// Buffer size for broadcast channels
    pub broadcast_buffer_size: usize,
    /// Command channel buffer size
    pub command_buffer_size: usize,
}

impl Default for PubSubDispatcherConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_channels: 10_000,
            broadcast_buffer_size: 1024,
            command_buffer_size: 256,
        }
    }
}

impl PubSubDispatcherConfig {
    /// Load configuration from environment variables.
    pub fn from_env() -> Self {
        Self {
            enabled: std::env::var("OHLC_PUBSUB_DISPATCHER_ENABLED")
                .map(|v| v.to_lowercase() != "false" && v != "0")
                .unwrap_or(true),
            max_channels: std::env::var("OHLC_PUBSUB_MAX_CHANNELS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(10_000),
            broadcast_buffer_size: std::env::var("OHLC_PUBSUB_BROADCAST_BUFFER")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(1024),
            command_buffer_size: std::env::var("OHLC_PUBSUB_COMMAND_BUFFER")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(256),
        }
    }
}

/// Commands sent to the dispatcher task.
#[derive(Debug)]
enum DispatcherCommand {
    /// Subscribe to a channel
    Subscribe {
        channel: String,
        response: tokio::sync::oneshot::Sender<broadcast::Receiver<String>>,
    },
    /// Unsubscribe from a channel (decrements ref count)
    Unsubscribe { channel: String },
    /// Get statistics
    GetStats {
        response: tokio::sync::oneshot::Sender<DispatcherStats>,
    },
    /// Shutdown the dispatcher
    Shutdown,
}

/// Statistics about the dispatcher.
#[derive(Debug, Clone, Default)]
pub struct DispatcherStats {
    pub active_channels: usize,
    pub total_subscribers: u64,
    pub messages_dispatched: u64,
    pub subscribe_calls: u64,
    pub unsubscribe_calls: u64,
    /// Count of unsubscribe attempts that failed initially (needed retry)
    pub failed_unsubscribe_retries: u64,
}

/// Internal state for a channel.
struct ChannelState {
    /// Broadcast sender for this channel
    sender: broadcast::Sender<String>,
    /// Number of active subscribers
    subscriber_count: usize,
}

/// A handle for a subscription that automatically unsubscribes on drop.
pub struct Subscription {
    channel: String,
    receiver: broadcast::Receiver<String>,
    command_tx: mpsc::Sender<DispatcherCommand>,
}

impl Subscription {
    /// Receive the next message from this subscription.
    pub async fn recv(&mut self) -> Option<String> {
        match self.receiver.recv().await {
            Ok(msg) => Some(msg),
            Err(broadcast::error::RecvError::Lagged(n)) => {
                warn!(channel = %self.channel, lagged = n, "Subscription lagged behind");
                // Try again after lag
                self.receiver.recv().await.ok()
            }
            Err(broadcast::error::RecvError::Closed) => None,
        }
    }

    /// Get the channel name.
    pub fn channel(&self) -> &str {
        &self.channel
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        // Try to send unsubscribe command synchronously first
        match self.command_tx.try_send(DispatcherCommand::Unsubscribe {
            channel: self.channel.clone(),
        }) {
            Ok(_) => {
                // Successfully sent
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                // Buffer is full - spawn async retry task
                // This prevents subscriber count leaks under high disconnect churn
                let command_tx = self.command_tx.clone();
                let channel = self.channel.clone();

                tokio::spawn(async move {
                    // Exponential backoff retry: 10ms, 20ms, 40ms
                    for attempt in 0..3u32 {
                        tokio::time::sleep(std::time::Duration::from_millis(10 * (1 << attempt)))
                            .await;

                        match command_tx
                            .send(DispatcherCommand::Unsubscribe {
                                channel: channel.clone(),
                            })
                            .await
                        {
                            Ok(_) => {
                                debug!(
                                    channel = %channel,
                                    attempt = attempt + 1,
                                    "Unsubscribe succeeded after retry"
                                );
                                return;
                            }
                            Err(_) => {
                                // Dispatcher may have shut down
                                if attempt == 2 {
                                    warn!(
                                        channel = %channel,
                                        "Failed to unsubscribe after 3 retries, dispatcher may be down"
                                    );
                                }
                            }
                        }
                    }
                });
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                // Dispatcher shut down, nothing to do
            }
        }
    }
}

/// The PubSub dispatcher manages shared Redis PubSub connections.
#[derive(Clone)]
pub struct PubSubDispatcher {
    config: PubSubDispatcherConfig,
    command_tx: mpsc::Sender<DispatcherCommand>,
    stats: Arc<DispatcherStatsInner>,
}

struct DispatcherStatsInner {
    messages_dispatched: AtomicU64,
    subscribe_calls: AtomicU64,
    unsubscribe_calls: AtomicU64,
    /// Tracks unsubscribe attempts that failed try_send and needed retry
    failed_unsubscribe_retries: AtomicU64,
}

impl PubSubDispatcher {
    /// Create a new dispatcher with Redis connection.
    ///
    /// This spawns a background task that manages the actual PubSub connection.
    pub async fn new(redis_url: &str, config: PubSubDispatcherConfig) -> Result<Self> {
        let (command_tx, command_rx) = mpsc::channel(config.command_buffer_size);
        let stats = Arc::new(DispatcherStatsInner {
            messages_dispatched: AtomicU64::new(0),
            subscribe_calls: AtomicU64::new(0),
            unsubscribe_calls: AtomicU64::new(0),
            failed_unsubscribe_retries: AtomicU64::new(0),
        });

        let redis_url = redis_url.to_string();
        let config_clone = config.clone();
        let stats_clone = stats.clone();

        // Spawn the dispatcher task
        tokio::spawn(async move {
            if let Err(e) =
                run_dispatcher_task(redis_url, config_clone, command_rx, stats_clone).await
            {
                error!(error = %e, "PubSub dispatcher task failed");
            }
        });

        info!(
            enabled = config.enabled,
            max_channels = config.max_channels,
            "PubSub dispatcher initialized"
        );

        Ok(Self {
            config,
            command_tx,
            stats,
        })
    }

    /// Subscribe to a channel.
    ///
    /// Returns a Subscription handle that automatically unsubscribes on drop.
    pub async fn subscribe(&self, channel: &str) -> Result<Subscription> {
        self.stats.subscribe_calls.fetch_add(1, Ordering::Relaxed);

        let (response_tx, response_rx) = tokio::sync::oneshot::channel();

        self.command_tx
            .send(DispatcherCommand::Subscribe {
                channel: channel.to_string(),
                response: response_tx,
            })
            .await
            .map_err(|_| anyhow::anyhow!("Dispatcher task not running"))?;

        let receiver = response_rx
            .await
            .map_err(|_| anyhow::anyhow!("Failed to receive subscription"))?;

        Ok(Subscription {
            channel: channel.to_string(),
            receiver,
            command_tx: self.command_tx.clone(),
        })
    }

    /// Get current statistics.
    pub async fn stats(&self) -> Result<DispatcherStats> {
        let (response_tx, response_rx) = tokio::sync::oneshot::channel();

        self.command_tx
            .send(DispatcherCommand::GetStats {
                response: response_tx,
            })
            .await
            .map_err(|_| anyhow::anyhow!("Dispatcher task not running"))?;

        response_rx
            .await
            .map_err(|_| anyhow::anyhow!("Failed to get stats"))
    }

    /// Check if the dispatcher is enabled.
    pub fn is_enabled(&self) -> bool {
        self.config.enabled
    }

    /// Shutdown the dispatcher gracefully.
    pub async fn shutdown(&self) {
        let _ = self.command_tx.send(DispatcherCommand::Shutdown).await;
    }
}

/// The main dispatcher task that manages the Redis PubSub connection.
///
/// Uses pattern subscription (PSUBSCRIBE) to receive all OHLC channel messages
/// with a single subscription. Client-side routing dispatches messages to the
/// appropriate broadcast channels.
async fn run_dispatcher_task(
    redis_url: String,
    config: PubSubDispatcherConfig,
    mut command_rx: mpsc::Receiver<DispatcherCommand>,
    stats: Arc<DispatcherStatsInner>,
) -> Result<()> {
    use futures::StreamExt;

    let client = redis::Client::open(redis_url.as_str())?;
    let mut pubsub = client.get_async_pubsub().await?;

    // Subscribe to OHLC pattern - captures all ohlc:* channels
    // Pattern: ohlc:{token_mint}:{interval_ms}
    pubsub.psubscribe("ohlc:*").await?;
    info!("PubSub dispatcher subscribed to pattern: ohlc:*");

    pubsub.psubscribe("external_live_ohlc:*").await?;
    info!("PubSub dispatcher subscribed to pattern: external_live_ohlc:*");

    // Subscribe to token details pattern - captures all token_details:* channels
    // Pattern: token_details:{token_mint}
    pubsub.psubscribe("token_details:*").await?;
    info!("PubSub dispatcher subscribed to pattern: token_details:*");

    // Channel state: channel name -> (broadcast sender, subscriber count)
    // Note: We use client-side filtering since we're using pattern subscription
    let channels: Arc<RwLock<HashMap<String, ChannelState>>> =
        Arc::new(RwLock::new(HashMap::new()));
    let channels_clone = channels.clone();

    // Get message stream
    let mut msg_stream = pubsub.on_message();

    loop {
        tokio::select! {
            // Handle commands
            Some(cmd) = command_rx.recv() => {
                match cmd {
                    DispatcherCommand::Subscribe { channel, response } => {
                        let mut channels_guard = channels_clone.write().await;

                        let receiver = if let Some(state) = channels_guard.get_mut(&channel) {
                            // Channel already has subscribers
                            state.subscriber_count += 1;
                            debug!(
                                channel = %channel,
                                subscribers = state.subscriber_count,
                                "Added subscriber to existing channel"
                            );
                            state.sender.subscribe()
                        } else {
                            // New channel
                            if channels_guard.len() >= config.max_channels {
                                error!(
                                    channel = %channel,
                                    max = config.max_channels,
                                    "Max channels reached, cannot subscribe"
                                );
                                let (tx, rx) = broadcast::channel(1);
                                drop(tx);
                                rx
                            } else {
                                let (tx, rx) = broadcast::channel(config.broadcast_buffer_size);
                                channels_guard.insert(channel.clone(), ChannelState {
                                    sender: tx,
                                    subscriber_count: 1,
                                });
                                debug!(
                                    channel = %channel,
                                    total_channels = channels_guard.len(),
                                    "New channel registered"
                                );
                                rx
                            }
                        };

                        let _ = response.send(receiver);
                    }

                    DispatcherCommand::Unsubscribe { channel } => {
                        stats.unsubscribe_calls.fetch_add(1, Ordering::Relaxed);

                        let mut channels_guard = channels_clone.write().await;

                        if let Some(state) = channels_guard.get_mut(&channel) {
                            state.subscriber_count = state.subscriber_count.saturating_sub(1);

                            if state.subscriber_count == 0 {
                                channels_guard.remove(&channel);
                                debug!(
                                    channel = %channel,
                                    total_channels = channels_guard.len(),
                                    "Channel removed (no more subscribers)"
                                );
                            } else {
                                debug!(
                                    channel = %channel,
                                    remaining_subscribers = state.subscriber_count,
                                    "Subscriber removed"
                                );
                            }
                        }
                    }

                    DispatcherCommand::GetStats { response } => {
                        let channels_guard = channels_clone.read().await;
                        let total_subscribers: usize = channels_guard
                            .values()
                            .map(|s| s.subscriber_count)
                            .sum();

                        let stats_snapshot = DispatcherStats {
                            active_channels: channels_guard.len(),
                            total_subscribers: total_subscribers as u64,
                            messages_dispatched: stats.messages_dispatched.load(Ordering::Relaxed),
                            subscribe_calls: stats.subscribe_calls.load(Ordering::Relaxed),
                            unsubscribe_calls: stats.unsubscribe_calls.load(Ordering::Relaxed),
                            failed_unsubscribe_retries: stats.failed_unsubscribe_retries.load(Ordering::Relaxed),
                        };

                        let _ = response.send(stats_snapshot);
                    }

                    DispatcherCommand::Shutdown => {
                        info!("PubSub dispatcher shutting down");
                        break;
                    }
                }
            }

            // Handle messages from Redis
            msg = msg_stream.next() => {
                match msg {
                    Some(msg) => {
                        let channel: String = msg.get_channel_name().to_string();
                        let payload: String = msg.get_payload().unwrap_or_default();

                        // Route message to registered subscribers
                        let channels_guard = channels_clone.read().await;
                        if let Some(state) = channels_guard.get(&channel) {
                            let _ = state.sender.send(payload);
                            stats.messages_dispatched.fetch_add(1, Ordering::Relaxed);
                        }
                        // Note: Messages for channels without subscribers are silently dropped
                        // This is expected behavior with pattern subscription
                    }
                    None => {
                        error!("Redis PubSub stream ended unexpectedly");
                        break;
                    }
                }
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_config_default() {
        let config = PubSubDispatcherConfig::default();
        assert!(config.enabled);
        assert_eq!(config.max_channels, 10_000);
        assert_eq!(config.broadcast_buffer_size, 1024);
    }

    #[test]
    fn test_stats_default() {
        let stats = DispatcherStats::default();
        assert_eq!(stats.active_channels, 0);
        assert_eq!(stats.total_subscribers, 0);
        assert_eq!(stats.messages_dispatched, 0);
    }
}
