use crate::jobs::spawn_with_hub;
use anyhow::Result;
use axum::extract::ws::{Message, WebSocket};
use cache::DistributedCacheService;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use shared::types::WebSocketMessage;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc, RwLock};
use uuid::Uuid;

/// WebSocket configuration constants
const WS_PING_INTERVAL_SECS: u64 = 30;
const WS_PONG_TIMEOUT_SECS: u64 = 90;
const WS_DIRECT_MESSAGE_BUFFER: usize = 64;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum DistributedWebSocketEvent {
    UserNotification {
        user_id: Uuid,
        message: WebSocketMessage,
    },
    GlobalBroadcast {
        message: WebSocketMessage,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct EventEnvelope {
    origin_instance: String,
    event: DistributedWebSocketEvent,
}

#[derive(Clone)]
pub struct DistributedWebSocketManager {
    // Local connections on this server instance
    local_connections: Arc<RwLock<HashMap<Uuid, LocalConnection>>>,
    // Redis for cross-instance messaging
    cache_service: Arc<DistributedCacheService>,
    // Local broadcast channel for this instance
    local_broadcaster: broadcast::Sender<DistributedWebSocketEvent>,
    // Instance ID for identifying this server
    instance_id: String,
}

#[derive(Debug)]
#[allow(dead_code)]
struct LocalConnection {
    connection_id: Uuid,
    connection_type: ConnectionType,
    sender: mpsc::Sender<WebSocketMessage>,
    user_id: Option<Uuid>,
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
enum ConnectionType {
    UserNotifications { user_id: Uuid },
}

impl DistributedWebSocketManager {
    pub fn new(cache_service: Arc<DistributedCacheService>) -> Self {
        let (local_broadcaster, _) = broadcast::channel(10000);
        let instance_id = format!("ws_instance_{}", Uuid::new_v4());

        Self {
            local_connections: Arc::new(RwLock::new(HashMap::new())),
            cache_service,
            local_broadcaster,
            instance_id,
        }
    }

    // Start the Redis subscriber to listen for cross-instance messages
    pub async fn start_redis_subscriber(&self) -> Result<()> {
        let cache_service = self.cache_service.clone();
        let local_broadcaster = self.local_broadcaster.clone();
        let instance_id = self.instance_id.clone();

        spawn_with_hub(async move {
            if let Err(e) =
                Self::redis_subscriber_loop(cache_service, local_broadcaster, instance_id).await
            {
                tracing::error!("Redis subscriber loop failed: {}", e);
            }
        });

        Ok(())
    }

    async fn redis_subscriber_loop(
        cache_service: Arc<DistributedCacheService>,
        local_broadcaster: broadcast::Sender<DistributedWebSocketEvent>,
        instance_id: String,
    ) -> Result<()> {
        let channels = vec![
            "ws:user_notifications".to_string(),
            "ws:global_broadcast".to_string(),
        ];

        loop {
            match cache_service
                .subscribe_to_websocket_messages(channels.clone())
                .await
            {
                Ok(mut pubsub) => {
                    while let Some(msg) = pubsub.on_message().next().await {
                        let payload: String = msg.get_payload()?;

                        if let Ok(envelope) = serde_json::from_str::<EventEnvelope>(&payload) {
                            if envelope.origin_instance != instance_id {
                                let _ = local_broadcaster.send(envelope.event);
                            }
                        }
                    }
                    tracing::warn!(
                        "Redis pubsub stream ended for instance {}, retrying...",
                        instance_id
                    );
                    tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
                }
                Err(e) => {
                    tracing::warn!("Redis pubsub connection closed, reconnecting...");
                    tracing::debug!(error = %e, "Redis pubsub subscribe error");
                    tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
                }
            }
        }

        #[allow(unreachable_code)]
        Ok(())
    }

    pub async fn register_user_notifications_connection(
        &self,
        user_id: Uuid,
        websocket: WebSocket,
    ) -> Result<()> {
        let connection_id = Uuid::new_v4();
        let (tx, rx) = mpsc::channel(WS_DIRECT_MESSAGE_BUFFER);

        // Store the connection
        {
            let mut connections = self.local_connections.write().await;
            connections.insert(
                connection_id,
                LocalConnection {
                    connection_id,
                    connection_type: ConnectionType::UserNotifications { user_id },
                    sender: tx.clone(),
                    user_id: Some(user_id),
                },
            );
        }

        // Handle the WebSocket in a separate task
        let manager = self.clone();
        spawn_with_hub(async move {
            if let Err(e) = manager
                .handle_user_notifications_websocket(connection_id, user_id, websocket, rx)
                .await
            {
                tracing::error!("WebSocket error for user {}: {}", user_id, e);
            }

            // Clean up connection
            manager
                .local_connections
                .write()
                .await
                .remove(&connection_id);
        });

        Ok(())
    }

    // Handle user notifications WebSocket
    async fn handle_user_notifications_websocket(
        &self,
        connection_id: Uuid,
        user_id: Uuid,
        mut websocket: WebSocket,
        mut message_receiver: mpsc::Receiver<WebSocketMessage>,
    ) -> Result<()> {
        let mut local_receiver = self.local_broadcaster.subscribe();
        let mut ping_interval = tokio::time::interval(Duration::from_secs(WS_PING_INTERVAL_SECS));

        // Track last client activity for timeout detection
        let mut last_client_activity = Instant::now();
        let pong_timeout = Duration::from_secs(WS_PONG_TIMEOUT_SECS);

        tracing::info!(
            "User notifications WebSocket connection established: user={}, connection={}",
            user_id,
            connection_id
        );

        // Send welcome message
        let welcome_msg = serde_json::json!({
            "type": "welcome",
            "user_id": user_id,
            "message": "Connected to notifications"
        });

        if websocket
            .send(Message::Text(welcome_msg.to_string().into()))
            .await
            .is_err()
        {
            return Ok(());
        }

        loop {
            tokio::select! {
                // Handle incoming WebSocket messages from client
                msg = websocket.recv() => {
                    match msg {
                        Some(Ok(Message::Text(text))) => {
                            // Any message from client counts as activity
                            last_client_activity = Instant::now();
                            tracing::debug!("Received message from user {}: {}", user_id, text);
                            // Handle user actions (e.g., subscribe to streamers)
                        }
                        Some(Ok(Message::Pong(_))) => {
                            // WebSocket protocol-level pong (binary)
                            last_client_activity = Instant::now();
                            tracing::trace!(user_id = %user_id, "Received protocol pong from client");
                        }
                        Some(Ok(Message::Close(_))) => {
                            tracing::info!("User {} notifications WebSocket closed", user_id);
                            break;
                        }
                        Some(Err(e)) => {
                            tracing::error!("User {} notifications WebSocket error: {}", user_id, e);
                            break;
                        }
                        None => break,
                        _ => {}
                    }
                }

                // Handle messages from local broadcast (from Redis)
                event = local_receiver.recv() => {
                    match event {
                        Ok(DistributedWebSocketEvent::UserNotification { user_id: msg_user_id, message }) => {
                            if msg_user_id == user_id {
                                if let Ok(msg_json) = serde_json::to_string(&message) {
                                    if websocket.send(Message::Text(msg_json.into())).await.is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                        Ok(DistributedWebSocketEvent::GlobalBroadcast { message }) => {
                            if let Ok(msg_json) = serde_json::to_string(&message) {
                                if websocket.send(Message::Text(msg_json.into())).await.is_err() {
                                    break;
                                }
                            }
                        }
                        _ => {} // Ignore stream updates in user notifications context
                    }
                }

                // Handle direct messages to this connection
                msg = message_receiver.recv() => {
                    if let Some(message) = msg {
                        if let Ok(msg_json) = serde_json::to_string(&message) {
                            if websocket.send(Message::Text(msg_json.into())).await.is_err() {
                                break;
                            }
                        }
                    }
                }

                // Send periodic ping and check for client timeout
                _ = ping_interval.tick() => {
                    // Check if client has been unresponsive for too long
                    if last_client_activity.elapsed() > pong_timeout {
                        tracing::warn!(
                            user_id = %user_id,
                            connection_id = %connection_id,
                            elapsed_secs = last_client_activity.elapsed().as_secs(),
                            timeout_secs = WS_PONG_TIMEOUT_SECS,
                            "Client unresponsive, disconnecting"
                        );
                        // Send close frame before disconnecting
                        let _ = websocket.send(Message::Close(Some(axum::extract::ws::CloseFrame {
                            code: 1000,
                            reason: "Connection timeout - no response to ping".into(),
                        }))).await;
                        break;
                    }

                    // Send ping
                    if websocket
                        .send(Message::Ping(Vec::<u8>::new().into()))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        }

        tracing::info!(
            "User notifications WebSocket connection closed: user={}, connection={}",
            user_id,
            connection_id
        );
        Ok(())
    }

    // Broadcast methods for distributing messages across all instances

    pub async fn broadcast_user_notification(
        &self,
        user_id: Uuid,
        message: WebSocketMessage,
    ) -> Result<()> {
        let event = DistributedWebSocketEvent::UserNotification { user_id, message };
        let envelope = EventEnvelope {
            origin_instance: self.instance_id.clone(),
            event: event.clone(),
        };
        let payload = serde_json::to_string(&envelope)?;

        self.cache_service
            .broadcast_websocket_message("ws:user_notifications", &payload)
            .await?;

        // Also send to local connections immediately
        let _ = self.local_broadcaster.send(event);

        Ok(())
    }

    pub async fn broadcast_global_message(&self, message: WebSocketMessage) -> Result<()> {
        let event = DistributedWebSocketEvent::GlobalBroadcast { message };
        let envelope = EventEnvelope {
            origin_instance: self.instance_id.clone(),
            event: event.clone(),
        };
        let payload = serde_json::to_string(&envelope)?;

        self.cache_service
            .broadcast_websocket_message("ws:global_broadcast", &payload)
            .await?;

        // Also send to local connections immediately
        let _ = self.local_broadcaster.send(event);

        Ok(())
    }

    // Analytics and monitoring
    #[allow(dead_code)]
    pub async fn get_connection_stats(&self) -> ConnectionStats {
        let connections = self.local_connections.read().await;
        let user_connections = connections.len();

        ConnectionStats {
            total_connections: connections.len(),
            user_connections,
            instance_id: self.instance_id.clone(),
        }
    }

    pub fn subscribe_to_events(&self) -> broadcast::Receiver<DistributedWebSocketEvent> {
        self.local_broadcaster.subscribe()
    }
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct ConnectionStats {
    pub total_connections: usize,
    pub user_connections: usize,
    pub instance_id: String,
}
