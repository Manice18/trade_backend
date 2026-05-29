use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use indexer::utils::config::IndexerConfig;
use shared::AppError;
use solana_transaction_status::{TransactionConfirmationStatus, TransactionStatus};
use token_trading::TradingService;
use tokio::sync::{watch, RwLock};
use yellowstone_grpc_proto::prelude::{
    subscribe_update, CommitmentLevel, SubscribeRequest, SubscribeRequestFilterTransactions,
};

#[derive(Debug, Clone)]
pub struct PendingTradeSignature {
    pub signature: String,
    pub created_at_ms: i64,
    pub wallet_address: Option<String>,
}

#[derive(Debug, Clone)]
pub struct TradeConfirmationObservation {
    pub status: Option<TransactionStatus>,
    pub observed_at_ms: Option<i64>,
    pub source: &'static str,
    pub rpc_latency_ms: Option<u64>,
    pub used_rpc_fallback: bool,
}

#[derive(Debug, Clone)]
struct ObservedStatusEntry {
    status: TransactionStatus,
    observed_at_ms: i64,
    source: &'static str,
}

#[async_trait::async_trait]
pub trait TradeConfirmationSource: Send + Sync {
    async fn get_signature_observations(
        &self,
        signatures: &[PendingTradeSignature],
    ) -> Result<Vec<TradeConfirmationObservation>, AppError>;

    async fn register_signatures(&self, _signatures: &[String]) {}

    async fn register_wallets(&self, _wallets: &[String]) {}

    fn source_name(&self) -> &'static str;

    fn stream_health(&self) -> Option<bool> {
        None
    }
}

#[derive(Clone)]
pub struct RpcTradeConfirmationSource {
    trading_service: Arc<TradingService>,
}

impl RpcTradeConfirmationSource {
    pub fn new(trading_service: Arc<TradingService>) -> Self {
        Self { trading_service }
    }

    pub async fn get_signature_statuses_for_strings(
        &self,
        signatures: &[String],
    ) -> Result<Vec<Option<TransactionStatus>>, AppError> {
        self.trading_service
            .get_signature_statuses(signatures)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to fetch signature statuses: {e}")))
    }
}

#[async_trait::async_trait]
impl TradeConfirmationSource for RpcTradeConfirmationSource {
    async fn get_signature_observations(
        &self,
        signatures: &[PendingTradeSignature],
    ) -> Result<Vec<TradeConfirmationObservation>, AppError> {
        let values: Vec<String> = signatures
            .iter()
            .map(|entry| entry.signature.clone())
            .collect();
        let started_at = std::time::Instant::now();
        let observed_at_ms = chrono::Utc::now().timestamp_millis();
        let statuses = self.get_signature_statuses_for_strings(&values).await?;
        Ok(statuses
            .into_iter()
            .map(|status| TradeConfirmationObservation {
                status,
                observed_at_ms: Some(observed_at_ms),
                source: "rpc",
                rpc_latency_ms: Some(started_at.elapsed().as_millis() as u64),
                used_rpc_fallback: false,
            })
            .collect())
    }

    fn source_name(&self) -> &'static str {
        "rpc"
    }
}

#[derive(Clone)]
pub struct YellowstoneTradeConfirmationSource {
    healthy_fallback_delay: Duration,
    unhealthy_fallback_delay: Duration,
    rpc_fallback: RpcTradeConfirmationSource,
    desired_tx: watch::Sender<YellowstoneDesiredFilters>,
    desired_signatures: Arc<RwLock<HashSet<String>>>,
    statuses: Arc<RwLock<HashMap<String, ObservedStatusEntry>>>,
    stream_healthy: Arc<AtomicBool>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct YellowstoneDesiredFilters {
    signatures: Vec<String>,
}

impl YellowstoneTradeConfirmationSource {
    pub fn from_env(trading_service: Arc<TradingService>) -> anyhow::Result<Self> {
        let use_mainnet = stream_fun_hot_path_uses_mainnet();
        let endpoint_var = if use_mainnet {
            "YELLOWSTONE_GRPC_ENDPOINT"
        } else {
            "YELLOWSTONE_GRPC_ENDPOINT_DEVNET"
        };
        let x_token_var = if use_mainnet {
            "X_TOKEN_KEY"
        } else {
            "X_TOKEN_KEY_DEVNET"
        };

        let endpoint = std::env::var(endpoint_var).map_err(|_| {
            anyhow::anyhow!("{endpoint_var} must be set for Yellowstone confirmation")
        })?;
        let x_token = std::env::var(x_token_var)
            .ok()
            .filter(|value| !value.trim().is_empty());
        let healthy_fallback_delay = Duration::from_millis(
            std::env::var("TRADING_CONFIRM_FALLBACK_DELAY_MS")
                .ok()
                .and_then(|raw| raw.parse::<u64>().ok())
                .unwrap_or(1_000)
                .max(50),
        );
        let unhealthy_fallback_delay = Duration::from_millis(
            std::env::var("TRADING_CONFIRM_UNHEALTHY_FALLBACK_DELAY_MS")
                .ok()
                .and_then(|raw| raw.parse::<u64>().ok())
                .unwrap_or(100)
                .max(50),
        );
        let reconnect_backoff = Duration::from_millis(
            std::env::var("TRADING_CONFIRM_YELLOWSTONE_WAIT_MS")
                .ok()
                .and_then(|raw| raw.parse::<u64>().ok())
                .unwrap_or(300)
                .max(25),
        );

        let statuses = Arc::new(RwLock::new(HashMap::new()));
        let desired_signatures = Arc::new(RwLock::new(HashSet::new()));
        let stream_healthy = Arc::new(AtomicBool::new(false));
        let (desired_tx, desired_rx) = watch::channel(YellowstoneDesiredFilters::default());

        tokio::spawn(run_yellowstone_confirmation_stream(
            endpoint,
            x_token,
            desired_rx,
            statuses.clone(),
            stream_healthy.clone(),
            reconnect_backoff,
        ));

        Ok(Self {
            healthy_fallback_delay,
            unhealthy_fallback_delay,
            rpc_fallback: RpcTradeConfirmationSource::new(trading_service),
            desired_tx,
            desired_signatures,
            statuses,
            stream_healthy,
        })
    }

    async fn publish_current_desired_filters(&self) {
        let mut signatures = self
            .desired_signatures
            .read()
            .await
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        signatures.sort();

        let _ = self
            .desired_tx
            .send(YellowstoneDesiredFilters { signatures });
    }

    async fn replace_desired_filters(&self, desired_signatures: &[String]) {
        let desired_signature_set = desired_signatures.iter().cloned().collect::<HashSet<_>>();

        let mut signatures_guard = self.desired_signatures.write().await;
        if *signatures_guard == desired_signature_set {
            return;
        }
        *signatures_guard = desired_signature_set;
        drop(signatures_guard);

        self.publish_current_desired_filters().await;
    }
}

fn stream_fun_hot_path_uses_mainnet() -> bool {
    if let Ok(value) = std::env::var("STREAM_FUN_USE_MAINNET") {
        return value.trim().eq_ignore_ascii_case("true");
    }

    !std::env::var("IS_DEVNET")
        .unwrap_or_else(|_| "true".to_string())
        .trim()
        .eq_ignore_ascii_case("true")
}

#[async_trait::async_trait]
impl TradeConfirmationSource for YellowstoneTradeConfirmationSource {
    async fn get_signature_observations(
        &self,
        signatures: &[PendingTradeSignature],
    ) -> Result<Vec<TradeConfirmationObservation>, AppError> {
        let desired_signatures = normalize_signature_set(signatures);
        self.replace_desired_filters(&desired_signatures).await;

        let now_ms = chrono::Utc::now().timestamp_millis();
        let status_snapshot = self.statuses.read().await.clone();
        let stream_healthy = self.stream_healthy.load(Ordering::Relaxed);
        let fallback_delay = if stream_healthy {
            self.healthy_fallback_delay
        } else {
            self.unhealthy_fallback_delay
        };

        let mut fallback_signatures = Vec::new();
        let mut fallback_indices = Vec::new();
        let mut results = vec![
            TradeConfirmationObservation {
                status: None,
                observed_at_ms: None,
                source: "yellowstone",
                rpc_latency_ms: None,
                used_rpc_fallback: false,
            };
            signatures.len()
        ];

        for (idx, entry) in signatures.iter().enumerate() {
            if let Some(status) = status_snapshot.get(&entry.signature) {
                results[idx] = TradeConfirmationObservation {
                    status: Some(status.status.clone()),
                    observed_at_ms: Some(status.observed_at_ms),
                    source: status.source,
                    rpc_latency_ms: None,
                    used_rpc_fallback: false,
                };
                continue;
            }

            let age_ms = now_ms.saturating_sub(entry.created_at_ms).max(0) as u64;
            if age_ms >= fallback_delay.as_millis() as u64 {
                fallback_indices.push(idx);
                fallback_signatures.push(entry.signature.clone());
            }
        }

        if !fallback_signatures.is_empty() {
            crate::metrics::trading_lifecycle_metrics()
                .increment_confirm_rpc_fallback_total(fallback_signatures.len() as u64);
            let started_at = std::time::Instant::now();
            let fallback_statuses = self
                .rpc_fallback
                .get_signature_statuses_for_strings(&fallback_signatures)
                .await?;
            let rpc_latency_ms = started_at.elapsed().as_millis() as u64;
            let observed_at_ms = chrono::Utc::now().timestamp_millis();
            for (status_idx, status) in fallback_indices.into_iter().zip(fallback_statuses) {
                results[status_idx] = TradeConfirmationObservation {
                    status,
                    observed_at_ms: Some(observed_at_ms),
                    source: "rpc_fallback",
                    rpc_latency_ms: Some(rpc_latency_ms),
                    used_rpc_fallback: true,
                };
            }
        }

        Ok(results)
    }

    fn source_name(&self) -> &'static str {
        "yellowstone"
    }

    fn stream_health(&self) -> Option<bool> {
        Some(self.stream_healthy.load(Ordering::Relaxed))
    }

    async fn register_signatures(&self, signatures: &[String]) {
        if signatures.is_empty() {
            return;
        }

        let mut desired = self.desired_signatures.write().await;
        let mut changed = false;
        for signature in signatures {
            if desired.insert(signature.clone()) {
                changed = true;
            }
        }
        drop(desired);

        if changed {
            self.publish_current_desired_filters().await;
        }
    }

    async fn register_wallets(&self, wallets: &[String]) {
        let _ = wallets;
    }
}

pub fn build_trade_confirmation_source(
    trading_service: Arc<TradingService>,
) -> Arc<dyn TradeConfirmationSource> {
    let source_name = std::env::var("TRADING_CONFIRMATION_SOURCE")
        .unwrap_or_else(|_| "yellowstone".to_string())
        .trim()
        .to_ascii_lowercase();

    if source_name == "yellowstone" {
        match YellowstoneTradeConfirmationSource::from_env(trading_service.clone()) {
            Ok(source) => {
                return Arc::new(source) as Arc<dyn TradeConfirmationSource>;
            }
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    "Failed to initialize Yellowstone confirmation source; falling back to RPC"
                );
            }
        }
    }

    Arc::new(RpcTradeConfirmationSource::new(trading_service)) as Arc<dyn TradeConfirmationSource>
}

fn normalize_signature_set(signatures: &[PendingTradeSignature]) -> Vec<String> {
    let mut values: Vec<String> = signatures
        .iter()
        .map(|entry| entry.signature.clone())
        .collect();
    values.sort();
    values.dedup();
    values
}

async fn run_yellowstone_confirmation_stream(
    endpoint: String,
    x_token: Option<String>,
    mut desired_rx: watch::Receiver<YellowstoneDesiredFilters>,
    statuses: Arc<RwLock<HashMap<String, ObservedStatusEntry>>>,
    stream_healthy: Arc<AtomicBool>,
    reconnect_backoff: Duration,
) {
    loop {
        let desired = desired_rx.borrow().clone();
        retain_desired_statuses(&statuses, &desired.signatures).await;

        if desired.signatures.is_empty() {
            stream_healthy.store(false, Ordering::Relaxed);
            if desired_rx.changed().await.is_err() {
                return;
            }
            continue;
        }

        let client = IndexerConfig::setup_geyser_client(
            &endpoint,
            x_token.clone(),
            None,
            Some("gzip"),
            Some(5_000),
            Some(4 * 1024 * 1024),
        )
        .await;

        let mut client = match client {
            Ok(client) => client,
            Err(error) => {
                stream_healthy.store(false, Ordering::Relaxed);
                tracing::warn!(error = %error, "Failed to connect Yellowstone confirmation stream");
                tokio::time::sleep(reconnect_backoff).await;
                continue;
            }
        };

        let (mut subscribe_tx, mut subscribe_rx) = match client.subscribe().await {
            Ok(value) => value,
            Err(error) => {
                stream_healthy.store(false, Ordering::Relaxed);
                tracing::warn!(error = %error, "Failed to open Yellowstone confirmation subscription");
                tokio::time::sleep(reconnect_backoff).await;
                continue;
            }
        };

        if let Err(error) = subscribe_tx
            .send(build_yellowstone_confirmation_request(&desired.signatures))
            .await
        {
            stream_healthy.store(false, Ordering::Relaxed);
            tracing::warn!(error = %error, "Failed to send Yellowstone confirmation subscription");
            tokio::time::sleep(reconnect_backoff).await;
            continue;
        }

        stream_healthy.store(true, Ordering::Relaxed);

        tracing::info!(
            tracked_signatures = desired.signatures.len(),
            "Yellowstone confirmation stream subscribed"
        );

        loop {
            tokio::select! {
                changed = desired_rx.changed() => {
                    if changed.is_err() {
                        return;
                    }

                    let desired = desired_rx.borrow().clone();
                    retain_desired_statuses(&statuses, &desired.signatures).await;

                    if desired.signatures.is_empty() {
                        stream_healthy.store(false, Ordering::Relaxed);
                        tracing::debug!("Yellowstone confirmation stream entering idle mode");
                        break;
                    }

                    if let Err(error) = subscribe_tx
                        .send(build_yellowstone_confirmation_request(&desired.signatures))
                        .await
                    {
                        stream_healthy.store(false, Ordering::Relaxed);
                        tracing::warn!(
                            error = %error,
                            tracked_signatures = desired.signatures.len(),
                            "Failed to update Yellowstone confirmation subscription"
                        );
                        break;
                    }

                    stream_healthy.store(true, Ordering::Relaxed);
                    tracing::debug!(
                        tracked_signatures = desired.signatures.len(),
                        "Updated Yellowstone confirmation subscription"
                    );
                }
                update = subscribe_rx.next() => {
                    match update {
                        Some(Ok(update)) => {
                            if let Some(subscribe_update::UpdateOneof::TransactionStatus(tx)) = update.update_oneof {
                                let signature = bs58::encode(&tx.signature).into_string();
                                let err = match tx.err.as_ref() {
                                    Some(value) => match bincode::deserialize(&value.err) {
                                        Ok(err) => Some(err),
                                        Err(error) => {
                                            tracing::warn!(error = %error, signature = %signature, "Failed to decode Yellowstone transaction error");
                                            None
                                        }
                                    },
                                    None => None,
                                };

                                let status = TransactionStatus {
                                    slot: tx.slot,
                                    confirmations: Some(1),
                                    status: match err.clone() {
                                        Some(error) => Err(error),
                                        None => Ok(()),
                                    },
                                    err,
                                    confirmation_status: Some(TransactionConfirmationStatus::Confirmed),
                                };
                                statuses.write().await.insert(
                                    signature,
                                    ObservedStatusEntry {
                                        status,
                                        observed_at_ms: chrono::Utc::now().timestamp_millis(),
                                        source: "yellowstone",
                                    },
                                );
                            }
                        }
                        Some(Err(error)) => {
                            stream_healthy.store(false, Ordering::Relaxed);
                            tracing::warn!(error = %error, "Yellowstone confirmation stream receive failed");
                            break;
                        }
                        None => {
                            stream_healthy.store(false, Ordering::Relaxed);
                            tracing::warn!("Yellowstone confirmation stream closed");
                            break;
                        }
                    }
                }
            }
        }
    }
}

fn build_yellowstone_confirmation_request(signatures: &[String]) -> SubscribeRequest {
    let transactions_status = signatures
        .iter()
        .enumerate()
        .map(|(idx, signature)| {
            (
                format!("sig_{idx}"),
                SubscribeRequestFilterTransactions {
                    signature: Some(signature.clone()),
                    ..Default::default()
                },
            )
        })
        .collect::<HashMap<_, _>>();

    SubscribeRequest {
        transactions_status,
        commitment: Some(CommitmentLevel::Confirmed.into()),
        ..Default::default()
    }
}

async fn retain_desired_statuses(
    statuses: &Arc<RwLock<HashMap<String, ObservedStatusEntry>>>,
    desired: &[String],
) {
    let desired_set: HashSet<String> = desired.iter().cloned().collect();
    let mut guard = statuses.write().await;
    guard.retain(|signature, _| desired_set.contains(signature));
}

#[cfg(test)]
mod tests {
    use super::build_yellowstone_confirmation_request;

    #[test]
    fn yellowstone_request_includes_only_signature_filters() {
        let request = build_yellowstone_confirmation_request(&["sig-1".to_string()]);

        assert_eq!(request.transactions_status.len(), 1);
        assert!(request
            .transactions_status
            .values()
            .any(|filter| filter.signature.as_deref() == Some("sig-1")));
        assert!(request
            .transactions_status
            .values()
            .all(|filter| filter.account_include.is_empty()));
    }
}
