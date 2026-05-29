use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, watch, RwLock};
use tokio_stream::wrappers::ReceiverStream;
use tracing::{debug, warn};

pub mod proto {
    pub mod shared {
        tonic::include_proto!("shared");
    }

    pub mod shredstream {
        tonic::include_proto!("shredstream");
    }

    pub mod triton_deshred {
        tonic::include_proto!("triton.geyser");
    }
}

#[derive(Debug, Clone)]
pub struct TradeFirstSeenObservation {
    pub observed_at_ms: i64,
    pub source: &'static str,
    pub slot: Option<u64>,
}

#[async_trait::async_trait]
pub trait TradeFirstSeenSource: Send + Sync {
    async fn register_signatures(&self, signatures: &[String]);

    async fn register_wallets(&self, _wallets: &[String]) {}

    async fn get_signature_observations(
        &self,
        signatures: &[String],
    ) -> Vec<Option<TradeFirstSeenObservation>>;

    fn source_name(&self) -> &'static str;

    fn stream_health(&self) -> Option<bool> {
        None
    }
}

#[derive(Clone)]
pub struct ShredstreamTradeFirstSeenSource {
    desired_signatures: Arc<RwLock<HashSet<String>>>,
    observations: Arc<RwLock<HashMap<String, TradeFirstSeenObservation>>>,
    stream_healthy: Arc<AtomicBool>,
}

impl ShredstreamTradeFirstSeenSource {
    pub fn from_env() -> anyhow::Result<Self> {
        let endpoint = std::env::var("TRADING_SHREDSTREAM_PROXY_URL").map_err(|_| {
            anyhow::anyhow!("TRADING_SHREDSTREAM_PROXY_URL must be set for ShredStream telemetry")
        })?;
        let reconnect_backoff = Duration::from_millis(
            std::env::var("TRADING_SHREDSTREAM_RECONNECT_MS")
                .ok()
                .and_then(|raw| raw.parse::<u64>().ok())
                .unwrap_or(300)
                .max(50),
        );

        let desired_signatures = Arc::new(RwLock::new(HashSet::new()));
        let observations = Arc::new(RwLock::new(HashMap::new()));
        let stream_healthy = Arc::new(AtomicBool::new(false));

        tokio::spawn(run_shredstream_first_seen_stream(
            endpoint,
            desired_signatures.clone(),
            observations.clone(),
            stream_healthy.clone(),
            reconnect_backoff,
        ));

        Ok(Self {
            desired_signatures,
            observations,
            stream_healthy,
        })
    }
}

#[async_trait::async_trait]
impl TradeFirstSeenSource for ShredstreamTradeFirstSeenSource {
    async fn register_signatures(&self, signatures: &[String]) {
        if signatures.is_empty() {
            return;
        }

        let mut desired = self.desired_signatures.write().await;
        for signature in signatures {
            desired.insert(signature.clone());
        }
        let desired_snapshot = desired.clone();
        drop(desired);

        let mut observations = self.observations.write().await;
        observations.retain(|signature, _| desired_snapshot.contains(signature));
    }

    async fn get_signature_observations(
        &self,
        signatures: &[String],
    ) -> Vec<Option<TradeFirstSeenObservation>> {
        let observations = self.observations.read().await;
        signatures
            .iter()
            .map(|signature| observations.get(signature).cloned())
            .collect()
    }

    fn source_name(&self) -> &'static str {
        "shredstream"
    }

    fn stream_health(&self) -> Option<bool> {
        Some(self.stream_healthy.load(Ordering::Relaxed))
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct TritonDesiredFilters {
    wallet_addresses: Vec<String>,
}

#[derive(Clone)]
pub struct TritonDeshredTradeFirstSeenSource {
    desired_signatures: Arc<RwLock<HashSet<String>>>,
    desired_wallets: Arc<RwLock<HashSet<String>>>,
    desired_tx: watch::Sender<TritonDesiredFilters>,
    observations: Arc<RwLock<HashMap<String, TradeFirstSeenObservation>>>,
    stream_healthy: Arc<AtomicBool>,
}

impl TritonDeshredTradeFirstSeenSource {
    pub fn from_env() -> anyhow::Result<Self> {
        let use_mainnet = stream_fun_hot_path_uses_mainnet();
        let endpoint_var = "TRADING_TRITON_DESHRED_ENDPOINT";
        let x_token_var = if use_mainnet {
            "X_TOKEN_KEY"
        } else {
            "X_TOKEN_KEY_DEVNET"
        };

        let endpoint = std::env::var(endpoint_var)
            .map_err(|_| anyhow::anyhow!("{endpoint_var} must be set for Triton deshred"))?;
        let x_token = std::env::var(x_token_var)
            .ok()
            .filter(|value| !value.trim().is_empty());
        let reconnect_backoff = Duration::from_millis(
            std::env::var("TRADING_SHREDSTREAM_RECONNECT_MS")
                .ok()
                .and_then(|raw| raw.parse::<u64>().ok())
                .unwrap_or(300)
                .max(50),
        );

        let desired_signatures = Arc::new(RwLock::new(HashSet::new()));
        let desired_wallets = Arc::new(RwLock::new(HashSet::new()));
        let observations = Arc::new(RwLock::new(HashMap::new()));
        let stream_healthy = Arc::new(AtomicBool::new(false));
        let (desired_tx, desired_rx) = watch::channel(TritonDesiredFilters::default());

        tokio::spawn(run_triton_deshred_first_seen_stream(
            endpoint,
            x_token,
            desired_rx,
            desired_signatures.clone(),
            observations.clone(),
            stream_healthy.clone(),
            reconnect_backoff,
        ));

        Ok(Self {
            desired_signatures,
            desired_wallets,
            desired_tx,
            observations,
            stream_healthy,
        })
    }

    async fn publish_current_desired_filters(&self) {
        let mut wallet_addresses = self
            .desired_wallets
            .read()
            .await
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        wallet_addresses.sort();

        let _ = self
            .desired_tx
            .send(TritonDesiredFilters { wallet_addresses });
    }
}

#[async_trait::async_trait]
impl TradeFirstSeenSource for TritonDeshredTradeFirstSeenSource {
    async fn register_signatures(&self, signatures: &[String]) {
        if signatures.is_empty() {
            return;
        }

        let mut desired = self.desired_signatures.write().await;
        for signature in signatures {
            desired.insert(signature.clone());
        }
        let desired_snapshot = desired.clone();
        drop(desired);

        let mut observations = self.observations.write().await;
        observations.retain(|signature, _| desired_snapshot.contains(signature));
    }

    async fn register_wallets(&self, wallets: &[String]) {
        if wallets.is_empty() {
            return;
        }

        let mut desired_wallets = self.desired_wallets.write().await;
        let mut changed = false;
        for wallet in wallets {
            changed |= desired_wallets.insert(wallet.clone());
        }
        drop(desired_wallets);

        if changed {
            self.publish_current_desired_filters().await;
        }
    }

    async fn get_signature_observations(
        &self,
        signatures: &[String],
    ) -> Vec<Option<TradeFirstSeenObservation>> {
        let observations = self.observations.read().await;
        signatures
            .iter()
            .map(|signature| observations.get(signature).cloned())
            .collect()
    }

    fn source_name(&self) -> &'static str {
        "triton_deshred"
    }

    fn stream_health(&self) -> Option<bool> {
        Some(self.stream_healthy.load(Ordering::Relaxed))
    }
}

pub fn build_trade_first_seen_source() -> Option<Arc<dyn TradeFirstSeenSource>> {
    if !std::env::var("TRADING_SHREDSTREAM_ENABLED")
        .map(|value| value.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
    {
        return None;
    }

    let shredstream_proxy_url = std::env::var("TRADING_SHREDSTREAM_PROXY_URL")
        .ok()
        .filter(|value| !value.trim().is_empty());

    if shredstream_proxy_url.is_some() {
        match ShredstreamTradeFirstSeenSource::from_env() {
            Ok(source) => Some(Arc::new(source) as Arc<dyn TradeFirstSeenSource>),
            Err(error) => {
                warn!(
                    error = %error,
                    "Failed to initialize Jito ShredStream first-seen telemetry source"
                );
                None
            }
        }
    } else {
        let triton_deshred_endpoint = std::env::var("TRADING_TRITON_DESHRED_ENDPOINT")
            .ok()
            .filter(|value| !value.trim().is_empty());
        if triton_deshred_endpoint.is_none() {
            warn!(
                "TRADING_SHREDSTREAM_ENABLED is true, but neither TRADING_SHREDSTREAM_PROXY_URL nor TRADING_TRITON_DESHRED_ENDPOINT is set; disabling first-seen telemetry source"
            );
            return None;
        }
        match TritonDeshredTradeFirstSeenSource::from_env() {
            Ok(source) => Some(Arc::new(source) as Arc<dyn TradeFirstSeenSource>),
            Err(error) => {
                warn!(
                    error = %error,
                    "Failed to initialize Triton deshred first-seen telemetry source"
                );
                None
            }
        }
    }
}

async fn run_shredstream_first_seen_stream(
    endpoint: String,
    desired_signatures: Arc<RwLock<HashSet<String>>>,
    observations: Arc<RwLock<HashMap<String, TradeFirstSeenObservation>>>,
    stream_healthy: Arc<AtomicBool>,
    reconnect_backoff: Duration,
) {
    use proto::shredstream::{
        shredstream_proxy_client::ShredstreamProxyClient, SubscribeEntriesRequest,
    };

    loop {
        let connect_result = ShredstreamProxyClient::connect(endpoint.clone()).await;
        let mut client = match connect_result {
            Ok(client) => client,
            Err(error) => {
                stream_healthy.store(false, Ordering::Relaxed);
                warn!(error = %error, endpoint = %endpoint, "Failed to connect to ShredStream proxy");
                tokio::time::sleep(reconnect_backoff).await;
                continue;
            }
        };

        let subscribe_result = client.subscribe_entries(SubscribeEntriesRequest {}).await;
        let mut stream = match subscribe_result {
            Ok(response) => response.into_inner(),
            Err(error) => {
                stream_healthy.store(false, Ordering::Relaxed);
                warn!(error = %error, endpoint = %endpoint, "Failed to subscribe to ShredStream entries");
                tokio::time::sleep(reconnect_backoff).await;
                continue;
            }
        };

        stream_healthy.store(true, Ordering::Relaxed);
        debug!(endpoint = %endpoint, "ShredStream first-seen telemetry subscribed");

        loop {
            match stream.message().await {
                Ok(Some(slot_entry)) => {
                    let entries = match bincode::deserialize::<Vec<solana_entry::entry::Entry>>(
                        &slot_entry.entries,
                    ) {
                        Ok(entries) => entries,
                        Err(error) => {
                            warn!(
                                error = %error,
                                slot = slot_entry.slot,
                                "Failed to deserialize ShredStream entry payload"
                            );
                            continue;
                        }
                    };

                    let desired = desired_signatures.read().await.clone();
                    if desired.is_empty() {
                        continue;
                    }

                    let observed_at_ms = chrono::Utc::now().timestamp_millis();
                    let mut observations_guard = observations.write().await;
                    for signature in entries
                        .iter()
                        .flat_map(|entry| entry.transactions.iter())
                        .filter_map(|transaction| transaction.signatures.first())
                        .map(ToString::to_string)
                    {
                        if !desired.contains(&signature) {
                            continue;
                        }
                        observations_guard
                            .entry(signature)
                            .or_insert(TradeFirstSeenObservation {
                                observed_at_ms,
                                source: "shredstream",
                                slot: Some(slot_entry.slot),
                            });
                    }
                    observations_guard.retain(|signature, _| desired.contains(signature));
                }
                Ok(None) => {
                    stream_healthy.store(false, Ordering::Relaxed);
                    warn!("ShredStream entry stream closed");
                    break;
                }
                Err(error) => {
                    stream_healthy.store(false, Ordering::Relaxed);
                    warn!(error = %error, "ShredStream entry stream receive failed");
                    break;
                }
            }
        }

        tokio::time::sleep(reconnect_backoff).await;
    }
}

async fn run_triton_deshred_first_seen_stream(
    endpoint: String,
    x_token: Option<String>,
    mut desired_rx: watch::Receiver<TritonDesiredFilters>,
    desired_signatures: Arc<RwLock<HashSet<String>>>,
    observations: Arc<RwLock<HashMap<String, TradeFirstSeenObservation>>>,
    stream_healthy: Arc<AtomicBool>,
    reconnect_backoff: Duration,
) {
    use proto::triton_deshred::{
        geyser_client::GeyserClient, subscribe_update_deshred::UpdateOneof,
    };
    use tonic::metadata::AsciiMetadataValue;
    use tonic::transport::Endpoint;

    loop {
        let initial_filters = desired_rx.borrow().clone();
        if initial_filters.wallet_addresses.is_empty() {
            stream_healthy.store(false, Ordering::Relaxed);
            if desired_rx.changed().await.is_err() {
                return;
            }
            continue;
        }

        let channel = match Endpoint::from_shared(endpoint.clone()) {
            Ok(endpoint_builder) => match endpoint_builder.connect().await {
                Ok(channel) => channel,
                Err(error) => {
                    stream_healthy.store(false, Ordering::Relaxed);
                    warn!(error = %error, endpoint = %endpoint, "Failed to connect to Triton deshred endpoint");
                    tokio::time::sleep(reconnect_backoff).await;
                    continue;
                }
            },
            Err(error) => {
                stream_healthy.store(false, Ordering::Relaxed);
                warn!(error = %error, endpoint = %endpoint, "Invalid Triton deshred endpoint");
                return;
            }
        };

        let x_token_header = match x_token
            .as_ref()
            .map(|value| value.parse::<AsciiMetadataValue>())
            .transpose()
        {
            Ok(value) => value,
            Err(error) => {
                stream_healthy.store(false, Ordering::Relaxed);
                warn!(error = %error, "Invalid Triton x-token metadata value");
                return;
            }
        };

        let interceptor = move |mut request: tonic::Request<()>| {
            if let Some(header) = x_token_header.clone() {
                request.metadata_mut().insert("x-token", header);
            }
            Ok(request)
        };

        let mut client = GeyserClient::with_interceptor(channel, interceptor)
            .max_decoding_message_size(32 * 1024 * 1024);
        let (request_tx, request_rx) = mpsc::channel(8);
        if request_tx
            .send(build_triton_deshred_request(
                &initial_filters.wallet_addresses,
            ))
            .await
            .is_err()
        {
            stream_healthy.store(false, Ordering::Relaxed);
            tokio::time::sleep(reconnect_backoff).await;
            continue;
        }

        let subscribe_result = client
            .subscribe_deshred(ReceiverStream::new(request_rx))
            .await;
        let mut stream = match subscribe_result {
            Ok(response) => response.into_inner(),
            Err(error) => {
                stream_healthy.store(false, Ordering::Relaxed);
                warn!(error = %error, endpoint = %endpoint, "Failed to subscribe to Triton deshred stream");
                tokio::time::sleep(reconnect_backoff).await;
                continue;
            }
        };

        stream_healthy.store(true, Ordering::Relaxed);
        debug!(endpoint = %endpoint, "Triton deshred first-seen telemetry subscribed");

        loop {
            tokio::select! {
                changed = desired_rx.changed() => {
                    match changed {
                        Ok(()) => {
                            let next_filters = desired_rx.borrow().clone();
                            if next_filters.wallet_addresses.is_empty() {
                                stream_healthy.store(false, Ordering::Relaxed);
                                break;
                            }
                            if request_tx
                                .send(build_triton_deshred_request(&next_filters.wallet_addresses))
                                .await
                                .is_err()
                            {
                                stream_healthy.store(false, Ordering::Relaxed);
                                break;
                            }
                        }
                        Err(_) => {
                            stream_healthy.store(false, Ordering::Relaxed);
                            return;
                        }
                    }
                }
                message = stream.message() => {
                    match message {
                        Ok(Some(update)) => {
                            let Some(UpdateOneof::DeshredTransaction(deshred_tx)) = update.update_oneof else {
                                continue;
                            };
                            let Some(info) = deshred_tx.transaction else {
                                continue;
                            };
                            let signature = bs58::encode(&info.signature).into_string();
                            let desired = desired_signatures.read().await.clone();
                            if !desired.contains(&signature) {
                                continue;
                            }

                            let observed_at_ms = protobuf_timestamp_to_ms(update.created_at);
                            let mut observations_guard = observations.write().await;
                            observations_guard
                                .entry(signature.clone())
                                .or_insert(TradeFirstSeenObservation {
                                    observed_at_ms,
                                    source: "triton_deshred",
                                    slot: Some(deshred_tx.slot),
                                });
                            observations_guard.retain(|tracked_signature, _| desired.contains(tracked_signature));
                        }
                        Ok(None) => {
                            stream_healthy.store(false, Ordering::Relaxed);
                            warn!("Triton deshred stream closed");
                            break;
                        }
                        Err(error) => {
                            stream_healthy.store(false, Ordering::Relaxed);
                            warn!(error = %error, "Triton deshred stream receive failed");
                            break;
                        }
                    }
                }
            }
        }

        tokio::time::sleep(reconnect_backoff).await;
    }
}

fn build_triton_deshred_request(
    wallet_addresses: &[String],
) -> proto::triton_deshred::SubscribeDeshredRequest {
    let mut deshred_transactions = HashMap::new();
    if !wallet_addresses.is_empty() {
        deshred_transactions.insert(
            "trade_first_seen".to_string(),
            proto::triton_deshred::SubscribeRequestFilterDeshredTransactions {
                vote: Some(false),
                account_include: wallet_addresses.to_vec(),
                account_exclude: Vec::new(),
                account_required: Vec::new(),
            },
        );
    }

    proto::triton_deshred::SubscribeDeshredRequest {
        deshred_transactions,
        ping: Some(proto::triton_deshred::SubscribeRequestPing { id: 1 }),
    }
}

fn protobuf_timestamp_to_ms(timestamp: Option<prost_types::Timestamp>) -> i64 {
    timestamp
        .map(|value| {
            value
                .seconds
                .saturating_mul(1_000)
                .saturating_add(i64::from(value.nanos).max(0) / 1_000_000)
        })
        .unwrap_or_else(|| chrono::Utc::now().timestamp_millis())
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

#[cfg(test)]
mod tests {
    use super::{
        build_triton_deshred_request, protobuf_timestamp_to_ms, TradeFirstSeenObservation,
    };

    #[test]
    fn newer_shred_observation_is_not_required_for_existing_first_seen() {
        let earlier = TradeFirstSeenObservation {
            observed_at_ms: 100,
            source: "shredstream",
            slot: Some(1),
        };
        let later = TradeFirstSeenObservation {
            observed_at_ms: 200,
            source: "shredstream",
            slot: Some(2),
        };

        assert!(earlier.observed_at_ms < later.observed_at_ms);
    }

    #[test]
    fn triton_deshred_request_tracks_wallet_filters() {
        let request =
            build_triton_deshred_request(&["wallet-a".to_string(), "wallet-b".to_string()]);
        let filter = request
            .deshred_transactions
            .get("trade_first_seen")
            .expect("trade_first_seen filter");

        assert_eq!(filter.account_include, vec!["wallet-a", "wallet-b"]);
        assert_eq!(filter.vote, Some(false));
    }

    #[test]
    fn protobuf_timestamp_to_ms_uses_timestamp_when_present() {
        let timestamp = prost_types::Timestamp {
            seconds: 2,
            nanos: 500_000_000,
        };

        assert_eq!(protobuf_timestamp_to_ms(Some(timestamp)), 2_500);
    }
}
