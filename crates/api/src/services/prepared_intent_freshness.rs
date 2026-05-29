use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use indexer::utils::config::IndexerConfig;
use solana_sdk::pubkey::Pubkey;
use tokio::sync::{watch, RwLock};
use yellowstone_grpc_proto::prelude::{
    subscribe_update, CommitmentLevel, SubscribeRequest, SubscribeRequestFilterAccounts,
};

use crate::services::trading_hot_path::PreparedIntentFreshnessMarker;

#[derive(Debug, Clone)]
struct FreshnessObservation {
    generation: u64,
    slot: u64,
    observed_at_ms: i64,
}

#[derive(Clone)]
pub struct PreparedIntentFreshnessTracker {
    desired_accounts_tx: watch::Sender<Vec<String>>,
    tracked_accounts: Arc<RwLock<HashSet<String>>>,
    observations: Arc<RwLock<HashMap<String, FreshnessObservation>>>,
}

impl PreparedIntentFreshnessTracker {
    pub fn from_env() -> anyhow::Result<Self> {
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
            anyhow::anyhow!("{endpoint_var} must be set for prepared-intent freshness tracking")
        })?;
        let x_token = std::env::var(x_token_var)
            .ok()
            .filter(|value| !value.trim().is_empty());
        let reconnect_backoff = Duration::from_millis(
            std::env::var("TRADING_PREPARE_YELLOWSTONE_WAIT_MS")
                .ok()
                .and_then(|raw| raw.parse::<u64>().ok())
                .unwrap_or(300)
                .max(25),
        );

        let observations = Arc::new(RwLock::new(HashMap::new()));
        let tracked_accounts = Arc::new(RwLock::new(HashSet::new()));
        let generation = Arc::new(AtomicU64::new(0));
        let (desired_accounts_tx, desired_accounts_rx) = watch::channel(Vec::<String>::new());

        tokio::spawn(run_freshness_stream(
            endpoint,
            x_token,
            desired_accounts_rx,
            observations.clone(),
            generation.clone(),
            reconnect_backoff,
        ));

        Ok(Self {
            desired_accounts_tx,
            tracked_accounts,
            observations,
        })
    }

    pub async fn track_accounts(&self, accounts: &[String]) -> PreparedIntentFreshnessMarker {
        if !accounts.is_empty() {
            let mut changed = false;
            {
                let mut tracked = self.tracked_accounts.write().await;
                for account in accounts {
                    if tracked.insert(account.clone()) {
                        changed = true;
                    }
                }
                if changed {
                    let mut desired = tracked.iter().cloned().collect::<Vec<_>>();
                    desired.sort();
                    let _ = self.desired_accounts_tx.send(desired);
                }
            }
        }
        self.current_marker(accounts).await
    }

    pub async fn current_marker(&self, accounts: &[String]) -> PreparedIntentFreshnessMarker {
        let observations = self.observations.read().await;
        let mut marker = PreparedIntentFreshnessMarker {
            tracked_accounts: accounts.to_vec(),
            observed_generation: 0,
            observed_slot: 0,
            observed_at_ms: 0,
        };
        for account in accounts {
            if let Some(observation) = observations.get(account) {
                marker.observed_generation = marker.observed_generation.max(observation.generation);
                marker.observed_slot = marker.observed_slot.max(observation.slot);
                marker.observed_at_ms = marker.observed_at_ms.max(observation.observed_at_ms);
            }
        }
        marker
    }

    pub async fn has_material_update_since(&self, marker: &PreparedIntentFreshnessMarker) -> bool {
        let observations = self.observations.read().await;
        marker.tracked_accounts.iter().any(|account| {
            observations
                .get(account)
                .map(|observation| {
                    observation.generation > marker.observed_generation
                        || observation.slot > marker.observed_slot
                })
                .unwrap_or(false)
        })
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

async fn run_freshness_stream(
    endpoint: String,
    x_token: Option<String>,
    mut desired_accounts_rx: watch::Receiver<Vec<String>>,
    observations: Arc<RwLock<HashMap<String, FreshnessObservation>>>,
    generation: Arc<AtomicU64>,
    reconnect_backoff: Duration,
) {
    loop {
        let client = IndexerConfig::setup_geyser_client(
            &endpoint,
            x_token.clone(),
            None,
            Some("gzip"),
            Some(5_000),
            Some(1024 * 1024 * 1024),
        )
        .await;

        let Ok(mut client) = client else {
            tokio::time::sleep(reconnect_backoff).await;
            continue;
        };

        let subscribed = client.subscribe().await;
        let Ok((mut subscribe_tx, mut subscribe_rx)) = subscribed else {
            tokio::time::sleep(reconnect_backoff).await;
            continue;
        };
        let initial_accounts = desired_accounts_rx.borrow().clone();
        if let Err(error) = subscribe_tx.send(build_request(initial_accounts)).await {
            tracing::warn!(error = %error, "Failed to send prepared-intent freshness subscription");
            tokio::time::sleep(reconnect_backoff).await;
            continue;
        }

        loop {
            tokio::select! {
                changed = desired_accounts_rx.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    let desired_accounts = desired_accounts_rx.borrow().clone();
                    let request = build_request(desired_accounts);
                    if let Err(error) = subscribe_tx.send(request).await {
                        tracing::warn!(error = %error, "Failed to update prepared-intent freshness subscription");
                        break;
                    }
                }
                message = subscribe_rx.next() => {
                    match message {
                        Some(Ok(update)) => {
                            if let Some(subscribe_update::UpdateOneof::Account(account_update)) = update.update_oneof {
                                if let Some(account) = account_update.account {
                                    let Ok(pubkey) = <[u8; 32]>::try_from(account.pubkey.as_slice())
                                        .map(Pubkey::new_from_array) else {
                                        continue;
                                    };
                                    let observed_generation = generation.fetch_add(1, Ordering::Relaxed).saturating_add(1);
                                    observations.write().await.insert(
                                        pubkey.to_string(),
                                        FreshnessObservation {
                                            generation: observed_generation,
                                            slot: account_update.slot,
                                            observed_at_ms: chrono::Utc::now().timestamp_millis(),
                                        },
                                    );
                                }
                            }
                        }
                        Some(Err(error)) => {
                            tracing::warn!(error = %error, "Prepared-intent freshness stream receive failed");
                            break;
                        }
                        None => {
                            tracing::warn!("Prepared-intent freshness stream closed");
                            break;
                        }
                    }
                }
            }
        }

        tokio::time::sleep(reconnect_backoff).await;
    }
}

fn build_request(accounts: Vec<String>) -> SubscribeRequest {
    SubscribeRequest {
        accounts: HashMap::from([(
            "prepared_intents".to_string(),
            SubscribeRequestFilterAccounts {
                account: accounts,
                ..Default::default()
            },
        )]),
        commitment: Some(CommitmentLevel::Processed.into()),
        ..Default::default()
    }
}
