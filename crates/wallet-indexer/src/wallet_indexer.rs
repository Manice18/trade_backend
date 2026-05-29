use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::Result;
use db::DatabaseManager;
use futures::{sink::SinkExt, stream::StreamExt};
use rust_decimal::Decimal;
use solana_sdk::pubkey::Pubkey;
use sqlx::Row;
use std::str::FromStr;
use tokio::sync::{watch, RwLock};
use tracing::{info, warn};
use uuid::Uuid;
use yellowstone_grpc_client::{GeyserGrpcClient, Interceptor};
use yellowstone_grpc_proto::geyser::SubscribeUpdateTransaction;
use yellowstone_grpc_proto::prelude::{
    subscribe_update, CommitmentLevel, SubscribeRequest, SubscribeRequestFilterTransactions,
};

use crate::config::RedpandaConfig;
use crate::producer::wallet_producer::WalletProducer;
use crate::schema::wallet_event::WalletEvent;

/// Basic wallet indexer that listens to all confirmed transactions and emits
/// wallet-level "receive" events when balances increase for watched wallets.
#[derive(Clone)]
pub struct WalletIndexer {
    /// Set of wallet public keys to watch for incoming funds.
    watched_wallets: Arc<RwLock<HashSet<Pubkey>>>,
    /// Mapping from server wallet address (base58) to user_id.
    wallet_to_user: Arc<RwLock<HashMap<String, Uuid>>>,
    /// Database manager for loading users.
    db_manager: DatabaseManager,
    /// Producer for wallet events.
    wallet_producer: WalletProducer,
}

impl WalletIndexer {
    pub fn new(db_manager: DatabaseManager, redpanda_config: &RedpandaConfig) -> Self {
        let wallet_producer = WalletProducer::new(redpanda_config)
            .expect("Failed to initialize WalletProducer - Redpanda connection is required");

        info!("WalletProducer initialized successfully - wallet events will flow through Redpanda");

        Self {
            watched_wallets: Arc::new(RwLock::new(HashSet::new())),
            wallet_to_user: Arc::new(RwLock::new(HashMap::new())),
            db_manager,
            wallet_producer,
        }
    }

    /// Subscribe to all non-vote, successful transactions and emit wallet receive events.
    pub async fn run(self, mut client: GeyserGrpcClient<impl Interceptor>) -> Result<()> {
        let initial_wallets = self.refresh_watched_wallets().await?;
        let (wallets_tx, mut wallets_rx) = watch::channel(initial_wallets.clone());

        // Spawn background task to periodically refresh watched wallets from DB and
        // trigger a resubscribe only when the set actually changes.
        let watcher = self.clone();
        tokio::spawn(async move {
            let mut previous_wallets = initial_wallets;
            loop {
                match watcher.refresh_watched_wallets().await {
                    Ok(wallets) => {
                        if wallets != previous_wallets {
                            previous_wallets = wallets.clone();
                            if wallets_tx.send(wallets).is_err() {
                                break;
                            }
                        }
                    }
                    Err(e) => {
                        warn!(?e, "Failed to refresh watched wallets from DB");
                    }
                }
                tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            }
        });

        let mut current_wallets = wallets_rx.borrow().clone();

        loop {
            if current_wallets.is_empty() {
                info!("No watched wallets configured for wallet indexer; waiting to subscribe");
                wallets_rx
                    .changed()
                    .await
                    .map_err(|_| anyhow::anyhow!("wallet watcher channel closed"))?;
                current_wallets = wallets_rx.borrow().clone();
                continue;
            }

            let request = build_wallet_transaction_request(&current_wallets);
            let watched_wallet_count = current_wallets.len();

            let (mut subscribe_tx, mut subscribe_rx) = client.subscribe().await?;
            subscribe_tx.send(request).await?;
            info!(
                watched_wallet_count,
                "Subscribed to wallet-scoped transaction stream for wallet indexer."
            );

            loop {
                tokio::select! {
                    changed = wallets_rx.changed() => {
                        changed.map_err(|_| anyhow::anyhow!("wallet watcher channel closed"))?;
                        current_wallets = wallets_rx.borrow().clone();
                        info!(
                            watched_wallet_count = current_wallets.len(),
                            "Watched wallet set changed; resubscribing wallet indexer stream"
                        );
                        break;
                    }
                    msg = subscribe_rx.next() => {
                        match msg {
                            Some(Ok(update)) => {
                                if let Some(subscribe_update::UpdateOneof::Transaction(tx)) =
                                    update.update_oneof
                                {
                                    if let Err(e) = self.handle_transaction(&tx).await {
                                        warn!(
                                            ?e,
                                            slot = tx.slot,
                                            "Failed to handle wallet transaction update"
                                        );
                                    }
                                }
                            }
                            Some(Err(err)) => {
                                warn!("Wallet indexer stream error: {:?}", err);
                                return Err(anyhow::anyhow!("wallet indexer stream error: {err}"));
                            }
                            None => {
                                return Err(anyhow::anyhow!("wallet indexer stream ended unexpectedly"));
                            }
                        }
                    }
                }
            }
        }
    }

    /// Load all server wallet addresses from the users table and refresh in-memory maps.
    async fn refresh_watched_wallets(&self) -> Result<Vec<String>> {
        // Fetch all users that have a server wallet address.
        let rows = sqlx::query(
            r#"
            SELECT id, server_wallet_address
            FROM users
            WHERE server_wallet_address IS NOT NULL
              AND deleted_at IS NULL
            "#,
        )
        .fetch_all(self.db_manager.read_pool())
        .await?;

        let mut wallets = HashSet::new();
        let mut mapping = HashMap::new();
        let mut loaded_wallets: Vec<String> = Vec::new();

        for row in rows {
            let user_id = row.get("id");
            let server_wallet_address: Option<String> = row.get("server_wallet_address");

            if let Some(addr) = server_wallet_address {
                if let Ok(pk) = addr.parse::<Pubkey>() {
                    wallets.insert(pk);
                    mapping.insert(addr.to_lowercase(), user_id);
                    loaded_wallets.push(addr);
                }
            }
        }

        loaded_wallets.sort();

        {
            let mut guard = self.watched_wallets.write().await;
            *guard = wallets;
        }
        {
            let mut guard = self.wallet_to_user.write().await;
            *guard = mapping;
        }

        info!(
            count = loaded_wallets.len(),
            wallets = ?loaded_wallets,
            "Refreshed watched wallets from DB"
        );
        Ok(loaded_wallets)
    }

    async fn handle_transaction(&self, tx: &SubscribeUpdateTransaction) -> Result<()> {
        let Some(inner) = &tx.transaction else {
            return Ok(());
        };

        let Some(meta) = &inner.meta else {
            return Ok(());
        };

        let Some(wire_tx) = &inner.transaction else {
            return Ok(());
        };

        let Some(message) = &wire_tx.message else {
            return Ok(());
        };

        // Decode account keys directly from the Yellowstone message into Pubkeys.
        let account_keys: Vec<Pubkey> = message
            .account_keys
            .iter()
            .filter_map(|k| {
                if k.len() == 32 {
                    Some(Pubkey::new_from_array(
                        k.clone().try_into().expect("pubkey must be 32 bytes"),
                    ))
                } else {
                    None
                }
            })
            .collect();

        // SOL balances.
        let pre_balances = &meta.pre_balances;
        let post_balances = &meta.post_balances;

        if pre_balances.len() != post_balances.len() || pre_balances.len() != account_keys.len() {
            return Ok(());
        }

        // Yellowstone transaction carries a Vec<signature_bytes> in `signatures`.
        let sig = wire_tx
            .signatures
            .get(0)
            .map(|s| bs58::encode(s).into_string())
            .unwrap_or_default();
        let slot = tx.slot as i64;
        let watched = self.watched_wallets.read().await;
        // Sender (fee payer) address, if available.
        let sender_address = account_keys.get(0).map(|pk| pk.to_string());

        // Native SOL receive events (amount in lamports).
        for ((pre, post), pk) in pre_balances
            .iter()
            .zip(post_balances.iter())
            .zip(account_keys.iter())
        {
            if !watched.contains(pk) {
                continue;
            }

            let delta_lamports = (*post as i64).saturating_sub(*pre as i64);
            if delta_lamports <= 0 {
                continue;
            }

            // Store amount in lamports (atomic units).
            let amount_lamports = Decimal::from(delta_lamports);

            let event = WalletEvent::new_receive_sol(
                pk.to_string(),
                amount_lamports,
                sig.clone(),
                slot,
                sender_address.clone(),
            );

            self.wallet_producer.send(&event).await?;
        }

        drop(watched);

        // SPL token balances (pre/post token balances in meta), amounts in atomic units.
        let pre_token_balances = &meta.pre_token_balances;
        let post_token_balances = &meta.post_token_balances;

        if !post_token_balances.is_empty() {
            let mut pre_map: HashMap<(u32, &str), &yellowstone_grpc_proto::prelude::TokenBalance> =
                HashMap::new();

            for tb in pre_token_balances {
                pre_map.insert((tb.account_index, tb.mint.as_str()), tb);
            }

            let watched = self.watched_wallets.read().await;

            for post in post_token_balances {
                let Some(post_ui) = &post.ui_token_amount else {
                    continue;
                };

                // Determine owning wallet address from token balance owner.
                let owner_pk = match post.owner.parse::<Pubkey>() {
                    Ok(pk) => pk,
                    Err(_) => continue,
                };

                if !watched.contains(&owner_pk) {
                    continue;
                }

                let key = (post.account_index, post.mint.as_str());

                // If we have a pre-balance, use the delta; otherwise treat full post balance
                // as the received amount (e.g., freshly created ATA). Work in raw units
                // (atomic units / "lamports" for this mint).
                let delta_raw: i128 = if let Some(pre) = pre_map.get(&key) {
                    if let Some(pre_ui) = &pre.ui_token_amount {
                        let pre_raw = i128::from_str(&pre_ui.amount).unwrap_or(0);
                        let post_raw = i128::from_str(&post_ui.amount).unwrap_or(0);
                        post_raw.saturating_sub(pre_raw)
                    } else {
                        0
                    }
                } else {
                    i128::from_str(&post_ui.amount).unwrap_or(0)
                };

                if delta_raw <= 0 {
                    continue;
                }

                // Store amount in raw units (atomic), conversion to human units can be
                // done later using the mint's decimals metadata.
                let amount_tokens = Decimal::from(delta_raw);
                let owner_address = owner_pk.to_string();

                let event = WalletEvent::new_receive_token(
                    owner_address,
                    post.mint.clone(),
                    amount_tokens,
                    sig.clone(),
                    slot,
                    sender_address.clone(),
                );

                self.wallet_producer.send(&event).await?;
            }
        }

        Ok(())
    }
}

fn build_wallet_transaction_request(wallet_addresses: &[String]) -> SubscribeRequest {
    SubscribeRequest {
        transactions: std::collections::HashMap::from([(
            "wallet_txs".to_string(),
            SubscribeRequestFilterTransactions {
                account_include: wallet_addresses.to_vec(),
                vote: Some(false),
                failed: Some(false),
                ..Default::default()
            },
        )]),
        commitment: Some(CommitmentLevel::Confirmed.into()),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::build_wallet_transaction_request;

    #[test]
    fn wallet_transaction_request_uses_server_side_wallet_filters() {
        let request =
            build_wallet_transaction_request(&["wallet-a".to_string(), "wallet-b".to_string()]);

        let filter = request
            .transactions
            .get("wallet_txs")
            .expect("wallet transaction filter present");

        assert_eq!(
            filter.account_include,
            vec!["wallet-a".to_string(), "wallet-b".to_string()]
        );
        assert_eq!(filter.vote, Some(false));
        assert_eq!(filter.failed, Some(false));
    }
}
