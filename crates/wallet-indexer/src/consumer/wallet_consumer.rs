use std::collections::HashMap;

use anyhow::Result;
use db::{CreateTradeTransactionParams, DatabaseManager, TradeTransactionQueries};
use futures::StreamExt;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::Message;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use sqlx::Row;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::config::RedpandaConfig;
use crate::producer::notifications_producer::NotificationsProducer;
use crate::schema::wallet_event::WalletEvent;

fn should_skip_receive(indexed_side: Option<&str>, existing_trade_type: Option<&str>) -> bool {
    if matches!(indexed_side, Some("buy" | "sell")) {
        return true;
    }

    matches!(existing_trade_type, Some(trade_type) if trade_type != "receive")
}

fn wallet_notification_details(event: &WalletEvent) -> (f64, String) {
    let amount = event.amount.to_f64().unwrap_or(0.0);
    let currency = if event.token_mint == "SOL" {
        "SOL".to_string()
    } else {
        "TOKEN".to_string()
    };

    (amount, currency)
}

/// Consumer configuration for wallet events.
#[derive(Debug, Clone)]
pub struct WalletConsumerConfig {
    pub group_id: String,
    pub auto_offset_reset: String,
}

impl Default for WalletConsumerConfig {
    fn default() -> Self {
        Self {
            group_id: std::env::var("WALLET_INDEXER_CONSUMER_GROUP_ID")
                .or_else(|_| std::env::var("CONSUMER_GROUP_ID"))
                .unwrap_or_else(|_| "wallet-indexer-consumer".to_string()),
            auto_offset_reset: "earliest".to_string(),
        }
    }
}

pub struct WalletConsumer {
    consumer: StreamConsumer,
    db_manager: DatabaseManager,
    notifications_producer: Option<NotificationsProducer>,
}

impl WalletConsumer {
    pub fn new(
        redpanda_config: &RedpandaConfig,
        consumer_config: &WalletConsumerConfig,
        db_manager: DatabaseManager,
    ) -> Result<Self> {
        let mut client_config = ClientConfig::new();
        client_config
            .set("bootstrap.servers", &redpanda_config.brokers)
            .set("group.id", &consumer_config.group_id)
            .set("auto.offset.reset", &consumer_config.auto_offset_reset)
            .set("enable.auto.commit", "false");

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
        consumer.subscribe(&["streamfun.wallet.events"])?;
        let notifications_producer = if std::env::var("NOTIFICATIONS_REDPANDA_ENABLED")
            .map(|value| {
                matches!(
                    value.to_ascii_lowercase().as_str(),
                    "1" | "true" | "yes" | "on"
                )
            })
            .unwrap_or(false)
        {
            Some(NotificationsProducer::new(redpanda_config)?)
        } else {
            None
        };

        info!(group_id = %consumer_config.group_id, "Wallet consumer created");

        Ok(Self {
            consumer,
            db_manager,
            notifications_producer,
        })
    }

    /// Run the consumer loop, persisting wallet events into trade_transactions.
    pub async fn run(&self) -> Result<()> {
        let mut stream = self.consumer.stream();

        // Cache wallet_address -> user_id mappings in-memory to minimize DB hits.
        let mut wallet_cache: HashMap<String, Uuid> = HashMap::new();
        let trade_queries = TradeTransactionQueries::new(self.db_manager.write_pool().clone());

        while let Some(message_result) = stream.next().await {
            match message_result {
                Ok(message) => {
                    if let Some(payload) = message.payload() {
                        match serde_json::from_slice::<WalletEvent>(payload) {
                            Ok(event) => {
                                if let Err(e) = self
                                    .handle_event(&event, &trade_queries, &mut wallet_cache)
                                    .await
                                {
                                    error!(?e, "Error processing wallet event");
                                }
                            }
                            Err(e) => {
                                warn!(?e, "Failed to deserialize wallet event");
                            }
                        }
                    }

                    // Commit offset after processing
                    if let Err(e) = self.consumer.commit_message(&message, CommitMode::Async) {
                        error!(?e, "Failed to commit offset");
                    }
                }
                Err(e) => {
                    error!(?e, "Error receiving wallet event message");
                }
            }
        }

        Ok(())
    }

    async fn handle_event(
        &self,
        event: &WalletEvent,
        trade_queries: &TradeTransactionQueries,
        wallet_cache: &mut HashMap<String, Uuid>,
    ) -> Result<()> {
        let indexed_side = sqlx::query(
            r#"
            SELECT transaction_type
            FROM indexed_trades
            WHERE transaction_hash = $1
            ORDER BY created_at DESC
            LIMIT 1
            "#,
        )
        .bind(&event.signature)
        .fetch_optional(self.db_manager.read_pool())
        .await?
        .map(|row| row.get::<String, _>(0));

        let existing_trade_type = sqlx::query(
            r#"
            SELECT trade_type
            FROM trade_transactions
            WHERE signature = $1
            LIMIT 1
            "#,
        )
        .bind(&event.signature)
        .fetch_optional(self.db_manager.read_pool())
        .await?
        .map(|row| row.get::<String, _>(0));

        if should_skip_receive(indexed_side.as_deref(), existing_trade_type.as_deref()) {
            tracing::debug!(
                signature = %event.signature,
                indexed_side = ?indexed_side,
                existing_trade_type = ?existing_trade_type,
                "Skipping wallet receive insert; signature already classified as non-receive"
            );
            return Ok(());
        }

        // Map wallet_address -> user_id via cache or DB lookup.
        let wallet_address_key = event.wallet_address.to_lowercase();
        let user_id = match wallet_cache.get(&wallet_address_key) {
            Some(id) => *id,
            None => {
                // Lookup user_id in users table by server_wallet_address (case-insensitive).
                let row = sqlx::query(
                    r#"
                    SELECT id
                    FROM users
                    WHERE LOWER(server_wallet_address) = $1
                      AND deleted_at IS NULL
                    "#,
                )
                .bind(&wallet_address_key)
                .fetch_optional(self.db_manager.read_pool())
                .await?;

                let Some(row) = row else {
                    warn!(
                        wallet = %wallet_address_key,
                        "Skipping wallet event with unknown user mapping"
                    );
                    return Ok(());
                };

                let id: Uuid = row.get(0);
                wallet_cache.insert(wallet_address_key.clone(), id);
                id
            }
        };

        // Amount is already in native token units (SOL or SPL token), matching
        // the 9-decimal NUMERIC(20,9) schema in trade_transactions.
        let amount_in = event.amount;

        // Insert into trade_transactions as a 'receive' trade:
        // - amount_in: lamports received
        // - amount_out: 0
        // - wallet_address: original case from event
        // - recipient_address: sender (fee payer) from event, if present
        let params = CreateTradeTransactionParams {
            user_id,
            wallet_address: event.wallet_address.clone(),
            signature: event.signature.clone(),
            token_mint: event.token_mint.clone(),
            pool_address: String::new(), // Not relevant for pure receives
            trade_type: "receive".to_string(),
            amount_in,
            amount_out: Decimal::ZERO,
            price: Decimal::ZERO,
            price_impact_bps: 0,
            priority_fee: None,
            recipient_address: event.sender_address.clone(),
        };

        let _ = trade_queries.insert_confirmed(params).await?;

        if let Some(producer) = &self.notifications_producer {
            let (amount, currency) = wallet_notification_details(event);
            if let Err(error) = producer
                .send_wallet_transaction_received(user_id, amount, currency)
                .await
            {
                warn!(
                    error = %error,
                    user_id = %user_id,
                    signature = %event.signature,
                    "Failed to publish wallet receive notification"
                );
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use db::DatabaseManager;
    use sqlx::PgPool;

    fn test_wallet_consumer(db_manager: DatabaseManager) -> WalletConsumer {
        let consumer = ClientConfig::new()
            .set("bootstrap.servers", "localhost:9092")
            .set("group.id", "wallet-consumer-test")
            .create()
            .expect("create test consumer");

        WalletConsumer {
            consumer,
            db_manager,
            notifications_producer: None,
        }
    }

    #[test]
    fn wallet_notification_details_keep_ui_scaled_amount() {
        let event = WalletEvent::new_receive_sol(
            "wallet-1".to_string(),
            Decimal::new(123_456_789, 7),
            "sig-1".to_string(),
            10,
            Some("sender".to_string()),
        );

        let (amount, currency) = wallet_notification_details(&event);

        assert_eq!(amount, 12.3456789_f64);
        assert_eq!(currency, "SOL");
    }

    #[sqlx::test(migrations = "../../migrations")]
    async fn skips_receive_when_signature_already_classified_as_swap(pool: PgPool) {
        let token_mint = "11111111111111111111111111111111";
        let signature = "4444444444444444444444444444444444444444444444444444444444444444";
        let wallet_address = "22222222222222222222222222222222";
        let pool_address = "33333333333333333333333333333333";

        sqlx::query(
            r#"
            INSERT INTO indexed_trades (
                token_mint, transaction_hash, transaction_type,
                current_price_in_sol, amount_sol, amount_token,
                user_address, virtual_pool, bonding_curve_progress,
                market_cap, quote_reserve, sol_usd_price
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            "#,
        )
        .bind(token_mint)
        .bind(signature)
        .bind("buy")
        .bind(Decimal::new(5, 1))
        .bind(Decimal::from(1))
        .bind(Decimal::from(2))
        .bind(wallet_address)
        .bind(pool_address)
        .bind(Decimal::new(1, 1))
        .bind(Decimal::from(100))
        .bind(Some(Decimal::from(25)))
        .bind(Some(Decimal::from(140)))
        .execute(&pool)
        .await
        .expect("insert indexed trade");

        let db_manager = DatabaseManager::from_pools(pool.clone(), vec![]);
        let consumer = test_wallet_consumer(db_manager.clone());
        let trade_queries = TradeTransactionQueries::new(pool.clone());
        let mut wallet_cache = HashMap::new();
        let event = WalletEvent::new_receive_sol(
            wallet_address.to_string(),
            Decimal::from(5),
            signature.to_string(),
            22,
            Some("55555555555555555555555555555555".to_string()),
        );

        consumer
            .handle_event(&event, &trade_queries, &mut wallet_cache)
            .await
            .expect("handle wallet event");

        let trade_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM trade_transactions WHERE signature = $1")
                .bind(signature)
                .fetch_one(&pool)
                .await
                .expect("query trade count");

        assert_eq!(trade_count, 0);
    }
}
