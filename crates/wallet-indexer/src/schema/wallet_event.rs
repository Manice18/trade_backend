use chrono::Utc;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Generic wallet-level movement event.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalletEvent {
    pub event_id: Uuid,
    pub timestamp_ms: i64,
    pub wallet_address: String,
    /// "SOL" for native SOL, or SPL mint address.
    pub token_mint: String,
    /// Amount in token units (already decimal-scaled).
    pub amount: Decimal,
    pub signature: String,
    pub slot: i64,
    pub direction: WalletDirection,
    /// Optional mapped user_id for this wallet (filled in by consumer).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_id: Option<Uuid>,
    /// Optional sender address (fee payer / source wallet).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sender_address: Option<String>,
    #[serde(default)]
    pub source_program: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum WalletDirection {
    Receive,
    Send,
}

impl WalletEvent {
    pub fn new_receive_sol(
        wallet_address: String,
        amount: Decimal,
        signature: String,
        slot: i64,
        sender_address: Option<String>,
    ) -> Self {
        Self {
            event_id: Uuid::new_v4(),
            timestamp_ms: Utc::now().timestamp_millis(),
            wallet_address,
            token_mint: "SOL".to_string(),
            amount,
            signature,
            slot,
            direction: WalletDirection::Receive,
            user_id: None,
            sender_address,
            source_program: None,
        }
    }

    /// Construct a generic SPL token receive event.
    pub fn new_receive_token(
        wallet_address: String,
        token_mint: String,
        amount: Decimal,
        signature: String,
        slot: i64,
        sender_address: Option<String>,
    ) -> Self {
        Self {
            event_id: Uuid::new_v4(),
            timestamp_ms: Utc::now().timestamp_millis(),
            wallet_address,
            token_mint,
            amount,
            signature,
            slot,
            direction: WalletDirection::Receive,
            user_id: None,
            sender_address,
            source_program: None,
        }
    }

    /// Partition key for Kafka/Redpanda.
    pub fn partition_key(&self) -> &str {
        &self.wallet_address
    }
}
