use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenCreationEvent {
    pub event_id: Uuid,
    pub timestamp_ms: i64,
    pub token_mint: String,
    pub token_name: String,
    pub token_symbol: String,
    pub token_uri: String,
    pub creator_address: String,
    pub virtual_pool_address: String,
    pub config_address: String,
    pub transaction_hash: String,
}

impl TokenCreationEvent {
    pub fn partition_key(&self) -> &str {
        &self.token_mint
    }
}
