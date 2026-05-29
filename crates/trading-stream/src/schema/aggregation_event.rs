use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AggregationEvent {
    pub event_id: Uuid,
    pub token_mint: String,
    pub window: String,
    pub metrics: Value,
    pub updated_at_ms: i64,
}

impl AggregationEvent {
    pub fn partition_key(&self) -> &str {
        &self.token_mint
    }
}
