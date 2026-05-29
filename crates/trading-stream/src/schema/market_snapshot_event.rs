use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketSnapshotPointEvent {
    pub timestamp: i64,
    pub value: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketSnapshotEvent {
    pub event_id: Uuid,
    #[serde(default)]
    pub order_id: Option<String>,
    #[serde(default)]
    pub transaction_hash: Option<String>,
    pub token_mint: String,
    pub name: String,
    pub symbol: String,
    pub image_url: String,
    pub market_cap_usd: f64,
    pub price_change_pct_24h: f64,
    pub is_positive: bool,
    pub decimals: u8,
    pub chart_data: Vec<MarketSnapshotPointEvent>,
    pub current_price_sol: Option<f64>,
    pub current_price_usd: Option<f64>,
    pub total_holders: i64,
    pub source: String,
    pub updated_at_ms: i64,
}

impl MarketSnapshotEvent {
    pub fn partition_key(&self) -> &str {
        &self.token_mint
    }
}
