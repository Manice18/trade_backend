use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeEvent {
    pub event_id: Uuid,
    /// Frontend-generated order ID for correlation (optional for backward compat)
    #[serde(default)]
    pub order_id: Option<String>,
    pub timestamp_ms: i64,
    pub token_mint: String,
    pub transaction_hash: String,
    pub transaction_type: TradeType,
    pub price_sol: Decimal,
    pub amount_sol: Decimal,
    pub amount_token: Decimal,
    pub user_address: String,
    pub virtual_pool: String,
    pub bonding_curve_progress: Decimal,
    pub market_cap: Decimal,
    pub quote_reserve: Option<Decimal>,
    /// SOL/USD price at time of trade (for historical USD calculations)
    #[serde(default)]
    pub sol_usd_price: Option<Decimal>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TradeType {
    Buy,
    Sell,
}

impl std::fmt::Display for TradeType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TradeType::Buy => write!(f, "buy"),
            TradeType::Sell => write!(f, "sell"),
        }
    }
}

impl TradeEvent {
    /// Partition key for Redpanda (by token_mint hash)
    pub fn partition_key(&self) -> &str {
        &self.token_mint
    }
}
