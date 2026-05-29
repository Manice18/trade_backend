use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeOrder {
    pub order_id: Uuid,
    pub user_address: String,
    pub token_mint: String,
    pub order_type: OrderType,
    pub amount_sol: Option<Decimal>,   // For buys
    pub amount_token: Option<Decimal>, // For sells
    pub slippage_bps: u16,             // Basis points (100 = 1%)
    pub priority_fee: Option<u64>,     // Lamports
    pub created_at: i64,
    pub expires_at: i64,
    pub status: OrderStatus,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum OrderType {
    Buy,
    Sell,
    Launch,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OrderStatus {
    Pending,
    Simulating,
    Submitting,
    Confirming,
    Confirmed,
    Failed,
    Expired,
}
