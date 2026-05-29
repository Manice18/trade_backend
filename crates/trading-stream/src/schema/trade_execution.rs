use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeExecution {
    pub execution_id: Uuid,
    pub order_id: Uuid,
    pub transaction_hash: Option<String>,
    pub status: ExecutionStatus,
    pub executed_price: Option<Decimal>,
    pub executed_amount_sol: Option<Decimal>,
    pub executed_amount_token: Option<Decimal>,
    pub gas_used: Option<u64>,
    pub priority_fee_used: Option<u64>,
    pub error_message: Option<String>,
    pub retry_count: u32,
    pub created_at: i64,
    pub completed_at: Option<i64>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionStatus {
    Simulated,
    SimulationFailed,
    Submitted,
    Landed,
    Dropped,
    Reverted,
}
