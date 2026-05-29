use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenLaunchRequest {
    pub launch_id: Uuid,
    pub creator_address: String,
    pub token_name: String,
    pub token_symbol: String,
    pub token_uri: String,
    pub initial_buy_sol: Option<Decimal>,
    pub vanity_prefix: Option<String>,
    pub created_at: i64,
    pub status: LaunchStatus,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LaunchStatus {
    Pending,
    CreatingToken,
    CreatingPool,
    ExecutingInitialBuy,
    Completed,
    Failed,
}
