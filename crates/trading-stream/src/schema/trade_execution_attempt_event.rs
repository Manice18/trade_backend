use super::trade_submit_requested_event::{QueuedTradeOrderCreatePayload, TradeFlowFamily};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

fn default_flow_family() -> TradeFlowFamily {
    TradeFlowFamily::StmCold
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeExecutionAttemptEvent {
    pub execution_id: Uuid,
    pub order_id: Uuid,
    pub user_id: Uuid,
    pub token_mint: String,
    #[serde(default)]
    pub input_mint: Option<String>,
    #[serde(default)]
    pub output_mint: Option<String>,
    #[serde(default)]
    pub side: String,
    pub adapter: String,
    pub provider: String,
    #[serde(default = "default_flow_family")]
    pub flow_family: TradeFlowFamily,
    #[serde(default)]
    pub submit_shard: u16,
    #[serde(default)]
    pub confirmation_shard: Option<u16>,
    pub status: String,
    pub lifecycle_seq: Option<u64>,
    pub attempt: u32,
    pub submit_source: Option<String>,
    pub signature: Option<String>,
    pub expected_out: Option<String>,
    pub actual_out: Option<String>,
    pub quote_id: Option<String>,
    pub route_fingerprint: Option<String>,
    pub token_decimals: Option<u8>,
    pub quote_asset_decimals: Option<u8>,
    #[serde(default)]
    pub accepted_rail: Option<String>,
    #[serde(default)]
    pub optimistic_state: Option<String>,
    #[serde(default)]
    pub jito_accepted_at_ms: Option<i64>,
    pub error_class: Option<String>,
    pub error_message: Option<String>,
    pub retryable: Option<bool>,
    pub unsupported_reason: Option<String>,
    pub queue_wait_ms: Option<u64>,
    pub build_latency_ms: Option<u64>,
    pub sign_latency_ms: Option<u64>,
    pub submit_latency_ms: Option<u64>,
    pub created_at_ms: i64,
    #[serde(default)]
    pub create_order: Option<QueuedTradeOrderCreatePayload>,
}

impl TradeExecutionAttemptEvent {
    pub fn partition_key(&self) -> String {
        format!(
            "{}:{}:{}",
            self.flow_family.as_str(),
            self.confirmation_shard.unwrap_or(self.submit_shard),
            self.order_id
        )
    }
}
