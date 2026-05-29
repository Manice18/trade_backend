use crate::config::topics;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

fn default_submit_source() -> String {
    "outbox_relay".to_string()
}

fn default_flow_family() -> TradeFlowFamily {
    TradeFlowFamily::StmCold
}

fn stable_bucket(input: &str, modulus: u16) -> u16 {
    if modulus <= 1 {
        return 0;
    }

    let mut hash = 1469598103934665603_u64;
    for byte in input.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(1099511628211_u64);
    }

    (hash % u64::from(modulus)) as u16
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum TradeFlowFamily {
    StmHot,
    StmCold,
    JupiterManaged,
}

impl TradeFlowFamily {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::StmHot => "stm_hot",
            Self::StmCold => "stm_cold",
            Self::JupiterManaged => "jupiter_managed",
        }
    }

    pub fn pending_topic(self) -> &'static str {
        match self {
            Self::StmHot => topics::ORDERS_PENDING_STM_HOT,
            Self::StmCold => topics::ORDERS_PENDING_STM_COLD,
            Self::JupiterManaged => topics::ORDERS_PENDING_JUPITER,
        }
    }

    pub fn default_partition_count(self) -> u16 {
        match self {
            Self::StmHot => 32,
            Self::StmCold => 16,
            Self::JupiterManaged => 32,
        }
    }

    pub fn per_user_inflight_limit(self) -> u64 {
        match self {
            Self::StmHot | Self::StmCold => 4,
            Self::JupiterManaged => 4,
        }
    }

    pub fn from_adapter(adapter: &str, provider: &str, is_hot: bool) -> Self {
        if provider == "jupiter" || adapter.starts_with("jupiter") {
            Self::JupiterManaged
        } else if is_hot {
            Self::StmHot
        } else {
            Self::StmCold
        }
    }

    pub fn market_partition_key(
        self,
        token_mint: &str,
        input_mint: Option<&str>,
        output_mint: Option<&str>,
    ) -> String {
        match self {
            Self::JupiterManaged => match (input_mint, output_mint) {
                (Some(input), Some(output)) => format!("{input}:{output}"),
                _ => token_mint.to_string(),
            },
            Self::StmHot | Self::StmCold => token_mint.to_string(),
        }
    }

    pub fn infer_submit_shard(
        self,
        token_mint: &str,
        input_mint: Option<&str>,
        output_mint: Option<&str>,
    ) -> u16 {
        let partition_key = self.market_partition_key(token_mint, input_mint, output_mint);
        stable_bucket(&partition_key, self.default_partition_count())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueuedTradeOrderCreatePayload {
    pub order_id: Uuid,
    pub user_id: Uuid,
    pub idempotency_key: Option<String>,
    pub token_mint: String,
    pub side: String,
    pub amount_in: Decimal,
    pub minimum_out: Decimal,
    pub expected_out: Option<Decimal>,
    pub status: String,
    pub adapter: String,
    pub provider: String,
    pub quote_id: Option<String>,
    pub route_fingerprint: Option<String>,
    pub valid_until_ms: Option<i64>,
    pub token_decimals: Option<i16>,
    pub quote_asset_decimals: i16,
    pub fee_breakdown: Value,
    pub execution_constraints: Value,
    pub policy_snapshot: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeSubmitRequestedEvent {
    pub event_id: Uuid,
    pub order_id: Uuid,
    pub user_id: Uuid,
    pub token_mint: String,
    #[serde(default)]
    pub input_mint: Option<String>,
    #[serde(default)]
    pub output_mint: Option<String>,
    pub side: String,
    pub adapter: String,
    pub provider: String,
    pub server_wallet_id: String,
    pub server_wallet_address: String,
    pub priority_fee: Option<u64>,
    pub allow_server_reroute: bool,
    pub is_hot: bool,
    #[serde(default = "default_flow_family")]
    pub flow_family: TradeFlowFamily,
    #[serde(default)]
    pub submit_shard: u16,
    #[serde(default = "default_submit_source")]
    pub submit_source: String,
    pub attempt: u32,
    pub created_at_ms: i64,
    pub enqueued_at_ms: i64,
    #[serde(default)]
    pub create_order: Option<QueuedTradeOrderCreatePayload>,
}

impl TradeSubmitRequestedEvent {
    pub fn resolved_flow_family(&self) -> TradeFlowFamily {
        TradeFlowFamily::from_adapter(&self.adapter, &self.provider, self.is_hot)
    }

    pub fn resolved_submit_shard(&self) -> u16 {
        if self.submit_shard > 0 {
            self.submit_shard
        } else {
            self.resolved_flow_family().infer_submit_shard(
                &self.token_mint,
                self.input_mint.as_deref(),
                self.output_mint.as_deref(),
            )
        }
    }

    pub fn submit_topic(&self) -> &'static str {
        self.resolved_flow_family().pending_topic()
    }

    pub fn partition_key(&self) -> String {
        let flow_family = self.resolved_flow_family();
        let market_key = flow_family.market_partition_key(
            &self.token_mint,
            self.input_mint.as_deref(),
            self.output_mint.as_deref(),
        );
        format!(
            "{}:{}:{}",
            flow_family.as_str(),
            self.resolved_submit_shard(),
            market_key
        )
    }

    pub fn create_order_required(&self) -> bool {
        self.attempt == 0
    }

    pub fn has_required_create_order(&self) -> bool {
        !self.create_order_required() || self.create_order.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::{topics, TradeFlowFamily, TradeSubmitRequestedEvent};
    use serde_json::json;
    use uuid::Uuid;

    #[test]
    fn defaults_submit_source_for_legacy_payloads() {
        let event: TradeSubmitRequestedEvent = serde_json::from_value(json!({
            "event_id": Uuid::nil(),
            "order_id": Uuid::nil(),
            "user_id": Uuid::nil(),
            "token_mint": "mint",
            "input_mint": "So11111111111111111111111111111111111111112",
            "output_mint": "mint",
            "side": "buy",
            "adapter": "pump_stm",
            "provider": "streamfun",
            "server_wallet_id": "wallet_id",
            "server_wallet_address": "wallet_address",
            "priority_fee": 1000,
            "allow_server_reroute": false,
            "is_hot": true,
            "attempt": 0,
            "created_at_ms": 1,
            "enqueued_at_ms": 1
        }))
        .expect("legacy payload should deserialize");

        assert_eq!(event.submit_source, "outbox_relay");
        assert!(event.create_order.is_none());
        assert!(event.create_order_required());
        assert!(!event.has_required_create_order());
        assert_eq!(event.resolved_flow_family(), TradeFlowFamily::StmHot);
    }

    #[test]
    fn retries_do_not_require_create_order_payload() {
        let event: TradeSubmitRequestedEvent = serde_json::from_value(json!({
            "event_id": Uuid::nil(),
            "order_id": Uuid::nil(),
            "user_id": Uuid::nil(),
            "token_mint": "mint",
            "input_mint": "mint",
            "output_mint": "So11111111111111111111111111111111111111112",
            "side": "buy",
            "adapter": "jupiter_ultra",
            "provider": "jupiter",
            "server_wallet_id": "wallet_id",
            "server_wallet_address": "wallet_address",
            "priority_fee": 1000,
            "allow_server_reroute": false,
            "is_hot": true,
            "attempt": 1,
            "created_at_ms": 1,
            "enqueued_at_ms": 1
        }))
        .expect("retry payload should deserialize");

        assert!(!event.create_order_required());
        assert!(event.has_required_create_order());
        assert_eq!(
            event.resolved_flow_family(),
            TradeFlowFamily::JupiterManaged
        );
    }

    #[test]
    fn partition_key_uses_family_and_market_shape() {
        let event = TradeSubmitRequestedEvent {
            event_id: Uuid::nil(),
            order_id: Uuid::nil(),
            user_id: Uuid::nil(),
            token_mint: "mint".to_string(),
            input_mint: Some("So11111111111111111111111111111111111111112".to_string()),
            output_mint: Some("mint".to_string()),
            side: "buy".to_string(),
            adapter: "pump_stm".to_string(),
            provider: "streamfun".to_string(),
            server_wallet_id: "wallet_id".to_string(),
            server_wallet_address: "wallet_address".to_string(),
            priority_fee: Some(1000),
            allow_server_reroute: false,
            is_hot: true,
            flow_family: TradeFlowFamily::StmHot,
            submit_shard: 7,
            submit_source: "api_enqueue".to_string(),
            attempt: 0,
            created_at_ms: 1,
            enqueued_at_ms: 1,
            create_order: None,
        };

        assert_eq!(event.partition_key(), "stm_hot:7:mint");
        assert_eq!(event.submit_topic(), topics::ORDERS_PENDING_STM_HOT);
    }
}
