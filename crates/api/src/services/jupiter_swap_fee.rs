use std::str::FromStr;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use shared::AppError;
use solana_sdk::pubkey::Pubkey;

use crate::runtime_config::JupiterSwapFeeConfig;

pub const JUPITER_SWAP_FEE_PLAN_KEY: &str = "jupiter_swap_fee";
pub const JUPITER_SWAP_FEE_TRANSFER_KEY: &str = "jupiter_swap_fee_transfer";
pub const JUPITER_SWAP_FEE_WALLET: &str = "722FsggYwUmG5nPZJ71Pnphd7CT1xPu8XFPuMpGsQuTe";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JupiterSwapFeePlan {
    pub fee_bps: u16,
    pub gross_amount_in: String,
    pub net_amount_in: String,
    pub fee_amount: String,
    pub fee_wallet: String,
    pub fee_mint: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JupiterSwapFeeTransferResult {
    pub status: String,
    pub attempts: u8,
    pub signature: Option<String>,
    pub error: Option<String>,
    pub transferred_amount: String,
    pub fee_wallet: String,
    pub fee_mint: String,
}

pub fn plan_from_config(
    config: &JupiterSwapFeeConfig,
    gross_amount_in: &str,
    fee_mint: &str,
) -> Result<Option<JupiterSwapFeePlan>, AppError> {
    if config.fee_bps == 0 {
        return Ok(None);
    }

    Pubkey::from_str(JUPITER_SWAP_FEE_WALLET).map_err(|_| {
        AppError::ServiceUnavailable(
            "Hardcoded JUPITER_SWAP_FEE_WALLET must be a valid Solana pubkey".into(),
        )
    })?;

    let gross_amount = gross_amount_in
        .parse::<u64>()
        .map_err(|_| AppError::BadRequest("Invalid amount_in format".into()))?;
    let fee_amount = ((gross_amount as u128) * u128::from(config.fee_bps) / 10_000u128) as u64;
    let net_amount = gross_amount.saturating_sub(fee_amount);

    if net_amount == 0 {
        return Err(AppError::BadRequest(
            "Swap amount is too small after Jupiter fee deduction".into(),
        ));
    }

    Ok(Some(JupiterSwapFeePlan {
        fee_bps: config.fee_bps,
        gross_amount_in: gross_amount.to_string(),
        net_amount_in: net_amount.to_string(),
        fee_amount: fee_amount.to_string(),
        fee_wallet: JUPITER_SWAP_FEE_WALLET.to_string(),
        fee_mint: fee_mint.to_string(),
    }))
}

pub fn persist_fee_plan(mut execution_constraints: Value, fee_plan: &JupiterSwapFeePlan) -> Value {
    let object = execution_constraints
        .as_object_mut()
        .cloned()
        .unwrap_or_default();
    let mut merged = serde_json::Map::from_iter(object);
    merged.insert(
        JUPITER_SWAP_FEE_PLAN_KEY.to_string(),
        serde_json::to_value(fee_plan).unwrap_or_else(|_| Value::Null),
    );
    Value::Object(merged)
}

pub fn parse_fee_plan(execution_constraints: Option<&Value>) -> Option<JupiterSwapFeePlan> {
    execution_constraints
        .and_then(|value| value.get(JUPITER_SWAP_FEE_PLAN_KEY))
        .cloned()
        .and_then(|value| serde_json::from_value(value).ok())
}

pub fn persist_fee_transfer_result(
    mut execution_constraints: Value,
    result: &JupiterSwapFeeTransferResult,
) -> Value {
    let object = execution_constraints
        .as_object_mut()
        .cloned()
        .unwrap_or_default();
    let mut merged = serde_json::Map::from_iter(object);
    merged.insert(
        JUPITER_SWAP_FEE_TRANSFER_KEY.to_string(),
        serde_json::to_value(result).unwrap_or_else(|_| Value::Null),
    );
    Value::Object(merged)
}

pub fn merge_fee_breakdown(existing: &Value, fee_plan: &JupiterSwapFeePlan) -> Value {
    let mut breakdown = existing.as_object().cloned().unwrap_or_default();
    breakdown.insert(
        "platform".to_string(),
        Value::String(fee_plan.fee_amount.clone()),
    );
    breakdown.insert(
        "platform_fee_bps".to_string(),
        Value::from(u64::from(fee_plan.fee_bps)),
    );
    breakdown.insert(
        "platform_fee_mint".to_string(),
        Value::String(fee_plan.fee_mint.clone()),
    );
    breakdown.insert(
        "platform_fee_wallet".to_string(),
        Value::String(fee_plan.fee_wallet.clone()),
    );
    breakdown.insert(
        "platform_fee_kind".to_string(),
        Value::String("custom_input_retained".to_string()),
    );
    breakdown.insert(
        "platform_fee_details".to_string(),
        json!({
            "charged_on": "input",
            "gross_amount_in": fee_plan.gross_amount_in,
            "net_amount_in": fee_plan.net_amount_in,
            "fee_amount": fee_plan.fee_amount,
        }),
    );
    Value::Object(breakdown)
}

#[cfg(test)]
mod tests {
    use super::{
        merge_fee_breakdown, parse_fee_plan, persist_fee_plan, JupiterSwapFeePlan,
        JupiterSwapFeeTransferResult, JUPITER_SWAP_FEE_WALLET,
    };
    use crate::runtime_config::JupiterSwapFeeConfig;

    #[test]
    fn plan_from_config_computes_fee_and_net_amount() {
        let config = JupiterSwapFeeConfig { fee_bps: 85 };

        let plan = super::plan_from_config(
            &config,
            "1000000",
            "So11111111111111111111111111111111111111112",
        )
        .expect("plan")
        .expect("enabled");

        assert_eq!(plan.fee_bps, 85);
        assert_eq!(plan.gross_amount_in, "1000000");
        assert_eq!(plan.fee_amount, "8500");
        assert_eq!(plan.net_amount_in, "991500");
        assert_eq!(plan.fee_wallet, JUPITER_SWAP_FEE_WALLET);
    }

    #[test]
    fn plan_from_config_uses_hardcoded_wallet() {
        let config = JupiterSwapFeeConfig { fee_bps: 85 };

        let plan = super::plan_from_config(
            &config,
            "1000000",
            "So11111111111111111111111111111111111111112",
        )
        .expect("plan")
        .expect("enabled");

        assert_eq!(plan.fee_wallet, JUPITER_SWAP_FEE_WALLET);
    }

    #[test]
    fn fee_breakdown_includes_platform_fee_fields() {
        let plan = JupiterSwapFeePlan {
            fee_bps: 85,
            gross_amount_in: "1000000".to_string(),
            net_amount_in: "991500".to_string(),
            fee_amount: "8500".to_string(),
            fee_wallet: "722FsggYwUmG5nPZJ71Pnphd7CT1xPu8XFPuMpGsQuTe".to_string(),
            fee_mint: "So11111111111111111111111111111111111111112".to_string(),
        };

        let breakdown = merge_fee_breakdown(
            &serde_json::json!({"network": "0", "provider": "jupiter", "platform": "0"}),
            &plan,
        );

        assert_eq!(breakdown["platform"], "8500");
        assert_eq!(breakdown["platform_fee_bps"], 85);
        assert_eq!(
            breakdown["platform_fee_wallet"],
            "722FsggYwUmG5nPZJ71Pnphd7CT1xPu8XFPuMpGsQuTe"
        );
    }

    #[test]
    fn persisted_fee_plan_round_trips() {
        let plan = JupiterSwapFeePlan {
            fee_bps: 85,
            gross_amount_in: "1000000".to_string(),
            net_amount_in: "991500".to_string(),
            fee_amount: "8500".to_string(),
            fee_wallet: "722FsggYwUmG5nPZJ71Pnphd7CT1xPu8XFPuMpGsQuTe".to_string(),
            fee_mint: "So11111111111111111111111111111111111111112".to_string(),
        };

        let constraints = persist_fee_plan(serde_json::json!({"slippage_bps": 100}), &plan);
        let parsed = parse_fee_plan(Some(&constraints)).expect("parsed fee plan");

        assert_eq!(parsed, plan);
    }

    #[test]
    fn fee_transfer_result_serializes_cleanly() {
        let result = JupiterSwapFeeTransferResult {
            status: "succeeded".to_string(),
            attempts: 1,
            signature: Some("sig".to_string()),
            error: None,
            transferred_amount: "8500".to_string(),
            fee_wallet: "wallet".to_string(),
            fee_mint: "mint".to_string(),
        };

        let value = serde_json::to_value(&result).expect("serialize");
        assert_eq!(value["status"], "succeeded");
        assert_eq!(value["transferred_amount"], "8500");
    }
}
