//! Priority fee calculation for Solana transactions.
//!
//! Provides utilities for calculating and applying priority fees to transactions.
//! Priority fees help ensure transactions are processed quickly during network congestion.

use solana_sdk::{instruction::Instruction, pubkey::Pubkey};

/// Compute Budget program ID
pub const COMPUTE_BUDGET_PROGRAM_ID: Pubkey =
    solana_sdk::pubkey!("ComputeBudget111111111111111111111111111111");

/// Default priority fee tiers in lamports (micro-lamports per compute unit)
pub const PRIORITY_FEE_LOW: u64 = 1_000;
pub const PRIORITY_FEE_MEDIUM: u64 = 10_000;
pub const PRIORITY_FEE_HIGH: u64 = 50_000;
pub const PRIORITY_FEE_MAX: u64 = 500_000;

/// Compute unit limit for swap transactions
/// Swap operations typically use 100k-150k compute units
pub const SWAP_COMPUTE_UNIT_LIMIT: u32 = 200_000;

/// Compute unit limit for token creation transactions
/// Token creation with metadata typically uses 150k-200k compute units
pub const CREATE_TOKEN_COMPUTE_UNIT_LIMIT: u32 = 400_000;

/// Compute unit limit for token send transactions
/// Token transfers with potential ATA creation typically use 50k-100k compute units
pub const SEND_COMPUTE_UNIT_LIMIT: u32 = 150_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PriorityFeeCluster {
    Devnet,
    Mainnet,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CongestionMode {
    Normal,
    Elevated,
}

impl CongestionMode {
    pub fn from_env() -> Self {
        match std::env::var("TRADING_JITO_CONGESTION_MODE")
            .ok()
            .as_deref()
        {
            Some(value) if value.eq_ignore_ascii_case("elevated") => Self::Elevated,
            _ => Self::Normal,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Elevated => "elevated",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StmPriorityFeePolicyInput {
    pub requested_priority_fee: Option<u64>,
    pub cluster: PriorityFeeCluster,
    pub jito_enabled: bool,
    pub tip_account_configured: bool,
    pub recent_landing_success_bps: Option<u16>,
    pub congestion_mode: CongestionMode,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StmPriorityFeePlan {
    pub user_priority_fee_budget_micro_lamports: u64,
    pub compute_unit_price_micro_lamports: u64,
    pub jito_tip_lamports: u64,
    pub estimated_compute_fee_lamports: u64,
    pub estimated_total_lamports: u64,
    pub policy_label: String,
    pub recent_landing_success_bps: Option<u16>,
    pub congestion_mode: CongestionMode,
}

impl StmPriorityFeePlan {
    pub fn optimistic_state(&self) -> Option<&'static str> {
        (self.jito_tip_lamports > 0).then_some("jito_accepted")
    }
}

/// Priority fee tier
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PriorityFeeTier {
    /// Low priority (1,000 micro-lamports/CU)
    Low,
    /// Medium priority (10,000 micro-lamports/CU) - Default
    #[default]
    Medium,
    /// High priority (50,000 micro-lamports/CU)
    High,
    /// Custom fee (user-specified)
    Custom(u64),
}

impl PriorityFeeTier {
    /// Convert tier to lamports (micro-lamports per compute unit)
    pub fn to_micro_lamports(self) -> u64 {
        match self {
            PriorityFeeTier::Low => PRIORITY_FEE_LOW,
            PriorityFeeTier::Medium => PRIORITY_FEE_MEDIUM,
            PriorityFeeTier::High => PRIORITY_FEE_HIGH,
            PriorityFeeTier::Custom(fee) => fee,
        }
    }

    /// Get tier from a string representation
    #[allow(clippy::should_implement_trait)]
    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "low" => Some(PriorityFeeTier::Low),
            "medium" | "default" => Some(PriorityFeeTier::Medium),
            "high" => Some(PriorityFeeTier::High),
            _ => None,
        }
    }
}

/// Calculate priority fee for a transaction.
///
/// If user specifies a fee, use that (capped at 2x HIGH tier for safety).
/// Otherwise use the default MEDIUM tier.
///
/// # Arguments
/// * `user_specified` - Optional user-specified priority fee in micro-lamports/CU
///
/// # Returns
/// Priority fee in micro-lamports per compute unit
pub fn calculate_priority_fee(user_specified: Option<u64>) -> u64 {
    // If user specified a fee, use it (capped for safety)
    if let Some(fee) = user_specified {
        let max_allowed = PRIORITY_FEE_MAX;
        return fee.min(max_allowed);
    }

    // Default to medium tier for trading
    PRIORITY_FEE_MEDIUM
}

/// Build compute budget instructions for priority fee.
///
/// Creates two instructions:
/// 1. SetComputeUnitLimit - Sets max compute units for the transaction
/// 2. SetComputeUnitPrice - Sets the priority fee per compute unit
///
/// # Arguments
/// * `priority_fee` - Fee in micro-lamports per compute unit
/// * `compute_unit_limit` - Maximum compute units for the transaction
///
/// # Returns
/// Vector of compute budget instructions (should be at start of transaction)
pub fn build_priority_fee_instructions(
    priority_fee: u64,
    compute_unit_limit: u32,
) -> Vec<Instruction> {
    vec![
        build_set_compute_unit_limit(compute_unit_limit),
        build_set_compute_unit_price(priority_fee),
    ]
}

/// Build SetComputeUnitLimit instruction
/// Discriminant = 2, followed by u32 limit
fn build_set_compute_unit_limit(limit: u32) -> Instruction {
    let mut data = vec![2u8]; // SetComputeUnitLimit discriminant
    data.extend_from_slice(&limit.to_le_bytes());
    Instruction {
        program_id: COMPUTE_BUDGET_PROGRAM_ID,
        accounts: vec![],
        data,
    }
}

/// Build SetComputeUnitPrice instruction
/// Discriminant = 3, followed by u64 micro-lamports
fn build_set_compute_unit_price(micro_lamports: u64) -> Instruction {
    let mut data = vec![3u8]; // SetComputeUnitPrice discriminant
    data.extend_from_slice(&micro_lamports.to_le_bytes());
    Instruction {
        program_id: COMPUTE_BUDGET_PROGRAM_ID,
        accounts: vec![],
        data,
    }
}

/// Build compute budget instructions for swap transactions.
///
/// Uses SWAP_COMPUTE_UNIT_LIMIT (200,000 CU).
pub fn build_swap_priority_fee_instructions(priority_fee: u64) -> Vec<Instruction> {
    build_priority_fee_instructions(priority_fee, SWAP_COMPUTE_UNIT_LIMIT)
}

/// Build compute budget instructions for token creation transactions.
///
/// Uses CREATE_TOKEN_COMPUTE_UNIT_LIMIT (400,000 CU).
pub fn build_create_token_priority_fee_instructions(priority_fee: u64) -> Vec<Instruction> {
    build_priority_fee_instructions(priority_fee, CREATE_TOKEN_COMPUTE_UNIT_LIMIT)
}

/// Build compute budget instructions for token send transactions.
///
/// Uses SEND_COMPUTE_UNIT_LIMIT (150,000 CU).
pub fn build_send_priority_fee_instructions(priority_fee: u64) -> Vec<Instruction> {
    build_priority_fee_instructions(priority_fee, SEND_COMPUTE_UNIT_LIMIT)
}

/// Estimate total priority fee cost in lamports for a transaction.
///
/// # Arguments
/// * `priority_fee` - Fee in micro-lamports per compute unit
/// * `compute_units` - Estimated compute units for the transaction
///
/// # Returns
/// Total fee in lamports
pub fn estimate_priority_fee_cost(priority_fee: u64, compute_units: u32) -> u64 {
    // micro-lamports per CU * CU / 1_000_000 = lamports
    (priority_fee as u128 * compute_units as u128 / 1_000_000) as u64
}

pub fn split_stm_priority_fee_budget(input: StmPriorityFeePolicyInput) -> StmPriorityFeePlan {
    let total_budget_micro_lamports = calculate_priority_fee(input.requested_priority_fee);
    let total_budget_lamports =
        estimate_priority_fee_cost(total_budget_micro_lamports, SWAP_COMPUTE_UNIT_LIMIT);

    let (compute_unit_price_micro_lamports, jito_tip_lamports, policy_label) = match input.cluster {
        PriorityFeeCluster::Devnet => (
            total_budget_micro_lamports,
            0,
            "stm_devnet_compute_only".to_string(),
        ),
        PriorityFeeCluster::Mainnet if !input.jito_enabled => (
            total_budget_micro_lamports,
            0,
            "stm_mainnet_rpc_only".to_string(),
        ),
        PriorityFeeCluster::Mainnet if !input.tip_account_configured => (
            total_budget_micro_lamports,
            0,
            "stm_mainnet_jito_unavailable_no_tip_account".to_string(),
        ),
        PriorityFeeCluster::Mainnet => {
            let recent_success_bps = input.recent_landing_success_bps.unwrap_or(9_700);
            let tip_share_bps = if input.congestion_mode == CongestionMode::Elevated {
                4_500_u64
            } else if recent_success_bps < 9_500 {
                5_500_u64
            } else {
                3_000_u64
            };
            let mut jito_tip_lamports =
                total_budget_lamports.saturating_mul(tip_share_bps) / 10_000;
            if total_budget_lamports > 0 && jito_tip_lamports == 0 {
                jito_tip_lamports = 1;
            }
            let compute_budget_lamports = total_budget_lamports.saturating_sub(jito_tip_lamports);
            let mut compute_unit_price_micro_lamports =
                ((compute_budget_lamports as u128) * 1_000_000u128
                    / (SWAP_COMPUTE_UNIT_LIMIT as u128)) as u64;
            if total_budget_micro_lamports > 0 && compute_unit_price_micro_lamports == 0 {
                compute_unit_price_micro_lamports = 1;
            }

            let label = if input.congestion_mode == CongestionMode::Elevated {
                "stm_mainnet_jito_elevated"
            } else if recent_success_bps < 9_500 {
                "stm_mainnet_jito_recovery"
            } else {
                "stm_mainnet_jito_balanced"
            };

            (
                compute_unit_price_micro_lamports,
                jito_tip_lamports,
                label.to_string(),
            )
        }
    };

    let estimated_compute_fee_lamports =
        estimate_priority_fee_cost(compute_unit_price_micro_lamports, SWAP_COMPUTE_UNIT_LIMIT);

    StmPriorityFeePlan {
        user_priority_fee_budget_micro_lamports: total_budget_micro_lamports,
        compute_unit_price_micro_lamports,
        jito_tip_lamports,
        estimated_compute_fee_lamports,
        estimated_total_lamports: estimated_compute_fee_lamports.saturating_add(jito_tip_lamports),
        policy_label,
        recent_landing_success_bps: input.recent_landing_success_bps,
        congestion_mode: input.congestion_mode,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_priority_fee_tiers() {
        assert_eq!(PriorityFeeTier::Low.to_micro_lamports(), PRIORITY_FEE_LOW);
        assert_eq!(
            PriorityFeeTier::Medium.to_micro_lamports(),
            PRIORITY_FEE_MEDIUM
        );
        assert_eq!(PriorityFeeTier::High.to_micro_lamports(), PRIORITY_FEE_HIGH);
        assert_eq!(PriorityFeeTier::Custom(12345).to_micro_lamports(), 12345);
    }

    #[test]
    fn test_default_tier() {
        assert_eq!(PriorityFeeTier::default(), PriorityFeeTier::Medium);
    }

    #[test]
    fn test_calculate_priority_fee_default() {
        let fee = calculate_priority_fee(None);
        assert_eq!(fee, PRIORITY_FEE_MEDIUM);
    }

    #[test]
    fn test_calculate_priority_fee_user_specified() {
        let fee = calculate_priority_fee(Some(25_000));
        assert_eq!(fee, 25_000);
    }

    #[test]
    fn test_calculate_priority_fee_capped() {
        // Should be capped at PRIORITY_FEE_MAX
        let fee = calculate_priority_fee(Some(10_000_000));
        assert_eq!(fee, PRIORITY_FEE_MAX);
    }

    #[test]
    fn test_build_priority_fee_instructions() {
        let instructions = build_priority_fee_instructions(10_000, 200_000);
        assert_eq!(instructions.len(), 2);
    }

    #[test]
    fn test_estimate_priority_fee_cost() {
        // 10,000 micro-lamports/CU * 200,000 CU = 2,000,000,000 micro-lamports = 2,000 lamports
        let cost = estimate_priority_fee_cost(10_000, 200_000);
        assert_eq!(cost, 2_000);
    }

    #[test]
    fn stm_fee_split_defaults_to_compute_only_on_devnet() {
        let plan = split_stm_priority_fee_budget(StmPriorityFeePolicyInput {
            requested_priority_fee: Some(25_000),
            cluster: PriorityFeeCluster::Devnet,
            jito_enabled: false,
            tip_account_configured: false,
            recent_landing_success_bps: None,
            congestion_mode: CongestionMode::Normal,
        });

        assert_eq!(plan.compute_unit_price_micro_lamports, 25_000);
        assert_eq!(plan.jito_tip_lamports, 0);
        assert_eq!(plan.policy_label, "stm_devnet_compute_only");
    }

    #[test]
    fn stm_fee_split_shifts_budget_to_jito_under_elevated_congestion() {
        let plan = split_stm_priority_fee_budget(StmPriorityFeePolicyInput {
            requested_priority_fee: Some(50_000),
            cluster: PriorityFeeCluster::Mainnet,
            jito_enabled: true,
            tip_account_configured: true,
            recent_landing_success_bps: Some(9_400),
            congestion_mode: CongestionMode::Elevated,
        });

        assert!(plan.jito_tip_lamports > 0);
        assert!(plan.compute_unit_price_micro_lamports < 50_000);
        assert_eq!(plan.policy_label, "stm_mainnet_jito_elevated");
    }

    #[test]
    fn stm_fee_split_handles_zero_budget() {
        let plan = split_stm_priority_fee_budget(StmPriorityFeePolicyInput {
            requested_priority_fee: Some(0),
            cluster: PriorityFeeCluster::Mainnet,
            jito_enabled: true,
            tip_account_configured: true,
            recent_landing_success_bps: Some(9_900),
            congestion_mode: CongestionMode::Normal,
        });

        assert_eq!(plan.compute_unit_price_micro_lamports, 0);
        assert_eq!(plan.jito_tip_lamports, 0);
        assert_eq!(plan.estimated_total_lamports, 0);
    }

    #[test]
    fn test_tier_from_str() {
        assert_eq!(PriorityFeeTier::from_str("low"), Some(PriorityFeeTier::Low));
        assert_eq!(
            PriorityFeeTier::from_str("MEDIUM"),
            Some(PriorityFeeTier::Medium)
        );
        assert_eq!(
            PriorityFeeTier::from_str("High"),
            Some(PriorityFeeTier::High)
        );
        assert_eq!(
            PriorityFeeTier::from_str("default"),
            Some(PriorityFeeTier::Medium)
        );
        assert_eq!(PriorityFeeTier::from_str("invalid"), None);
    }
}
