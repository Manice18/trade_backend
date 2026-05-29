//! Virtual pool account structure matching the on-chain IDL.
//!
//! Uses bytemuck for zero-copy deserialization with repr(C) layout.

use bytemuck::{Pod, Zeroable};
use solana_sdk::pubkey::Pubkey;

/// Expected discriminator for VirtualPool accounts
pub const VIRTUAL_POOL_DISCRIMINATOR: [u8; 8] = [213, 224, 5, 209, 98, 69, 119, 92];

/// Q64 scale factor for sqrt_price (2^64)
const Q64: u128 = 1 << 64;
const STREAM_FUN_BASE_TOKEN_DECIMALS: i32 = 6;
const STREAM_FUN_QUOTE_TOKEN_DECIMALS: i32 = 9;

/// Volatility tracker embedded in pool (64 bytes)
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub struct VolatilityTracker {
    pub last_update_timestamp: u64,
    pub padding: [u8; 8],
    pub sqrt_price_reference: u128,
    pub volatility_accumulator: u128,
    pub volatility_reference: u128,
}

/// Pool metrics for fee tracking (32 bytes)
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub struct PoolMetrics {
    pub total_protocol_base_fee: u64,
    pub total_protocol_quote_fee: u64,
    pub total_trading_base_fee: u64,
    pub total_trading_quote_fee: u64,
}

/// Virtual pool account structure matching on-chain IDL (416 bytes without discriminator)
///
/// Uses bytemuck for zero-copy deserialization with repr(C) layout.
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub struct VirtualPool {
    // Volatility tracking (64 bytes)
    pub volatility_tracker: VolatilityTracker,

    // Pool configuration (160 bytes - 5 pubkeys)
    pub config: Pubkey,
    pub creator: Pubkey,
    pub base_mint: Pubkey,
    pub base_vault: Pubkey,
    pub quote_vault: Pubkey,

    // Reserves (16 bytes)
    pub base_reserve: u64,
    pub quote_reserve: u64,

    // Protocol fees (16 bytes)
    pub protocol_base_fee: u64,
    pub protocol_quote_fee: u64,

    // Padding (16 bytes)
    pub _padding_3: u64,
    pub _padding_4: u64,

    // Pricing (16 bytes)
    pub sqrt_price: u128,

    // Activation (8 bytes)
    pub activation_point: u64,

    // Status flags (8 bytes)
    pub pool_type: u8, // 0 = SPL, 1 = Token2022
    pub is_migrated: u8,
    pub _padding_5: u8,
    pub is_protocol_withdraw_surplus: u8,
    pub migration_progress: u8,
    pub is_withdraw_leftover: u8,
    pub is_creator_withdraw_surplus: u8,
    pub migration_fee_withdraw_status: u8,

    // Pool metrics (32 bytes)
    pub metrics: PoolMetrics,

    // Timestamps and creator fees (24 bytes)
    pub finish_curve_timestamp: u64,
    pub creator_base_fee: u64,
    pub creator_quote_fee: u64,

    // Reserved padding (56 bytes)
    pub _padding_1: [u64; 7],
}

impl VirtualPool {
    /// Parse a VirtualPool account from raw data (includes 8-byte discriminator)
    pub fn from_account_data(data: &[u8]) -> Result<Self, std::io::Error> {
        // Expected size: 8 (discriminator) + 416 (struct) = 424 bytes
        const EXPECTED_SIZE: usize = 8 + std::mem::size_of::<VirtualPool>();

        if data.len() < EXPECTED_SIZE {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "Account data too short: {} bytes, expected {}",
                    data.len(),
                    EXPECTED_SIZE
                ),
            ));
        }

        // Verify discriminator
        let discriminator = &data[0..8];
        if discriminator != VIRTUAL_POOL_DISCRIMINATOR {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "Invalid discriminator: {discriminator:?}, expected {VIRTUAL_POOL_DISCRIMINATOR:?}",
                ),
            ));
        }

        // Copy to aligned buffer and parse
        // This is necessary because slicing at offset 8 may not be aligned for u128 fields
        let pool_data = &data[8..8 + std::mem::size_of::<VirtualPool>()];
        let mut aligned_buf = VirtualPool::zeroed();
        let aligned_bytes: &mut [u8] = bytemuck::bytes_of_mut(&mut aligned_buf);
        aligned_bytes.copy_from_slice(pool_data);

        Ok(aligned_buf)
    }

    /// Get current price from sqrt_price (SOL per token)
    ///
    /// Uses the on-chain sqrt_price field (Q64 fixed-point encoding).
    /// Falls back to reserve ratio if sqrt_price is not set.
    pub fn get_price(&self) -> f64 {
        if self.sqrt_price == 0 {
            // Fallback to reserve ratio if sqrt_price not set
            if self.base_reserve == 0 {
                return 0.0;
            }
            return (self.quote_reserve as f64) / (self.base_reserve as f64);
        }
        // price = (sqrt_price / 2^64)²
        let sqrt_price_f64 = (self.sqrt_price as f64) / (Q64 as f64);
        sqrt_price_f64 * sqrt_price_f64
    }

    /// Get the UI/display price in SOL per whole token.
    ///
    /// The on-chain pool uses raw base/quote units (base has 6 decimals, quote has 9).
    /// User-facing price needs the decimal adjustment on top of the raw sqrt-price ratio.
    pub fn get_ui_price(&self) -> f64 {
        let raw_price = self.get_price();
        raw_price * 10_f64.powi(STREAM_FUN_BASE_TOKEN_DECIMALS - STREAM_FUN_QUOTE_TOKEN_DECIMALS)
    }

    /// Calculate output amount using sqrt_price-based spot estimation
    ///
    /// This provides an estimate for UX purposes. The on-chain program
    /// calculates the exact output using its multi-segment curve.
    /// The `minimum_amount_out` parameter protects against slippage.
    pub fn calculate_output_amount(&self, amount_in: u64, is_buy: bool) -> Result<u64, String> {
        let price = self.get_price();
        if price == 0.0 {
            return Err("Pool not initialized".into());
        }

        // Apply 1% fee estimate (actual fee is dynamic on-chain)
        let fee_multiplier = 0.99;

        if is_buy {
            // Buying tokens: input SOL, output tokens
            // tokens_out = sol_in / price * fee_multiplier
            let output = (amount_in as f64) / price * fee_multiplier;
            Ok(output as u64)
        } else {
            // Selling tokens: input tokens, output SOL
            // sol_out = tokens_in * price * fee_multiplier
            let output = (amount_in as f64) * price * fee_multiplier;
            Ok(output as u64)
        }
    }

    /// Calculate price impact in basis points (1 bps = 0.01%)
    ///
    /// For fresh pools (zero reserves), returns a default 1% impact.
    pub fn calculate_price_impact(&self, amount_in: u64, is_buy: bool) -> u32 {
        let reserve = if is_buy {
            self.quote_reserve
        } else {
            self.base_reserve
        };

        if reserve == 0 {
            return 100; // 1% default for fresh pools
        }

        // Impact = (amount_in / reserve) * 10000
        let impact = ((amount_in as u128 * 10000) / reserve as u128) as u32;
        impact.min(10000) // Cap at 100%
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Create a test pool with sqrt_price set for ~0.03 SOL/token
    /// sqrt(0.03) ≈ 0.1732, so sqrt_price = 0.1732 * 2^64 ≈ 3_195_080_000_000_000_000
    fn create_test_pool() -> VirtualPool {
        VirtualPool {
            volatility_tracker: VolatilityTracker {
                last_update_timestamp: 0,
                padding: [0; 8],
                sqrt_price_reference: 0,
                volatility_accumulator: 0,
                volatility_reference: 0,
            },
            config: Pubkey::default(),
            creator: Pubkey::default(),
            base_mint: Pubkey::default(),
            base_vault: Pubkey::default(),
            quote_vault: Pubkey::default(),
            base_reserve: 1_000_000_000_000, // 1M tokens (with 6 decimals)
            quote_reserve: 30_000_000_000,   // 30 SOL (with 9 decimals)
            protocol_base_fee: 0,
            protocol_quote_fee: 0,
            _padding_3: 0,
            _padding_4: 0,
            // sqrt(0.03) * 2^64 ≈ 3,195,080,000,000,000,000
            sqrt_price: 3_195_080_000_000_000_000_u128,
            activation_point: 0,
            pool_type: 1, // Token2022
            is_migrated: 0,
            _padding_5: 0,
            is_protocol_withdraw_surplus: 0,
            migration_progress: 0,
            is_withdraw_leftover: 0,
            is_creator_withdraw_surplus: 0,
            migration_fee_withdraw_status: 0,
            metrics: PoolMetrics {
                total_protocol_base_fee: 0,
                total_protocol_quote_fee: 0,
                total_trading_base_fee: 0,
                total_trading_quote_fee: 0,
            },
            finish_curve_timestamp: 0,
            creator_base_fee: 0,
            creator_quote_fee: 0,
            _padding_1: [0; 7],
        }
    }

    /// Create a fresh pool with zero reserves (mimics newly created token)
    fn create_fresh_pool() -> VirtualPool {
        VirtualPool {
            volatility_tracker: VolatilityTracker {
                last_update_timestamp: 0,
                padding: [0; 8],
                sqrt_price_reference: 0,
                volatility_accumulator: 0,
                volatility_reference: 0,
            },
            config: Pubkey::default(),
            creator: Pubkey::default(),
            base_mint: Pubkey::default(),
            base_vault: Pubkey::default(),
            quote_vault: Pubkey::default(),
            base_reserve: 0,
            quote_reserve: 0,
            protocol_base_fee: 0,
            protocol_quote_fee: 0,
            _padding_3: 0,
            _padding_4: 0,
            // sqrt(0.00001) * 2^64 - typical starting price
            sqrt_price: 58_295_818_150_454_600_u128,
            activation_point: 0,
            pool_type: 1,
            is_migrated: 0,
            _padding_5: 0,
            is_protocol_withdraw_surplus: 0,
            migration_progress: 0,
            is_withdraw_leftover: 0,
            is_creator_withdraw_surplus: 0,
            migration_fee_withdraw_status: 0,
            metrics: PoolMetrics {
                total_protocol_base_fee: 0,
                total_protocol_quote_fee: 0,
                total_trading_base_fee: 0,
                total_trading_quote_fee: 0,
            },
            finish_curve_timestamp: 0,
            creator_base_fee: 0,
            creator_quote_fee: 0,
            _padding_1: [0; 7],
        }
    }

    #[test]
    fn test_struct_size() {
        // VirtualPool should be exactly 416 bytes (without discriminator)
        assert_eq!(std::mem::size_of::<VirtualPool>(), 416);
        assert_eq!(std::mem::size_of::<VolatilityTracker>(), 64);
        assert_eq!(std::mem::size_of::<PoolMetrics>(), 32);
    }

    #[test]
    fn test_calculate_output_amount() {
        let pool = create_test_pool();

        // Buy 1 SOL worth of tokens at ~0.03 SOL/token
        // Expected: 1 SOL / 0.03 * 0.99 (fee) ≈ 33 tokens
        let output = pool.calculate_output_amount(1_000_000_000, true).unwrap();
        assert!(output > 30_000_000_000); // At least 30 tokens (with 6 decimals)
        assert!(output < 40_000_000_000); // Less than 40 tokens

        // Sell 100k tokens for SOL
        // Expected: 100k * 0.03 * 0.99 ≈ 2.97 SOL
        let output = pool
            .calculate_output_amount(100_000_000_000, false)
            .unwrap();
        assert!(output > 2_900_000_000); // At least 2.9 SOL
        assert!(output < 3_100_000_000); // Less than 3.1 SOL
    }

    #[test]
    fn test_price_impact() {
        let pool = create_test_pool();

        // 3 SOL trade on 30 SOL pool = 10% impact = 1000 bps
        let impact = pool.calculate_price_impact(3_000_000_000, true);
        assert_eq!(impact, 1000);

        // 0.3 SOL trade = 1% impact = 100 bps
        let impact = pool.calculate_price_impact(300_000_000, true);
        assert_eq!(impact, 100);
    }

    #[test]
    fn test_price_impact_fresh_pool() {
        let pool = create_fresh_pool();

        // Fresh pool returns default 1% impact = 100 bps
        let impact = pool.calculate_price_impact(1_000_000_000, true);
        assert_eq!(impact, 100);
    }

    #[test]
    fn test_get_price() {
        let pool = create_test_pool();

        // Raw price derived from sqrt_price in native pool units
        let price = pool.get_price();
        // Expected: ~0.03 in raw pool units (UI price is 1000x smaller)
        assert!((price - 0.03).abs() < 0.001);
    }

    #[test]
    fn test_get_ui_price() {
        let pool = create_test_pool();

        let price = pool.get_ui_price();
        assert!((price - 0.00003).abs() < 0.000001);
    }

    #[test]
    fn test_get_price_fallback_to_reserves() {
        let mut pool = create_test_pool();
        pool.sqrt_price = 0; // Force fallback

        let price = pool.get_price();
        // Expected: 30_000_000_000 / 1_000_000_000_000 = 0.03 SOL per token
        assert!((price - 0.03).abs() < 0.00001);
    }

    #[test]
    fn test_fresh_pool_with_sqrt_price() {
        let pool = create_fresh_pool();

        // Fresh pool should work with sqrt_price even with zero reserves
        let result = pool.calculate_output_amount(1_000_000_000, true);
        assert!(result.is_ok());

        let output = result.unwrap();
        assert!(output > 0);
    }

    #[test]
    fn test_uninitialized_pool() {
        let mut pool = create_fresh_pool();
        pool.sqrt_price = 0; // No sqrt_price and no reserves

        // Should return error for uninitialized pool
        let result = pool.calculate_output_amount(1_000_000_000, true);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("not initialized"));
    }

    #[test]
    fn test_parse_with_discriminator() {
        // Create a valid pool data buffer
        let pool = create_test_pool();
        let pool_bytes: &[u8] = bytemuck::bytes_of(&pool);

        // Prepend discriminator
        let mut data = Vec::with_capacity(8 + pool_bytes.len());
        data.extend_from_slice(&VIRTUAL_POOL_DISCRIMINATOR);
        data.extend_from_slice(pool_bytes);

        // Parse should succeed
        let parsed = VirtualPool::from_account_data(&data).unwrap();
        assert_eq!(parsed.base_reserve, pool.base_reserve);
        assert_eq!(parsed.quote_reserve, pool.quote_reserve);
    }

    #[test]
    fn test_parse_invalid_discriminator() {
        let pool = create_test_pool();
        let pool_bytes: &[u8] = bytemuck::bytes_of(&pool);

        // Use wrong discriminator
        let mut data = Vec::with_capacity(8 + pool_bytes.len());
        data.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0]);
        data.extend_from_slice(pool_bytes);

        // Parse should fail
        let result = VirtualPool::from_account_data(&data);
        assert!(result.is_err());
    }
}
