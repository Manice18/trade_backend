use solana_sdk::pubkey::Pubkey;

#[derive(Debug, Clone, Copy)]
pub struct VolatilityTrackerDecoded {
    pub last_update_timestamp: u64,
    // skip padding [u8; 8]
    pub sqrt_price_reference: u128,
    pub volatility_accumulator: u128,
    pub volatility_reference: u128,
}

#[derive(Debug, Clone, Copy)]
pub struct PoolMetricsDecoded {
    pub total_protocol_base_fee: u64,
    pub total_protocol_quote_fee: u64,
    pub total_trading_base_fee: u64,
    pub total_trading_quote_fee: u64,
}

#[derive(Debug, Clone)]
pub struct VirtualPoolDecoded {
    pub volatility_tracker: VolatilityTrackerDecoded, //
    pub config: Pubkey,
    pub creator: Pubkey,
    pub base_mint: Pubkey,
    pub base_vault: Pubkey,
    pub quote_vault: Pubkey,
    pub base_reserve: u64,
    pub quote_reserve: u64,
    pub protocol_base_fee: u64,
    pub protocol_quote_fee: u64,
    // skip _padding_3, _padding_4
    pub sqrt_price: u128,
    pub activation_point: u64,
    pub pool_type: u8,
    pub is_migrated: u8,
    pub _padding_5: u8,
    pub is_protocol_withdraw_surplus: u8,
    pub migration_progress: u8,
    pub is_withdraw_leftover: u8,
    pub is_creator_withdraw_surplus: u8,
    pub migration_fee_withdraw_status: u8,
    pub metrics: PoolMetricsDecoded,
    pub finish_curve_timestamp: u64,
    pub creator_base_fee: u64,
    pub creator_quote_fee: u64,
    pub ps_base_amount: u64,
    pub _padding_1: [u64; 10],
    pub creator_weekly_tracker: [CreatorWeekTrackerDecoded; 7],
    pub pool_price_tracker: [PoolPriceTrackerDecoded; 6],
}

#[derive(Debug, Clone, Copy)]
pub struct CreatorWeekTrackerDecoded {
    pub start_timestamp: u64,
    pub amount_sold: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct PoolPriceTrackerDecoded {
    pub start_timestamp: u64,
    pub highest_sqrt_price: u128,
    pub lowest_sqrt_price: u128,
}
