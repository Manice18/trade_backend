use solana_sdk::pubkey::Pubkey;

use crate::states::virtual_pool::{
    CreatorWeekTrackerDecoded, PoolMetricsDecoded, PoolPriceTrackerDecoded, VirtualPoolDecoded,
    VolatilityTrackerDecoded,
};

pub fn decode_virtual_pool(data: &[u8]) -> Option<VirtualPoolDecoded> {
    // Account discriminator (8 bytes) + actual data
    if data.len() < 856 {
        return None;
    }

    // Skip the 8-byte discriminator for zero_copy accounts
    let mut o = 8usize;

    let read_u64 = |o_ref: &mut usize| -> u64 {
        let mut arr = [0u8; 8];
        arr.copy_from_slice(&data[*o_ref..*o_ref + 8]);
        *o_ref += 8;
        u64::from_le_bytes(arr)
    };
    let read_u128 = |o_ref: &mut usize| -> u128 {
        let mut arr = [0u8; 16];
        arr.copy_from_slice(&data[*o_ref..*o_ref + 16]);
        *o_ref += 16;
        u128::from_le_bytes(arr)
    };
    let read_pubkey = |o_ref: &mut usize| -> Pubkey {
        let mut arr = [0u8; 32];
        arr.copy_from_slice(&data[*o_ref..*o_ref + 32]);
        *o_ref += 32;
        Pubkey::new_from_array(arr)
    };

    // VolatilityTracker (64 bytes total)
    let last_update_timestamp = read_u64(&mut o);
    o += 8; // padding [u8; 8]
    let sqrt_price_reference = read_u128(&mut o);
    let volatility_accumulator = read_u128(&mut o);
    let volatility_reference = read_u128(&mut o);
    let volatility_tracker = VolatilityTrackerDecoded {
        last_update_timestamp,
        sqrt_price_reference,
        volatility_accumulator,
        volatility_reference,
    };

    // Keys (5 * 32 = 160 bytes)
    let config = read_pubkey(&mut o);
    let creator = read_pubkey(&mut o);
    let base_mint = read_pubkey(&mut o);
    let base_vault = read_pubkey(&mut o);
    let quote_vault = read_pubkey(&mut o);

    // Reserves and protocol fees (6 * 8 = 48 bytes)
    let base_reserve = read_u64(&mut o);
    let quote_reserve = read_u64(&mut o);
    let protocol_base_fee = read_u64(&mut o);
    let protocol_quote_fee = read_u64(&mut o);
    let _padding_3 = read_u64(&mut o);
    let _padding_4 = read_u64(&mut o);

    // sqrt_price (16 bytes) + activation_point (8 bytes)
    let sqrt_price = read_u128(&mut o);
    let activation_point = read_u64(&mut o);

    // flags (8 bytes total)
    let pool_type = data[o];
    let is_migrated = data[o + 1];
    let _padding_5 = data[o + 2];
    let is_protocol_withdraw_surplus = data[o + 3];
    let migration_progress = data[o + 4];
    let is_withdraw_leftover = data[o + 5];
    let is_creator_withdraw_surplus = data[o + 6];
    let migration_fee_withdraw_status = data[o + 7];
    o += 8;

    // PoolMetrics (4 * 8 = 32 bytes)
    let total_protocol_base_fee = read_u64(&mut o);
    let total_protocol_quote_fee = read_u64(&mut o);
    let total_trading_base_fee = read_u64(&mut o);
    let total_trading_quote_fee = read_u64(&mut o);
    let metrics = PoolMetricsDecoded {
        total_protocol_base_fee,
        total_protocol_quote_fee,
        total_trading_base_fee,
        total_trading_quote_fee,
    };

    // Final fields: finish_curve_timestamp, creator fees, ps_base_amount
    let finish_curve_timestamp = read_u64(&mut o);
    let creator_base_fee = read_u64(&mut o);
    let creator_quote_fee = read_u64(&mut o);
    let ps_base_amount = read_u64(&mut o);

    // Padding array [u64; 10]
    let mut padding_arr = [0u64; 10];
    for padding in &mut padding_arr {
        *padding = read_u64(&mut o);
    }
    let _padding_1 = padding_arr;

    // Creator weekly tracker [CreatorWeekTracker; 7]
    let mut creator_weekly_tracker = [CreatorWeekTrackerDecoded {
        start_timestamp: 0,
        amount_sold: 0,
    }; 7];
    for slot in creator_weekly_tracker.iter_mut() {
        slot.start_timestamp = read_u64(&mut o);
        slot.amount_sold = read_u64(&mut o);
    }

    // Pool price tracker [PoolPriceTracker; 6]
    let mut pool_price_tracker = [PoolPriceTrackerDecoded {
        start_timestamp: 0,
        highest_sqrt_price: 0,
        lowest_sqrt_price: 0,
    }; 6];
    for slot in pool_price_tracker.iter_mut() {
        slot.start_timestamp = read_u64(&mut o);
        o += 8; // padding [u8; 8]
        slot.highest_sqrt_price = read_u128(&mut o);
        slot.lowest_sqrt_price = read_u128(&mut o);
    }

    Some(VirtualPoolDecoded {
        volatility_tracker,
        config,
        creator,
        base_mint,
        base_vault,
        quote_vault,
        base_reserve,
        quote_reserve,
        protocol_base_fee,
        protocol_quote_fee,
        sqrt_price,
        activation_point,
        pool_type,
        is_migrated,
        _padding_5,
        is_protocol_withdraw_surplus,
        migration_progress,
        is_withdraw_leftover,
        is_creator_withdraw_surplus,
        migration_fee_withdraw_status,
        metrics,
        finish_curve_timestamp,
        creator_base_fee,
        creator_quote_fee,
        ps_base_amount,
        _padding_1,
        creator_weekly_tracker,
        pool_price_tracker,
    })
}
