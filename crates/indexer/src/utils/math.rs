use std::str::FromStr;

use rust_decimal::MathematicalOps;
use rust_decimal::{prelude::ToPrimitive, Decimal};

pub fn calculate_full_supply_market_cap(
    total_supply_raw: u64,
    token_decimals: u8,
    current_token_price_in_sol: f64,
) -> f64 {
    let total_supply = total_supply_raw as f64 / 10_f64.powi(token_decimals as i32);
    total_supply * current_token_price_in_sol
}

pub fn get_market_cap_from_sqrt_price(
    sqrt_price: u128,
    total_supply: u64,
    token_a_decimal: u8,
    token_b_decimal: u8,
) -> Result<f64, Box<dyn std::error::Error>> {
    let price = get_token_price_from_sqrt_price(
        sqrt_price,
        token_a_decimal as i32,
        token_b_decimal as i32,
    )?;

    let human_supply = Decimal::from(total_supply)
        .checked_div(
            Decimal::from(10u64)
                .checked_powi(token_a_decimal as i64)
                .ok_or("Power overflow for token_a_decimal")?,
        )
        .ok_or("Division error while calculating human supply")?;

    let price_decimal = Decimal::from_str(&price.to_string())?;

    let market_cap_decimal = price_decimal
        .checked_mul(human_supply)
        .ok_or("Multiplication overflow while calculating market cap")?;

    market_cap_decimal
        .to_f64()
        .ok_or_else(|| "Failed to convert market cap to f64".into())
}

/* formula to get price of a token in sol from sqrt price

    price = (sqrt_price / 2^64)^2 * 10^(token_base_decimal-token_quote_decimal)

*/
pub fn get_token_price_from_sqrt_price(
    sqrt_price: u128,
    token_base_decimal: i32,
    token_quote_decimal: i32,
) -> Result<f64, Box<dyn std::error::Error>> {
    let sqrt_price_decimal = Decimal::from_str(&sqrt_price.to_string())?;
    let two_pow_64 = Decimal::from_str("18446744073709551616")?; // 2^64

    // lamport_price = (sqrt_price / 2^64)^2
    let normalized = sqrt_price_decimal
        .checked_div(two_pow_64)
        .ok_or("Division error while normalizing by 2^64")?;
    let lamport_price = normalized
        .checked_mul(normalized)
        .ok_or("Multiplication overflow while squaring normalized sqrt price")?;

    let decimal_diff = token_base_decimal - token_quote_decimal;
    let power_of_ten = if decimal_diff >= 0 {
        let s = format!("1{}", "0".repeat(decimal_diff as usize));
        Decimal::from_str(&s)?
    } else {
        let s = format!("0.{}{}", "0".repeat((-decimal_diff - 1) as usize), "1");
        Decimal::from_str(&s)?
    };

    let token_price = lamport_price
        .checked_mul(power_of_ten)
        .ok_or("Final multiplication overflow")?;

    Ok(token_price.round_dp(9).to_f64().unwrap())
}

/// Calculate PnL in SOL based on buy and sell amounts
pub fn calculate_pnl(buy_sum: Decimal, sell_sum: Decimal) -> Decimal {
    buy_sum - sell_sum
}

/// Calculate PnL percentage based on price change
pub fn calculate_pnl_percent(
    price_now: Decimal,
    price_then: Decimal,
) -> Result<Decimal, Box<dyn std::error::Error>> {
    if price_then.is_zero() {
        return Ok(Decimal::ZERO);
    }

    let price_change = price_now - price_then;
    let percent = price_change
        .checked_div(price_then)
        .ok_or("Division by zero")?
        .checked_mul(Decimal::from(100))
        .ok_or("Multiplication overflow")?;

    Ok(percent.round_dp(4))
}

pub fn get_pool_curve_progress(quote_reserve: Decimal, migration_threshold: Decimal) -> f64 {
    // Compute progress = quote_reserve / threshold
    let progress = if migration_threshold.is_zero() {
        Decimal::ZERO
    } else {
        quote_reserve / migration_threshold
    };

    // Clamp between 0 and 1
    let clamped = if progress < Decimal::ZERO {
        Decimal::ZERO
    } else if progress > Decimal::ONE {
        Decimal::ONE
    } else {
        progress
    };

    clamped.to_f64().unwrap_or(0.0)
}

pub fn calculate_bonding_curve_progress(
    current_market_cap: Decimal,
    migration_threshold: Decimal,
) -> f64 {
    // Safe checked division (returns None on divide-by-zero)
    let progress = current_market_cap
        .checked_div(migration_threshold)
        .unwrap_or(Decimal::ZERO);

    // Clamp to [0, 1]
    let clamped = if progress < Decimal::ZERO {
        Decimal::ZERO
    } else if progress > Decimal::ONE {
        Decimal::ONE
    } else {
        progress
    };

    clamped.to_f64().unwrap_or(0.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn calculates_full_supply_market_cap_from_ui_supply() {
        let market_cap = calculate_full_supply_market_cap(1_000_000_000_000_000, 6, 0.00000318);
        assert!((market_cap - 3180.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_get_price_from_sqrt_price_example() {
        let price = get_token_price_from_sqrt_price(18581185303217700864, 6, 9).unwrap();
        println!("Price: {price}");
        assert!(price == 0.001014629);
    }

    #[test]
    fn test_calculate_pnl_percent_example() {
        let pnl_percent = calculate_pnl_percent(
            Decimal::from_str("0.001014629").unwrap(),
            Decimal::from_str("0.002").unwrap(),
        )
        .unwrap();
        println!("PnL Percent: {pnl_percent}");
        assert!(pnl_percent == Decimal::from_str("-49.2686").unwrap());
    }
}
