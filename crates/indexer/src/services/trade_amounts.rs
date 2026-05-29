use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use std::collections::HashSet;

pub const WSOL_MINT: &str = "So11111111111111111111111111111111111111112";
const DEFAULT_TOKEN_DECIMALS: u8 = 6;
const DEFAULT_SOL_DECIMALS: u8 = 9;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenBalanceEntry {
    pub mint: String,
    pub owner: String,
    pub amount_raw: i128,
    pub decimals: u8,
}

impl TokenBalanceEntry {
    pub fn new(mint: String, owner: String, amount_raw: i128, decimals: u8) -> Self {
        Self {
            mint,
            owner,
            amount_raw,
            decimals,
        }
    }
}

fn sum_raw(entries: &[TokenBalanceEntry], mint: &str, owner: Option<&str>) -> i128 {
    entries
        .iter()
        .filter(|entry| entry.mint == mint)
        .filter(|entry| match owner {
            Some(target) => entry.owner == target,
            None => true,
        })
        .map(|entry| entry.amount_raw)
        .sum()
}

fn sum_raw_non_user(entries: &[TokenBalanceEntry], mint: &str, user_address: &str) -> i128 {
    entries
        .iter()
        .filter(|entry| entry.mint == mint && entry.owner != user_address)
        .map(|entry| entry.amount_raw)
        .sum()
}

fn pool_owners_for_mint(
    pre: &[TokenBalanceEntry],
    post: &[TokenBalanceEntry],
    token_mint: &str,
    user_address: &str,
) -> HashSet<String> {
    pre.iter()
        .chain(post.iter())
        .filter(|entry| entry.mint == token_mint && entry.owner != user_address)
        .map(|entry| entry.owner.clone())
        .collect()
}

fn sum_raw_for_owners(entries: &[TokenBalanceEntry], mint: &str, owners: &HashSet<String>) -> i128 {
    entries
        .iter()
        .filter(|entry| entry.mint == mint && owners.contains(&entry.owner))
        .map(|entry| entry.amount_raw)
        .sum()
}

fn find_decimals(entries: &[TokenBalanceEntry], mint: &str) -> Option<u8> {
    entries
        .iter()
        .find(|entry| entry.mint == mint)
        .map(|entry| entry.decimals)
}

fn mint_decimals(pre: &[TokenBalanceEntry], post: &[TokenBalanceEntry], mint: &str) -> u8 {
    find_decimals(post, mint)
        .or_else(|| find_decimals(pre, mint))
        .unwrap_or(if mint == WSOL_MINT {
            DEFAULT_SOL_DECIMALS
        } else {
            DEFAULT_TOKEN_DECIMALS
        })
}

fn raw_abs_to_ui(raw: i128, decimals: u8) -> Decimal {
    Decimal::from_i128_with_scale(raw.abs(), decimals as u32)
}

pub fn extract_token_mint(
    pre_token_balances: &[TokenBalanceEntry],
    post_token_balances: &[TokenBalanceEntry],
) -> Option<String> {
    let mut all_mints: Vec<String> = pre_token_balances
        .iter()
        .map(|b| b.mint.clone())
        .chain(post_token_balances.iter().map(|b| b.mint.clone()))
        .collect();
    all_mints.sort();
    all_mints.dedup();
    all_mints
        .into_iter()
        .find(|mint| mint != WSOL_MINT && !mint.is_empty())
}

pub fn determine_transaction_type(
    pre_token_balances: &[TokenBalanceEntry],
    post_token_balances: &[TokenBalanceEntry],
    token_mint: &str,
    user_address: &str,
) -> Option<String> {
    let pool_owners = pool_owners_for_mint(
        pre_token_balances,
        post_token_balances,
        token_mint,
        user_address,
    );

    let user_token_change = sum_raw(post_token_balances, token_mint, Some(user_address))
        - sum_raw(pre_token_balances, token_mint, Some(user_address));
    let user_sol_change = sum_raw(post_token_balances, WSOL_MINT, Some(user_address))
        - sum_raw(pre_token_balances, WSOL_MINT, Some(user_address));
    let pool_sol_change = if pool_owners.is_empty() {
        sum_raw_non_user(post_token_balances, WSOL_MINT, user_address)
            - sum_raw_non_user(pre_token_balances, WSOL_MINT, user_address)
    } else {
        sum_raw_for_owners(post_token_balances, WSOL_MINT, &pool_owners)
            - sum_raw_for_owners(pre_token_balances, WSOL_MINT, &pool_owners)
    };

    let effective_sol_change = if user_sol_change == 0 && pool_sol_change != 0 {
        -pool_sol_change
    } else {
        user_sol_change
    };

    if user_token_change > 0 && effective_sol_change < 0 {
        Some("buy".to_string())
    } else if user_token_change < 0 && effective_sol_change > 0 {
        Some("sell".to_string())
    } else if user_token_change > 0 && effective_sol_change == 0 {
        Some("buy".to_string())
    } else if user_token_change < 0 && effective_sol_change == 0 {
        Some("sell".to_string())
    } else {
        None
    }
}

pub fn calculate_trade_amounts(
    pre_token_balances: &[TokenBalanceEntry],
    post_token_balances: &[TokenBalanceEntry],
    token_mint: &str,
    user_address: &str,
) -> (Decimal, Decimal) {
    let pool_owners = pool_owners_for_mint(
        pre_token_balances,
        post_token_balances,
        token_mint,
        user_address,
    );

    let user_sol_change = sum_raw(post_token_balances, WSOL_MINT, Some(user_address))
        - sum_raw(pre_token_balances, WSOL_MINT, Some(user_address));
    let user_token_change = sum_raw(post_token_balances, token_mint, Some(user_address))
        - sum_raw(pre_token_balances, token_mint, Some(user_address));

    let pool_sol_change = if pool_owners.is_empty() {
        sum_raw_non_user(post_token_balances, WSOL_MINT, user_address)
            - sum_raw_non_user(pre_token_balances, WSOL_MINT, user_address)
    } else {
        sum_raw_for_owners(post_token_balances, WSOL_MINT, &pool_owners)
            - sum_raw_for_owners(pre_token_balances, WSOL_MINT, &pool_owners)
    };
    let pool_token_change = if pool_owners.is_empty() {
        sum_raw_non_user(post_token_balances, token_mint, user_address)
            - sum_raw_non_user(pre_token_balances, token_mint, user_address)
    } else {
        sum_raw_for_owners(post_token_balances, token_mint, &pool_owners)
            - sum_raw_for_owners(pre_token_balances, token_mint, &pool_owners)
    };

    let sol_change_raw = if user_sol_change == 0 && pool_sol_change != 0 {
        -pool_sol_change
    } else {
        user_sol_change
    };
    let token_change_raw = if user_token_change == 0 && pool_token_change != 0 {
        -pool_token_change
    } else {
        user_token_change
    };

    let sol_decimals = mint_decimals(pre_token_balances, post_token_balances, WSOL_MINT);
    let token_decimals = mint_decimals(pre_token_balances, post_token_balances, token_mint);

    (
        raw_abs_to_ui(sol_change_raw, sol_decimals),
        raw_abs_to_ui(token_change_raw, token_decimals),
    )
}

pub fn calculate_execution_price(
    pre_token_balances: &[TokenBalanceEntry],
    post_token_balances: &[TokenBalanceEntry],
    token_mint: &str,
    user_address: &str,
) -> Option<f64> {
    let pool_owners = pool_owners_for_mint(
        pre_token_balances,
        post_token_balances,
        token_mint,
        user_address,
    );

    let user_token_change = sum_raw(post_token_balances, token_mint, Some(user_address))
        - sum_raw(pre_token_balances, token_mint, Some(user_address));
    let user_sol_change = sum_raw(post_token_balances, WSOL_MINT, Some(user_address))
        - sum_raw(pre_token_balances, WSOL_MINT, Some(user_address));
    let pool_sol_change = if pool_owners.is_empty() {
        sum_raw_non_user(post_token_balances, WSOL_MINT, user_address)
            - sum_raw_non_user(pre_token_balances, WSOL_MINT, user_address)
    } else {
        sum_raw_for_owners(post_token_balances, WSOL_MINT, &pool_owners)
            - sum_raw_for_owners(pre_token_balances, WSOL_MINT, &pool_owners)
    };

    let effective_sol_change = if user_sol_change == 0 && pool_sol_change != 0 {
        -pool_sol_change
    } else {
        user_sol_change
    };

    if user_token_change == 0 || effective_sol_change == 0 {
        return Some(0.0);
    }

    let sol_decimals = mint_decimals(pre_token_balances, post_token_balances, WSOL_MINT);
    let token_decimals = mint_decimals(pre_token_balances, post_token_balances, token_mint);
    let sol_abs = raw_abs_to_ui(effective_sol_change, sol_decimals);
    let token_abs = raw_abs_to_ui(user_token_change, token_decimals);

    if token_abs.is_zero() {
        return Some(0.0);
    }

    (sol_abs / token_abs).to_f64()
}

#[cfg(test)]
mod tests {
    use super::{
        calculate_execution_price, calculate_trade_amounts, determine_transaction_type,
        TokenBalanceEntry, WSOL_MINT,
    };
    use rust_decimal::Decimal;

    fn entry(mint: &str, owner: &str, amount_raw: i128, decimals: u8) -> TokenBalanceEntry {
        TokenBalanceEntry::new(mint.to_string(), owner.to_string(), amount_raw, decimals)
    }

    #[test]
    fn calculates_trade_amounts_with_full_precision_from_raw_units() {
        let token_mint = "TokenMint11111111111111111111111111111111111";
        let user = "User111111111111111111111111111111111111111";
        let pool = "Pool111111111111111111111111111111111111111";

        let pre = vec![
            entry(WSOL_MINT, pool, 1_000_000_000_000, 9),
            entry(token_mint, pool, 10_000_000_000, 6),
        ];
        let post = vec![
            entry(WSOL_MINT, pool, 1_000_123_456_789, 9),
            entry(token_mint, pool, 9_876_543_211, 6),
        ];

        let (sol_amount, token_amount) = calculate_trade_amounts(&pre, &post, token_mint, user);
        assert_eq!(sol_amount, Decimal::from_str_exact("0.123456789").unwrap());
        assert_eq!(token_amount, Decimal::from_str_exact("123.456789").unwrap());
    }

    #[test]
    fn infers_buy_without_direct_user_wsol_delta() {
        let token_mint = "TokenMint11111111111111111111111111111111111";
        let user = "User111111111111111111111111111111111111111";
        let pool = "Pool111111111111111111111111111111111111111";

        let pre = vec![
            entry(token_mint, user, 1_000_000, 6),
            entry(WSOL_MINT, pool, 5_000_000_000, 9),
        ];
        let post = vec![
            entry(token_mint, user, 1_500_000, 6),
            entry(WSOL_MINT, pool, 5_100_000_000, 9),
        ];

        let tx_type = determine_transaction_type(&pre, &post, token_mint, user);
        assert_eq!(tx_type.as_deref(), Some("buy"));
    }

    #[test]
    fn ignores_unrelated_accounts_when_computing_amounts() {
        let token_mint = "TokenMint11111111111111111111111111111111111";
        let user = "User111111111111111111111111111111111111111";
        let pool = "Pool111111111111111111111111111111111111111";
        let random_owner = "Random1111111111111111111111111111111111111";

        let pre = vec![
            entry(WSOL_MINT, pool, 10_000_000_000, 9),
            entry(token_mint, pool, 20_000_000, 6),
            entry(WSOL_MINT, random_owner, 99_000_000_000, 9),
        ];
        let post = vec![
            entry(WSOL_MINT, pool, 10_500_000_000, 9),
            entry(token_mint, pool, 19_000_000, 6),
            entry(WSOL_MINT, random_owner, 100_000_000_000, 9),
        ];

        let (sol_amount, token_amount) = calculate_trade_amounts(&pre, &post, token_mint, user);
        assert_eq!(sol_amount, Decimal::from_str_exact("0.500000000").unwrap());
        assert_eq!(token_amount, Decimal::from_str_exact("1.000000").unwrap());
    }

    #[test]
    fn calculates_execution_price_from_raw_deltas() {
        let token_mint = "TokenMint11111111111111111111111111111111111";
        let user = "User111111111111111111111111111111111111111";

        let pre = vec![
            entry(token_mint, user, 2_000_000, 6),
            entry(WSOL_MINT, user, 4_000_000_000, 9),
        ];
        let post = vec![
            entry(token_mint, user, 1_000_000, 6),
            entry(WSOL_MINT, user, 4_500_000_000, 9),
        ];

        let price = calculate_execution_price(&pre, &post, token_mint, user).unwrap();
        assert!((price - 0.5).abs() < f64::EPSILON);
    }
}
