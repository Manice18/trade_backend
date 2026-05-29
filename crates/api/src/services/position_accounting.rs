use std::collections::HashMap;

use rust_decimal::Decimal;

#[derive(Debug, Clone, Default)]
pub struct MintPositionAccounting {
    pub tracked_balance: Decimal,
    pub remaining_cost_basis_sol: Decimal,
    pub remaining_cost_basis_usd: Decimal,
}

#[derive(Debug, Clone)]
pub struct TradeRealizedPnl {
    pub sold_quantity: Decimal,
    pub matched_quantity: Decimal,
    pub proceeds_sol: Decimal,
    pub proceeds_usd: Decimal,
    pub allocated_cost_basis_sol: Decimal,
    pub allocated_cost_basis_usd: Decimal,
    pub realized_pnl_sol: Decimal,
    pub realized_pnl_usd: Decimal,
}

#[derive(Debug, Clone, Default)]
pub struct ReplayResult {
    pub positions_by_mint: HashMap<String, MintPositionAccounting>,
    pub realized_by_signature: HashMap<String, TradeRealizedPnl>,
}

#[derive(Debug, Clone, Default)]
pub struct OpenPositionMetrics {
    pub cost_basis_sol: Option<Decimal>,
    pub cost_basis_usd: Option<Decimal>,
    pub current_price_sol: Option<Decimal>,
    pub value_sol: Option<Decimal>,
    pub value_usd: Option<Decimal>,
    pub pnl_sol: Option<Decimal>,
    pub pnl_usd: Option<Decimal>,
    pub pnl_pct: Option<Decimal>,
}

fn amount_epsilon() -> Decimal {
    Decimal::new(1, 9)
}

fn is_effectively_zero(value: Decimal) -> bool {
    value.abs() <= amount_epsilon()
}

pub fn replay_wallet_position_trades(
    trades: &[db::WalletPositionTrade],
    fallback_sol_usd: Decimal,
) -> ReplayResult {
    let mut result = ReplayResult::default();

    for trade in trades {
        let state = result
            .positions_by_mint
            .entry(trade.token_mint.clone())
            .or_default();

        match trade.transaction_type.as_str() {
            "buy" => {
                if trade.amount_token <= Decimal::ZERO {
                    continue;
                }

                state.tracked_balance += trade.amount_token;
                state.remaining_cost_basis_sol += trade.amount_sol.max(Decimal::ZERO);
                state.remaining_cost_basis_usd += trade.amount_sol.max(Decimal::ZERO)
                    * trade.sol_usd_price.unwrap_or(fallback_sol_usd);
            }
            "sell" => {
                if trade.amount_token <= Decimal::ZERO {
                    continue;
                }

                let sold_quantity = trade.amount_token.max(Decimal::ZERO);
                let matched_quantity = sold_quantity.min(state.tracked_balance.max(Decimal::ZERO));
                let matched_ratio = if sold_quantity > Decimal::ZERO {
                    matched_quantity / sold_quantity
                } else {
                    Decimal::ZERO
                };

                let allocated_cost_basis_sol = if state.tracked_balance > amount_epsilon()
                    && matched_quantity > Decimal::ZERO
                {
                    (state.remaining_cost_basis_sol / state.tracked_balance) * matched_quantity
                } else {
                    Decimal::ZERO
                };
                let allocated_cost_basis_usd = if state.tracked_balance > amount_epsilon()
                    && matched_quantity > Decimal::ZERO
                {
                    (state.remaining_cost_basis_usd / state.tracked_balance) * matched_quantity
                } else {
                    Decimal::ZERO
                };

                let proceeds_sol = trade.amount_sol.max(Decimal::ZERO) * matched_ratio;
                let proceeds_usd = proceeds_sol * trade.sol_usd_price.unwrap_or(fallback_sol_usd);
                let realized_pnl_sol = proceeds_sol - allocated_cost_basis_sol;
                let realized_pnl_usd = proceeds_usd - allocated_cost_basis_usd;

                if matched_quantity > Decimal::ZERO {
                    state.tracked_balance =
                        (state.tracked_balance - matched_quantity).max(Decimal::ZERO);
                    state.remaining_cost_basis_sol = (state.remaining_cost_basis_sol
                        - allocated_cost_basis_sol)
                        .max(Decimal::ZERO);
                    state.remaining_cost_basis_usd = (state.remaining_cost_basis_usd
                        - allocated_cost_basis_usd)
                        .max(Decimal::ZERO);
                }

                result.realized_by_signature.insert(
                    trade.transaction_hash.clone(),
                    TradeRealizedPnl {
                        sold_quantity,
                        matched_quantity,
                        proceeds_sol,
                        proceeds_usd,
                        allocated_cost_basis_sol,
                        allocated_cost_basis_usd,
                        realized_pnl_sol,
                        realized_pnl_usd,
                    },
                );
            }
            _ => {}
        }
    }

    result
}

pub fn compute_open_position_metrics(
    state: Option<&MintPositionAccounting>,
    current_balance: Decimal,
    current_price_sol: Option<Decimal>,
    current_sol_usd: Decimal,
) -> OpenPositionMetrics {
    let current_price_sol = current_price_sol.filter(|value| *value > Decimal::ZERO);
    let value_sol = current_price_sol.map(|price| current_balance * price);
    let value_usd = value_sol.map(|value| value * current_sol_usd);

    let Some(state) = state else {
        return OpenPositionMetrics {
            current_price_sol,
            value_sol,
            value_usd,
            ..OpenPositionMetrics::default()
        };
    };

    let cost_basis_sol = if current_balance <= Decimal::ZERO {
        Some(Decimal::ZERO)
    } else if is_effectively_zero(state.tracked_balance) {
        None
    } else if current_balance > state.tracked_balance + amount_epsilon() {
        None
    } else {
        let scale = current_balance / state.tracked_balance;
        Some(state.remaining_cost_basis_sol * scale)
    };

    let cost_basis_usd = if current_balance <= Decimal::ZERO {
        Some(Decimal::ZERO)
    } else if is_effectively_zero(state.tracked_balance) {
        None
    } else if current_balance > state.tracked_balance + amount_epsilon() {
        None
    } else {
        let scale = current_balance / state.tracked_balance;
        Some(state.remaining_cost_basis_usd * scale)
    };

    let (pnl_sol, pnl_usd, pnl_pct) = match (value_sol, value_usd, cost_basis_sol, cost_basis_usd) {
        (Some(value_sol), Some(value_usd), Some(cost_basis_sol), Some(cost_basis_usd)) => {
            let pnl_sol = value_sol - cost_basis_sol;
            let pnl_usd = value_usd - cost_basis_usd;
            let pnl_pct = if cost_basis_sol > amount_epsilon() {
                Some((pnl_sol / cost_basis_sol) * Decimal::from(100))
            } else {
                None
            };
            (Some(pnl_sol), Some(pnl_usd), pnl_pct)
        }
        _ => (None, None, None),
    };

    OpenPositionMetrics {
        cost_basis_sol,
        cost_basis_usd,
        current_price_sol,
        value_sol,
        value_usd,
        pnl_sol,
        pnl_usd,
        pnl_pct,
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use rust_decimal::Decimal;
    use uuid::Uuid;

    use super::{compute_open_position_metrics, replay_wallet_position_trades};

    fn trade(
        transaction_type: &str,
        signature: &str,
        token_mint: &str,
        amount_sol: Decimal,
        amount_token: Decimal,
        sol_usd_price: Option<Decimal>,
    ) -> db::WalletPositionTrade {
        db::WalletPositionTrade {
            id: Uuid::new_v4(),
            transaction_hash: signature.to_string(),
            token_mint: token_mint.to_string(),
            transaction_type: transaction_type.to_string(),
            amount_sol,
            amount_token,
            sol_usd_price,
            created_at: chrono::Utc::now(),
        }
    }

    #[test]
    fn buy_only_position_uses_remaining_cost_basis() {
        let trades = vec![trade(
            "buy",
            "sig-buy",
            "mint",
            Decimal::from_str("1.5").unwrap(),
            Decimal::from_str("100").unwrap(),
            Some(Decimal::from_str("150").unwrap()),
        )];
        let replay = replay_wallet_position_trades(&trades, Decimal::from_str("150").unwrap());
        let metrics = compute_open_position_metrics(
            replay.positions_by_mint.get("mint"),
            Decimal::from_str("100").unwrap(),
            Some(Decimal::from_str("0.02").unwrap()),
            Decimal::from_str("150").unwrap(),
        );

        assert_eq!(
            metrics.cost_basis_sol,
            Some(Decimal::from_str("1.5").unwrap())
        );
        assert_eq!(
            metrics.cost_basis_usd,
            Some(Decimal::from_str("225.0").unwrap())
        );
        assert_eq!(metrics.pnl_sol, Some(Decimal::from_str("0.5").unwrap()));
        assert_eq!(metrics.pnl_usd, Some(Decimal::from_str("75.0").unwrap()));
        assert_eq!(
            metrics.pnl_pct.map(|value| value.round_dp(6)),
            Some(Decimal::from_str("33.333333").unwrap())
        );
    }

    #[test]
    fn partial_sell_realizes_gain_and_keeps_remaining_basis() {
        let trades = vec![
            trade(
                "buy",
                "sig-buy",
                "mint",
                Decimal::from_str("1.0").unwrap(),
                Decimal::from_str("100").unwrap(),
                Some(Decimal::from_str("100").unwrap()),
            ),
            trade(
                "sell",
                "sig-sell",
                "mint",
                Decimal::from_str("0.8").unwrap(),
                Decimal::from_str("40").unwrap(),
                Some(Decimal::from_str("120").unwrap()),
            ),
        ];
        let replay = replay_wallet_position_trades(&trades, Decimal::from_str("120").unwrap());
        let realized = replay
            .realized_by_signature
            .get("sig-sell")
            .expect("sell realized pnl");
        assert_eq!(
            realized.allocated_cost_basis_sol,
            Decimal::from_str("0.4").unwrap()
        );
        assert_eq!(realized.realized_pnl_sol, Decimal::from_str("0.4").unwrap());

        let metrics = compute_open_position_metrics(
            replay.positions_by_mint.get("mint"),
            Decimal::from_str("60").unwrap(),
            Some(Decimal::from_str("0.02").unwrap()),
            Decimal::from_str("120").unwrap(),
        );
        assert_eq!(
            metrics.cost_basis_sol,
            Some(Decimal::from_str("0.6").unwrap())
        );
        assert_eq!(metrics.pnl_sol, Some(Decimal::from_str("0.6").unwrap()));
        assert_eq!(metrics.pnl_pct, Some(Decimal::from_str("100").unwrap()));
    }

    #[test]
    fn missing_trade_basis_keeps_value_but_hides_pnl() {
        let metrics = compute_open_position_metrics(
            None,
            Decimal::from_str("50").unwrap(),
            Some(Decimal::from_str("0.01").unwrap()),
            Decimal::from_str("150").unwrap(),
        );

        assert_eq!(metrics.value_sol, Some(Decimal::from_str("0.5").unwrap()));
        assert_eq!(metrics.value_usd, Some(Decimal::from_str("75.0").unwrap()));
        assert_eq!(metrics.cost_basis_sol, None);
        assert_eq!(metrics.pnl_sol, None);
        assert_eq!(metrics.pnl_pct, None);
    }

    #[test]
    fn higher_onchain_balance_than_tracked_hides_basis_and_pnl() {
        let trades = vec![trade(
            "buy",
            "sig-buy",
            "mint",
            Decimal::from_str("1.0").unwrap(),
            Decimal::from_str("100").unwrap(),
            Some(Decimal::from_str("150").unwrap()),
        )];
        let replay = replay_wallet_position_trades(&trades, Decimal::from_str("150").unwrap());
        let metrics = compute_open_position_metrics(
            replay.positions_by_mint.get("mint"),
            Decimal::from_str("120").unwrap(),
            Some(Decimal::from_str("0.02").unwrap()),
            Decimal::from_str("150").unwrap(),
        );

        assert_eq!(metrics.cost_basis_sol, None);
        assert_eq!(metrics.pnl_sol, None);
        assert_eq!(metrics.pnl_pct, None);
    }

    #[test]
    fn lower_onchain_balance_than_tracked_prorates_remaining_basis() {
        let trades = vec![trade(
            "buy",
            "sig-buy",
            "mint",
            Decimal::from_str("2.0").unwrap(),
            Decimal::from_str("100").unwrap(),
            Some(Decimal::from_str("150").unwrap()),
        )];
        let replay = replay_wallet_position_trades(&trades, Decimal::from_str("150").unwrap());
        let metrics = compute_open_position_metrics(
            replay.positions_by_mint.get("mint"),
            Decimal::from_str("25").unwrap(),
            Some(Decimal::from_str("0.03").unwrap()),
            Decimal::from_str("150").unwrap(),
        );

        assert_eq!(
            metrics.cost_basis_sol,
            Some(Decimal::from_str("0.5").unwrap())
        );
        assert_eq!(metrics.pnl_sol, Some(Decimal::from_str("0.25").unwrap()));
        assert_eq!(metrics.pnl_pct, Some(Decimal::from_str("50").unwrap()));
    }

    #[test]
    fn missing_price_hides_value_and_pnl() {
        let trades = vec![trade(
            "buy",
            "sig-buy",
            "mint",
            Decimal::from_str("1.0").unwrap(),
            Decimal::from_str("100").unwrap(),
            Some(Decimal::from_str("150").unwrap()),
        )];
        let replay = replay_wallet_position_trades(&trades, Decimal::from_str("150").unwrap());
        let metrics = compute_open_position_metrics(
            replay.positions_by_mint.get("mint"),
            Decimal::from_str("100").unwrap(),
            None,
            Decimal::from_str("150").unwrap(),
        );

        assert_eq!(metrics.current_price_sol, None);
        assert_eq!(metrics.value_sol, None);
        assert_eq!(metrics.pnl_sol, None);
        assert_eq!(metrics.pnl_pct, None);
        assert_eq!(
            metrics.cost_basis_sol,
            Some(Decimal::from_str("1.0").unwrap())
        );
    }
}
