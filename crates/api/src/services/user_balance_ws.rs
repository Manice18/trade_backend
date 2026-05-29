use std::time::{Duration, Instant};

use cache::constants::TTL_USER_BALANCE;
use cache::{CacheClient, TradingCache};
use uuid::Uuid;

use crate::metrics::user_balance_ws_metrics;
use crate::runtime_config::runtime_config;
use crate::services::user_balance_snapshot::{
    build_user_balance_snapshot, to_ws_user_balance_data, user_balance_cache_key,
    UserBalanceResponse,
};

#[derive(Debug, Clone, Copy)]
pub enum UserBalanceWsSource {
    V2,
    Reconcile,
}

impl UserBalanceWsSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::V2 => "v2",
            Self::Reconcile => "reconcile",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PublishMode {
    Snapshot,
    Invalidate,
}

impl PublishMode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Snapshot => "snapshot",
            Self::Invalidate => "invalidate",
        }
    }
}

pub fn build_invalidate_message(
    channel: String,
    reason: impl Into<String>,
) -> shared::types::UnifiedServerMessage {
    shared::types::UnifiedServerMessage::UserBalanceInvalidate {
        channel,
        reason: reason.into(),
        refresh_after_ms: runtime_config().balance_ws.refresh_after_ms,
    }
}

fn build_update_message(
    channel: String,
    snapshot: &UserBalanceResponse,
) -> (PublishMode, shared::types::UnifiedServerMessage) {
    let holdings_len = snapshot.token_holdings.len();
    let threshold = runtime_config().balance_ws.holdings_snapshot_max;

    if holdings_len <= threshold {
        (
            PublishMode::Snapshot,
            shared::types::UnifiedServerMessage::UserBalance {
                channel,
                data: to_ws_user_balance_data(snapshot),
            },
        )
    } else {
        (
            PublishMode::Invalidate,
            build_invalidate_message(channel, "large_portfolio"),
        )
    }
}

pub fn user_balance_pubsub_channel(user_id: Uuid) -> String {
    format!(
        "{}:{user_id}:balance",
        cache::cluster_scoped_prefix("user_balance_ws")
    )
}

pub async fn rebuild_cache_and_publish_user_balance(
    user_id: Uuid,
    wallet_address: &str,
    cache_client: Option<&CacheClient>,
    trading_cache: Option<&TradingCache>,
    token_indexing_queries: &db::TokenIndexingQueries,
    trade_indexing_queries: &db::TradeIndexingQueries,
    trade_v2_queries: &db::TradeV2Queries,
    source: UserBalanceWsSource,
) {
    let cache_key = user_balance_cache_key(user_id, wallet_address);

    if let Some(cache) = cache_client {
        if let Err(e) = cache.delete(&cache_key).await {
            tracing::warn!(
                error = %e,
                user_id = %user_id,
                wallet_address = %wallet_address,
                "Failed to invalidate user balance cache"
            );
        }
    }

    let snapshot_started = Instant::now();
    let snapshot = match build_user_balance_snapshot(
        wallet_address,
        token_indexing_queries,
        trade_indexing_queries,
        trade_v2_queries,
        cache_client,
        trading_cache,
    )
    .await
    {
        Ok(snapshot) => {
            user_balance_ws_metrics()
                .record_snapshot_build_ms(snapshot_started.elapsed().as_millis() as u64);
            snapshot
        }
        Err(e) => {
            tracing::warn!(
                error = %e,
                user_id = %user_id,
                wallet_address = %wallet_address,
                source = source.as_str(),
                "Failed to rebuild user balance snapshot"
            );
            user_balance_ws_metrics().record_publish_fail();

            if let Some(cache) = trading_cache {
                let public_channel = format!("user:{}:balance", user_id);
                let redis_channel = user_balance_pubsub_channel(user_id);
                let invalidate = build_invalidate_message(public_channel.clone(), "snapshot_error");
                match serde_json::to_string(&invalidate) {
                    Ok(payload) => {
                        if let Err(publish_err) =
                            cache.publish_user_channel(&redis_channel, &payload).await
                        {
                            tracing::warn!(
                                error = %publish_err,
                                user_id = %user_id,
                                source = source.as_str(),
                                "Failed to publish user balance invalidate"
                            );
                            user_balance_ws_metrics().record_publish_fail();
                        } else {
                            user_balance_ws_metrics().record_published(
                                PublishMode::Invalidate.as_str(),
                                source.as_str(),
                            );
                        }
                    }
                    Err(ser_err) => {
                        tracing::warn!(
                            error = %ser_err,
                            user_id = %user_id,
                            source = source.as_str(),
                            "Failed to serialize user balance invalidate"
                        );
                        user_balance_ws_metrics().record_publish_fail();
                    }
                }
            }

            return;
        }
    };

    if let Some(cache) = cache_client {
        if let Err(e) = cache
            .set(&cache_key, &snapshot, Duration::from_secs(TTL_USER_BALANCE))
            .await
        {
            tracing::warn!(
                error = %e,
                user_id = %user_id,
                wallet_address = %wallet_address,
                "Failed to cache rebuilt user balance snapshot"
            );
        }
    }

    let Some(trading_cache) = trading_cache else {
        return;
    };

    let public_channel = format!("user:{}:balance", user_id);
    let redis_channel = user_balance_pubsub_channel(user_id);
    let (mode, message) = build_update_message(public_channel.clone(), &snapshot);

    match serde_json::to_string(&message) {
        Ok(payload) => {
            if let Err(e) = trading_cache
                .publish_user_channel(&redis_channel, &payload)
                .await
            {
                tracing::warn!(
                    error = %e,
                    user_id = %user_id,
                    source = source.as_str(),
                    mode = mode.as_str(),
                    "Failed to publish user balance update"
                );
                user_balance_ws_metrics().record_publish_fail();
            } else {
                user_balance_ws_metrics().record_published(mode.as_str(), source.as_str());
            }
        }
        Err(e) => {
            tracing::warn!(
                error = %e,
                user_id = %user_id,
                source = source.as_str(),
                mode = mode.as_str(),
                "Failed to serialize user balance update"
            );
            user_balance_ws_metrics().record_publish_fail();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::user_balance_snapshot::TokenHoldingResponse;

    fn mock_snapshot(holdings: usize) -> UserBalanceResponse {
        UserBalanceResponse {
            wallet_address: "wallet-1".to_string(),
            sol_balance: "1.000000000".to_string(),
            sol_balance_usd: "140.00".to_string(),
            usdc_balance: "0.000000".to_string(),
            token_holdings: (0..holdings)
                .map(|idx| TokenHoldingResponse {
                    token_mint: format!("mint-{idx}"),
                    symbol: None,
                    name: None,
                    balance: "1.000000".to_string(),
                    current_price_sol: Some("0.010000000".to_string()),
                    value_sol: Some("0.010000000".to_string()),
                    value_usd: Some("1.40".to_string()),
                    cost_basis_sol: Some("0.005000000".to_string()),
                    pnl_sol: Some("0.005000000".to_string()),
                    pnl_usd: Some("0.70".to_string()),
                    pnl_pct: Some("100.00".to_string()),
                })
                .collect(),
            total_value_usd: "141.40".to_string(),
        }
    }

    #[test]
    fn adaptive_mode_uses_snapshot_when_holdings_within_threshold() {
        let snapshot = mock_snapshot(1);
        let (mode, message) = build_update_message("user:x:balance".to_string(), &snapshot);

        assert_eq!(mode, PublishMode::Snapshot);
        match message {
            shared::types::UnifiedServerMessage::UserBalance { data, .. } => {
                assert_eq!(data.wallet_address, "wallet-1");
                assert_eq!(data.sol_balance, "1.000000000");
                assert_eq!(data.usdc_balance, "0.000000");
            }
            other => panic!("unexpected message: {other:?}"),
        }
    }

    #[test]
    fn adaptive_mode_uses_invalidate_when_holdings_exceed_threshold() {
        let threshold = runtime_config().balance_ws.holdings_snapshot_max;
        let snapshot = mock_snapshot(threshold.saturating_add(1));
        let (mode, message) = build_update_message("user:x:balance".to_string(), &snapshot);

        assert_eq!(mode, PublishMode::Invalidate);
        assert!(matches!(
            message,
            shared::types::UnifiedServerMessage::UserBalanceInvalidate { .. }
        ));
    }
}
