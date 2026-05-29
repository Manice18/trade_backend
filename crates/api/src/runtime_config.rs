use std::sync::OnceLock;

use shared::types::Environment;

const DEFAULT_REDIS_URL: &str = "redis://localhost:6380";
const DEFAULT_SOL_PRICE_FALLBACK_USD: f64 = 140.0;

#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    pub redis: RedisConfig,
    pub trading_queue: TradingQueueConfig,
    pub scheduler: SchedulerConfig,
    pub sol_price: SolPriceConfig,
    pub balance_ws: BalanceWsConfig,
    pub jupiter_swap_fee: JupiterSwapFeeConfig,
}

#[derive(Debug, Clone)]
pub struct RedisConfig {
    pub url: String,
    pub unified: bool,
}

#[derive(Debug, Clone)]
pub struct TradingQueueConfig {
    pub queue_reject_depth: i64,
    pub hot_queue_reject_age_ms: u64,
    pub cold_queue_reject_age_ms: u64,
    pub user_max_inflight: u64,
    pub queued_timeout_secs: u64,
    pub overload_retry_after_secs: u64,
    pub pending_timeout_secs: u64,
    pub confirm_poll_interval_ms: u64,
    pub confirm_batch_size: usize,
    pub confirm_lock_ttl_secs: u64,
    pub user_inflight_ttl_secs: u64,
    pub job_worker_count: usize,
    pub worker_count: usize,
    pub worker_max_concurrency: usize,
    pub submit_hot_concurrency: usize,
    pub submit_cold_concurrency: usize,
    pub confirm_queue_concurrency: usize,
    pub worker_use_blocking_dequeue: bool,
    pub worker_poll_interval_ms: u64,
    pub async_submit_enabled: bool,
    pub pending_payload_ttl_secs: u64,
    pub pending_signature_retention_secs: u64,
    pub queued_order_retention_secs: u64,
}

#[derive(Debug, Clone)]
pub struct SchedulerConfig {
    pub trade_queued_sweep_interval_secs: u64,
    pub metrics_collection_interval_seconds: u64,
    pub metrics_sampling_interval_seconds: u64,
}

#[derive(Debug, Clone)]
pub struct SolPriceConfig {
    pub fallback_usd: f64,
}

#[derive(Debug, Clone)]
pub struct BalanceWsConfig {
    pub holdings_snapshot_max: usize,
    pub reconcile_interval_secs: u64,
    pub refresh_after_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JupiterSwapFeeConfig {
    pub fee_bps: u16,
}

impl RuntimeConfig {
    pub fn from_env() -> Self {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    fn from_lookup<F>(lookup: F) -> Self
    where
        F: Fn(&str) -> Option<String>,
    {
        let environment = lookup("ENVIRONMENT")
            .and_then(|raw| raw.parse::<Environment>().ok())
            .unwrap_or_default();
        let queued_timeout_secs = parse_u64(&lookup, "TRADE_QUEUED_TIMEOUT_SECS", 90).max(1);
        let derived_user_inflight_ttl = queued_timeout_secs.saturating_mul(4).max(120);

        let sol_fallback = parse_f64(
            &lookup,
            "SOL_PRICE_FALLBACK_USD",
            DEFAULT_SOL_PRICE_FALLBACK_USD,
        );

        Self {
            redis: RedisConfig {
                url: lookup("REDIS_URL").unwrap_or_else(|| DEFAULT_REDIS_URL.to_string()),
                unified: parse_bool(&lookup, "REDIS_UNIFIED", false),
            },
            trading_queue: TradingQueueConfig {
                queue_reject_depth: parse_i64(&lookup, "TRADING_QUEUE_REJECT_DEPTH", 500).max(1),
                hot_queue_reject_age_ms: parse_u64(
                    &lookup,
                    "TRADING_HOT_QUEUE_REJECT_AGE_MS",
                    1_000,
                )
                .max(50),
                cold_queue_reject_age_ms: parse_u64(
                    &lookup,
                    "TRADING_COLD_QUEUE_REJECT_AGE_MS",
                    3_000,
                )
                .max(50),
                user_max_inflight: parse_u64(&lookup, "TRADING_USER_MAX_INFLIGHT", 8).max(1),
                queued_timeout_secs,
                overload_retry_after_secs: parse_u64(
                    &lookup,
                    "TRADING_OVERLOAD_RETRY_AFTER_SECS",
                    2,
                )
                .max(1),
                pending_timeout_secs: parse_u64(&lookup, "TRADING_PENDING_TIMEOUT_SECS", 300)
                    .max(30),
                confirm_poll_interval_ms: parse_u64(
                    &lookup,
                    "TRADING_CONFIRM_POLL_INTERVAL_MS",
                    100,
                )
                .max(50),
                confirm_batch_size: parse_usize(&lookup, "TRADING_CONFIRM_BATCH_SIZE", 256).max(1),
                confirm_lock_ttl_secs: parse_u64(&lookup, "TRADING_CONFIRM_LOCK_TTL_SECS", 5)
                    .max(1),
                user_inflight_ttl_secs: parse_u64(
                    &lookup,
                    "TRADING_USER_INFLIGHT_TTL_SECS",
                    derived_user_inflight_ttl,
                )
                .max(30),
                job_worker_count: parse_usize(&lookup, "JOB_WORKER_COUNT", 4).max(1),
                worker_count: parse_usize(&lookup, "TRADING_WORKER_COUNT", 8).max(1),
                worker_max_concurrency: parse_usize(&lookup, "TRADING_WORKER_MAX_CONCURRENCY", 64)
                    .max(1),
                submit_hot_concurrency: parse_usize(
                    &lookup,
                    "TRADE_SUBMIT_QUEUE_HOT_CONCURRENCY",
                    32,
                )
                .max(1),
                submit_cold_concurrency: parse_usize(
                    &lookup,
                    "TRADE_SUBMIT_QUEUE_COLD_CONCURRENCY",
                    16,
                )
                .max(1),
                confirm_queue_concurrency: parse_usize(
                    &lookup,
                    "TRADE_CONFIRM_QUEUE_CONCURRENCY",
                    32,
                )
                .max(1),
                worker_use_blocking_dequeue: parse_bool(
                    &lookup,
                    "TRADING_WORKER_USE_BLOCKING_DEQUEUE",
                    true,
                ),
                worker_poll_interval_ms: parse_u64(
                    &lookup,
                    "TRADING_WORKER_POLL_INTERVAL_MS",
                    1000,
                )
                .max(10),
                async_submit_enabled: parse_bool(
                    &lookup,
                    "TRADING_ASYNC_SUBMIT_ENABLED",
                    !environment.is_local(),
                ),
                pending_payload_ttl_secs: parse_u64(
                    &lookup,
                    "TRADING_PENDING_PAYLOAD_TTL_SECS",
                    600,
                )
                .max(60),
                pending_signature_retention_secs: parse_u64(
                    &lookup,
                    "TRADING_PENDING_SIGNATURE_RETENTION_SECS",
                    900,
                )
                .max(60),
                queued_order_retention_secs: parse_u64(
                    &lookup,
                    "TRADING_QUEUED_ORDER_RETENTION_SECS",
                    300,
                )
                .max(60),
            },
            scheduler: SchedulerConfig {
                trade_queued_sweep_interval_secs: parse_u64(
                    &lookup,
                    "TRADE_QUEUED_SWEEP_INTERVAL_SECS",
                    2,
                )
                .max(1),
                metrics_collection_interval_seconds: parse_u64(
                    &lookup,
                    "METRICS_COLLECTION_INTERVAL_SECONDS",
                    30,
                )
                .max(10),
                metrics_sampling_interval_seconds: parse_u64(
                    &lookup,
                    "METRICS_SAMPLING_INTERVAL_SECONDS",
                    60,
                )
                .max(10),
            },
            sol_price: SolPriceConfig {
                fallback_usd: if sol_fallback.is_finite() && sol_fallback > 0.0 {
                    sol_fallback
                } else {
                    DEFAULT_SOL_PRICE_FALLBACK_USD
                },
            },
            balance_ws: BalanceWsConfig {
                holdings_snapshot_max: parse_usize(&lookup, "BALANCE_WS_HOLDINGS_SNAPSHOT_MAX", 40)
                    .max(1),
                reconcile_interval_secs: parse_u64(
                    &lookup,
                    "BALANCE_WS_RECONCILE_INTERVAL_SECS",
                    30,
                )
                .max(1),
                refresh_after_ms: parse_u64(&lookup, "BALANCE_WS_REFRESH_AFTER_MS", 500),
            },
            jupiter_swap_fee: JupiterSwapFeeConfig {
                fee_bps: parse_u16(&lookup, "TRADING_JUPITER_SWAP_FEE_BPS", 0),
            },
        }
    }
}

fn parse_i64<F>(lookup: &F, name: &str, default: i64) -> i64
where
    F: Fn(&str) -> Option<String>,
{
    lookup(name)
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(default)
}

fn parse_u64<F>(lookup: &F, name: &str, default: u64) -> u64
where
    F: Fn(&str) -> Option<String>,
{
    lookup(name)
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(default)
}

fn parse_u16<F>(lookup: &F, name: &str, default: u16) -> u16
where
    F: Fn(&str) -> Option<String>,
{
    lookup(name)
        .and_then(|v| v.parse::<u16>().ok())
        .unwrap_or(default)
}

fn parse_usize<F>(lookup: &F, name: &str, default: usize) -> usize
where
    F: Fn(&str) -> Option<String>,
{
    lookup(name)
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(default)
}

fn parse_f64<F>(lookup: &F, name: &str, default: f64) -> f64
where
    F: Fn(&str) -> Option<String>,
{
    lookup(name)
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(default)
}

fn parse_bool<F>(lookup: &F, name: &str, default: bool) -> bool
where
    F: Fn(&str) -> Option<String>,
{
    lookup(name)
        .map(|v| parse_bool_value(&v))
        .unwrap_or(default)
}

fn parse_bool_value(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

static RUNTIME_CONFIG: OnceLock<RuntimeConfig> = OnceLock::new();

pub fn runtime_config() -> &'static RuntimeConfig {
    RUNTIME_CONFIG.get_or_init(RuntimeConfig::from_env)
}

#[cfg(test)]
mod tests {
    use super::RuntimeConfig;
    use std::collections::HashMap;

    fn config_from_pairs(pairs: &[(&str, &str)]) -> RuntimeConfig {
        let vars: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        RuntimeConfig::from_lookup(|name| vars.get(name).cloned())
    }

    #[test]
    fn runtime_config_defaults_match_expected_values() {
        let cfg = config_from_pairs(&[]);

        assert_eq!(cfg.redis.url, "redis://localhost:6380");
        assert!(!cfg.redis.unified);
        assert_eq!(cfg.trading_queue.queue_reject_depth, 500);
        assert_eq!(cfg.trading_queue.hot_queue_reject_age_ms, 1_000);
        assert_eq!(cfg.trading_queue.cold_queue_reject_age_ms, 3_000);
        assert_eq!(cfg.trading_queue.user_max_inflight, 8);
        assert_eq!(cfg.trading_queue.queued_timeout_secs, 90);
        assert_eq!(cfg.trading_queue.confirm_poll_interval_ms, 100);
        assert_eq!(cfg.trading_queue.confirm_batch_size, 256);
        assert!(cfg.trading_queue.worker_use_blocking_dequeue);
        assert_eq!(cfg.trading_queue.worker_poll_interval_ms, 1000);
        assert!(cfg.trading_queue.async_submit_enabled);
        assert_eq!(cfg.trading_queue.pending_payload_ttl_secs, 600);
        assert_eq!(cfg.trading_queue.pending_signature_retention_secs, 900);
        assert_eq!(cfg.trading_queue.queued_order_retention_secs, 300);
        assert_eq!(cfg.scheduler.trade_queued_sweep_interval_secs, 2);
        assert_eq!(cfg.scheduler.metrics_collection_interval_seconds, 30);
        assert_eq!(cfg.scheduler.metrics_sampling_interval_seconds, 60);
        assert_eq!(cfg.sol_price.fallback_usd, 140.0);
        assert_eq!(cfg.balance_ws.holdings_snapshot_max, 40);
        assert_eq!(cfg.balance_ws.reconcile_interval_secs, 30);
        assert_eq!(cfg.balance_ws.refresh_after_ms, 500);
        assert_eq!(cfg.jupiter_swap_fee.fee_bps, 0);
    }

    #[test]
    fn runtime_config_defaults_async_submit_off_for_local() {
        let cfg = config_from_pairs(&[("ENVIRONMENT", "local")]);

        assert!(!cfg.trading_queue.async_submit_enabled);
    }

    #[test]
    fn runtime_config_parses_explicit_overrides() {
        let cfg = config_from_pairs(&[
            ("REDIS_URL", "redis://example:6379"),
            ("REDIS_UNIFIED", "0"),
            ("TRADING_QUEUE_REJECT_DEPTH", "321"),
            ("TRADING_HOT_QUEUE_REJECT_AGE_MS", "750"),
            ("TRADING_COLD_QUEUE_REJECT_AGE_MS", "2500"),
            ("TRADING_USER_MAX_INFLIGHT", "11"),
            ("TRADING_CONFIRM_POLL_INTERVAL_MS", "500"),
            ("TRADING_CONFIRM_BATCH_SIZE", "512"),
            ("TRADING_PENDING_PAYLOAD_TTL_SECS", "1200"),
            ("TRADING_PENDING_SIGNATURE_RETENTION_SECS", "4000"),
            ("TRADING_QUEUED_ORDER_RETENTION_SECS", "1900"),
            ("TRADING_ASYNC_SUBMIT_ENABLED", "true"),
            ("JOB_WORKER_COUNT", "9"),
            ("TRADING_WORKER_COUNT", "10"),
            ("TRADING_WORKER_MAX_CONCURRENCY", "77"),
            ("TRADING_WORKER_USE_BLOCKING_DEQUEUE", "false"),
            ("TRADING_WORKER_POLL_INTERVAL_MS", "100"),
            ("TRADE_QUEUED_SWEEP_INTERVAL_SECS", "10"),
            ("METRICS_COLLECTION_INTERVAL_SECONDS", "60"),
            ("TRADING_JUPITER_SWAP_FEE_BPS", "85"),
            ("METRICS_SAMPLING_INTERVAL_SECONDS", "90"),
            ("SOL_PRICE_FALLBACK_USD", "141.5"),
            ("BALANCE_WS_HOLDINGS_SNAPSHOT_MAX", "123"),
            ("BALANCE_WS_RECONCILE_INTERVAL_SECS", "44"),
            ("BALANCE_WS_REFRESH_AFTER_MS", "750"),
        ]);

        assert_eq!(cfg.redis.url, "redis://example:6379");
        assert!(!cfg.redis.unified);
        assert_eq!(cfg.trading_queue.queue_reject_depth, 321);
        assert_eq!(cfg.trading_queue.hot_queue_reject_age_ms, 750);
        assert_eq!(cfg.trading_queue.cold_queue_reject_age_ms, 2500);
        assert_eq!(cfg.trading_queue.user_max_inflight, 11);
        assert_eq!(cfg.trading_queue.confirm_poll_interval_ms, 500);
        assert_eq!(cfg.trading_queue.confirm_batch_size, 512);
        assert_eq!(cfg.trading_queue.pending_payload_ttl_secs, 1200);
        assert_eq!(cfg.trading_queue.pending_signature_retention_secs, 4000);
        assert_eq!(cfg.trading_queue.queued_order_retention_secs, 1900);
        assert!(cfg.trading_queue.async_submit_enabled);
        assert_eq!(cfg.trading_queue.job_worker_count, 9);
        assert_eq!(cfg.trading_queue.worker_count, 10);
        assert_eq!(cfg.trading_queue.worker_max_concurrency, 77);
        assert!(!cfg.trading_queue.worker_use_blocking_dequeue);
        assert_eq!(cfg.trading_queue.worker_poll_interval_ms, 100);
        assert_eq!(cfg.scheduler.trade_queued_sweep_interval_secs, 10);
        assert_eq!(cfg.scheduler.metrics_collection_interval_seconds, 60);
        assert_eq!(cfg.jupiter_swap_fee.fee_bps, 85);
        assert_eq!(cfg.scheduler.metrics_sampling_interval_seconds, 90);
        assert_eq!(cfg.sol_price.fallback_usd, 141.5);
        assert_eq!(cfg.balance_ws.holdings_snapshot_max, 123);
        assert_eq!(cfg.balance_ws.reconcile_interval_secs, 44);
        assert_eq!(cfg.balance_ws.refresh_after_ms, 750);
    }

    #[test]
    fn runtime_config_applies_minimum_clamps() {
        let cfg = config_from_pairs(&[
            ("TRADING_QUEUE_REJECT_DEPTH", "0"),
            ("TRADING_HOT_QUEUE_REJECT_AGE_MS", "0"),
            ("TRADING_COLD_QUEUE_REJECT_AGE_MS", "0"),
            ("TRADING_USER_MAX_INFLIGHT", "0"),
            ("TRADING_PENDING_TIMEOUT_SECS", "1"),
            ("TRADING_CONFIRM_POLL_INTERVAL_MS", "1"),
            ("TRADING_CONFIRM_BATCH_SIZE", "0"),
            ("TRADING_CONFIRM_LOCK_TTL_SECS", "0"),
            ("TRADING_WORKER_POLL_INTERVAL_MS", "0"),
            ("TRADING_PENDING_PAYLOAD_TTL_SECS", "5"),
            ("TRADING_PENDING_SIGNATURE_RETENTION_SECS", "5"),
            ("TRADING_QUEUED_ORDER_RETENTION_SECS", "5"),
            ("TRADE_QUEUED_SWEEP_INTERVAL_SECS", "0"),
            ("METRICS_COLLECTION_INTERVAL_SECONDS", "1"),
            ("METRICS_SAMPLING_INTERVAL_SECONDS", "1"),
            ("SOL_PRICE_FALLBACK_USD", "0"),
            ("BALANCE_WS_HOLDINGS_SNAPSHOT_MAX", "0"),
            ("BALANCE_WS_RECONCILE_INTERVAL_SECS", "0"),
            ("BALANCE_WS_REFRESH_AFTER_MS", "0"),
        ]);

        assert_eq!(cfg.trading_queue.queue_reject_depth, 1);
        assert_eq!(cfg.trading_queue.hot_queue_reject_age_ms, 50);
        assert_eq!(cfg.trading_queue.cold_queue_reject_age_ms, 50);
        assert_eq!(cfg.trading_queue.user_max_inflight, 1);
        assert_eq!(cfg.trading_queue.pending_timeout_secs, 30);
        assert_eq!(cfg.trading_queue.confirm_poll_interval_ms, 50);
        assert_eq!(cfg.trading_queue.confirm_batch_size, 1);
        assert_eq!(cfg.trading_queue.confirm_lock_ttl_secs, 1);
        assert_eq!(cfg.trading_queue.worker_poll_interval_ms, 10);
        assert_eq!(cfg.trading_queue.pending_payload_ttl_secs, 60);
        assert_eq!(cfg.trading_queue.pending_signature_retention_secs, 60);
        assert_eq!(cfg.trading_queue.queued_order_retention_secs, 60);
        assert_eq!(cfg.scheduler.trade_queued_sweep_interval_secs, 1);
        assert_eq!(cfg.scheduler.metrics_collection_interval_seconds, 10);
        assert_eq!(cfg.scheduler.metrics_sampling_interval_seconds, 10);
        assert_eq!(cfg.sol_price.fallback_usd, 140.0);
        assert_eq!(cfg.balance_ws.holdings_snapshot_max, 1);
        assert_eq!(cfg.balance_ws.reconcile_interval_secs, 1);
        assert_eq!(cfg.balance_ws.refresh_after_ms, 0);
    }
}
