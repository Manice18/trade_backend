use anyhow::{bail, Context, Result};
use cache::constants::{
    cluster_scoped_prefix, PREFIX_TOKEN_API_DETAILS, PREFIX_TOKEN_DETAILS, PREFIX_TOKEN_METRICS,
};
use cache::{CacheClient, RedisManager};
use db::config::{DatabaseConfig, DatabaseManager};
use db::TradeIndexingQueries;
use rust_decimal::Decimal;
use shared::config::RedisConfig;
use shared::types::Environment;
use std::env;
use std::str::FromStr;

const DEFAULT_MIGRATION_THRESHOLD: i64 = 300_000_000_000;

#[derive(Debug, Clone, PartialEq, Eq)]
struct RepairOptions {
    apply: bool,
    allow_production: bool,
    token_mints: Vec<String>,
}

impl Default for RepairOptions {
    fn default() -> Self {
        Self {
            apply: false,
            allow_production: false,
            token_mints: Vec::new(),
        }
    }
}

fn parse_options(args: impl IntoIterator<Item = String>) -> Result<RepairOptions> {
    let mut options = RepairOptions::default();

    for arg in args.into_iter().skip(1) {
        if arg == "--apply" {
            options.apply = true;
            continue;
        }

        if arg == "--allow-production" {
            options.allow_production = true;
            continue;
        }

        if let Some(token_mint) = arg.strip_prefix("--token=") {
            if token_mint.trim().is_empty() {
                bail!("--token requires a non-empty mint");
            }
            options.token_mints.push(token_mint.to_string());
            continue;
        }

        bail!("unknown argument: {arg}");
    }

    Ok(options)
}

fn ensure_safe_environment(environment: Environment, options: &RepairOptions) -> Result<()> {
    if environment != Environment::Production || options.allow_production {
        return Ok(());
    }

    bail!("Refusing to run in production without --allow-production");
}

async fn init_cache_client() -> Option<CacheClient> {
    match RedisManager::new(RedisConfig::from_env()).await {
        Ok(manager) => Some(CacheClient::from_handle(manager.handle())),
        Err(error) => {
            tracing::warn!(
                error = %error,
                "Failed to initialize Redis; continuing without cache invalidation"
            );
            None
        }
    }
}

async fn invalidate_token_caches(cache_client: &CacheClient, token_mint: &str) -> Result<()> {
    let token_details_key = format!(
        "{}:{token_mint}",
        cluster_scoped_prefix(PREFIX_TOKEN_DETAILS)
    );
    let token_api_details_key = format!(
        "{}:{token_mint}",
        cluster_scoped_prefix(PREFIX_TOKEN_API_DETAILS)
    );
    let token_metrics_key = format!(
        "{}:{token_mint}",
        cluster_scoped_prefix(PREFIX_TOKEN_METRICS)
    );
    let market_snapshot_key = format!("{}:{token_mint}", cluster_scoped_prefix("market_snapshot"));

    let _ = cache_client.delete(&token_details_key).await?;
    let _ = cache_client.delete(&token_api_details_key).await?;
    let _ = cache_client.delete(&token_metrics_key).await?;
    let _ = cache_client.delete(&market_snapshot_key).await?;

    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    let _observability_guard = shared::init_observability(shared::ObservabilityConfig::api())?;

    let options = parse_options(env::args().collect::<Vec<_>>())?;
    let environment = Environment::from_env();
    ensure_safe_environment(environment, &options)?;

    let database_url = env::var("DATABASE_URL").context("DATABASE_URL must be set")?;
    let db_manager = DatabaseManager::new(DatabaseConfig::single_db(database_url)).await?;
    let trade_queries = TradeIndexingQueries::new(db_manager);
    let migration_threshold = env::var("DEFAULT_MIGRATION_THRESHOLD")
        .ok()
        .and_then(|raw| Decimal::from_str(&raw).ok())
        .unwrap_or_else(|| Decimal::from(DEFAULT_MIGRATION_THRESHOLD));

    let token_filter = if options.token_mints.is_empty() {
        None
    } else {
        Some(options.token_mints.as_slice())
    };

    let preview = trade_queries
        .preview_full_supply_market_cap_repair(migration_threshold, token_filter)
        .await?;

    println!(
        "preview environment={} trades_to_update={} tokens_affected={}",
        environment, preview.trade_rows, preview.token_count
    );

    if !options.token_mints.is_empty() {
        println!("preview token filter={}", options.token_mints.join(","));
    }

    if !options.apply {
        println!("dry-run complete; re-run with --apply to update indexed_trades");
        return Ok(());
    }

    let result = trade_queries
        .repair_full_supply_market_caps(migration_threshold, token_filter)
        .await?;

    println!(
        "repair complete trades_updated={} tokens_updated={}",
        result.summary.trade_rows, result.summary.token_count
    );

    if let Some(cache_client) = init_cache_client().await {
        let mut invalidated = 0usize;
        for token_mint in &result.token_mints {
            if let Err(error) = invalidate_token_caches(&cache_client, token_mint).await {
                tracing::warn!(
                    token_mint = %token_mint,
                    error = %error,
                    "Failed to invalidate repaired token caches"
                );
                continue;
            }
            invalidated += 1;
        }

        println!("cache invalidation complete tokens_invalidated={invalidated}");
    }

    if !result.token_mints.is_empty() {
        println!("updated token mints={}", result.token_mints.join(","));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{ensure_safe_environment, parse_options, RepairOptions};
    use shared::types::Environment;

    #[test]
    fn parse_options_supports_apply_and_token_filters() {
        let options = parse_options(vec![
            "repair_market_cap_drift".to_string(),
            "--apply".to_string(),
            "--token=token-1".to_string(),
            "--token=token-2".to_string(),
        ])
        .expect("options should parse");

        assert_eq!(
            options,
            RepairOptions {
                apply: true,
                allow_production: false,
                token_mints: vec!["token-1".to_string(), "token-2".to_string()],
            }
        );
    }

    #[test]
    fn production_requires_explicit_flag() {
        let options = RepairOptions::default();
        assert!(ensure_safe_environment(Environment::Staging, &options).is_ok());
        assert!(ensure_safe_environment(Environment::Production, &options).is_err());
        assert!(ensure_safe_environment(
            Environment::Production,
            &RepairOptions {
                allow_production: true,
                ..RepairOptions::default()
            }
        )
        .is_ok());
    }
}
