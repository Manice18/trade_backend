use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::state::AppState;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LaunchpadSourceKind {
    StreamFun,
    PumpFun,
    LetsBonk,
}

impl LaunchpadSourceKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::StreamFun => "stream_fun",
            Self::PumpFun => "pump_fun",
            Self::LetsBonk => "letsbonk",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LaunchpadLifecycleState {
    StreamNative,
    LaunchpadNative,
    MigratedExternal,
    Unsupported,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum NormalizedLaunchpadEvent {
    TokenDiscovered {
        source: LaunchpadSourceKind,
        token_mint: String,
    },
    PoolCreated {
        source: LaunchpadSourceKind,
        token_mint: String,
        pool_id: String,
    },
    TradeObserved {
        source: LaunchpadSourceKind,
        token_mint: String,
        signature: String,
    },
    MigrationObserved {
        source: LaunchpadSourceKind,
        token_mint: String,
        destination_pool_id: String,
    },
    TokenStateChanged {
        source: LaunchpadSourceKind,
        token_mint: String,
        state: LaunchpadLifecycleState,
    },
    PrimaryPoolChanged {
        source: LaunchpadSourceKind,
        token_mint: String,
        primary_pair_id: String,
    },
}

#[derive(Debug, Clone, Default)]
pub struct LaunchpadProgramRegistry {
    pub stream_fun_program_id: Option<String>,
    pub pump_fun_program_id: Option<String>,
    pub letsbonk_program_id: Option<String>,
}

impl LaunchpadProgramRegistry {
    pub fn from_env() -> Self {
        Self {
            stream_fun_program_id: std::env::var("STREAM_FUN_PROGRAM_ID").ok(),
            pump_fun_program_id: std::env::var("PUMPFUN_PROGRAM_ID").ok(),
            letsbonk_program_id: std::env::var("LETSBONK_PROGRAM_ID").ok(),
        }
    }

    pub fn configured_sources(&self) -> Vec<LaunchpadSourceKind> {
        let mut sources = Vec::new();
        if self.stream_fun_program_id.is_some() {
            sources.push(LaunchpadSourceKind::StreamFun);
        }
        if self.pump_fun_program_id.is_some() {
            sources.push(LaunchpadSourceKind::PumpFun);
        }
        if self.letsbonk_program_id.is_some() {
            sources.push(LaunchpadSourceKind::LetsBonk);
        }
        sources
    }
}

#[derive(Clone)]
pub struct LaunchpadIndexerContext {
    enabled: bool,
    poll_interval: Duration,
    program_registry: LaunchpadProgramRegistry,
}

impl LaunchpadIndexerContext {
    pub fn from_state(_state: &AppState) -> Option<Self> {
        Some(Self {
            enabled: std::env::var("LAUNCHPAD_INDEXER_ENABLED")
                .map(|value| value.eq_ignore_ascii_case("true"))
                .unwrap_or(false),
            poll_interval: Duration::from_secs(
                std::env::var("LAUNCHPAD_INDEXER_POLL_INTERVAL_SECS")
                    .ok()
                    .and_then(|raw| raw.parse::<u64>().ok())
                    .unwrap_or(15)
                    .max(1),
            ),
            program_registry: LaunchpadProgramRegistry::from_env(),
        })
    }
}

pub async fn run_launchpad_indexer_loop(context: LaunchpadIndexerContext) {
    if !context.enabled {
        tracing::info!("Launchpad indexer scaffold disabled via LAUNCHPAD_INDEXER_ENABLED=false");
        return;
    }

    let configured_sources = context.program_registry.configured_sources();
    if configured_sources.is_empty() {
        tracing::warn!(
            "Launchpad indexer enabled but no launchpad program ids are configured; staying idle"
        );
    } else {
        let sources = configured_sources
            .iter()
            .map(|source| source.as_str())
            .collect::<Vec<_>>();
        tracing::info!(sources = ?sources, "Launchpad indexer scaffold started");
    }

    let mut interval = tokio::time::interval(context.poll_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        interval.tick().await;
        tracing::debug!(
            configured_sources = context.program_registry.configured_sources().len(),
            "Launchpad indexer scaffold heartbeat"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::{LaunchpadProgramRegistry, LaunchpadSourceKind};

    #[test]
    fn configured_sources_only_include_present_program_ids() {
        let registry = LaunchpadProgramRegistry {
            stream_fun_program_id: Some("stream".to_string()),
            pump_fun_program_id: None,
            letsbonk_program_id: Some("bonk".to_string()),
        };

        assert_eq!(
            registry.configured_sources(),
            vec![
                LaunchpadSourceKind::StreamFun,
                LaunchpadSourceKind::LetsBonk
            ]
        );
    }
}
