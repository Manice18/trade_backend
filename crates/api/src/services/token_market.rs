use std::collections::HashSet;

use db::TokenPolicy;

use crate::services::primary_pair_registry::primary_pair_id_for_token;

const DEFAULT_MARKET_MODE_EXTERNAL_SPL: &str = "external_spl";
const DEFAULT_EXECUTION_PROVIDER_DISABLED: &str = "disabled";
const DEFAULT_DATA_PROVIDER_TRACKER_HTTP: &str = "tracker_http";
const DEFAULT_READ_PROVIDER_FALLBACK: &str = "fallback";
const STREAM_NATIVE: &str = "stream_native";
const EXTERNAL_SPL: &str = "external_spl";
const INTERNAL: &str = "internal";
const TRACKER_STREAM: &str = "tracker_stream";
const TRACKER_HTTP: &str = "tracker_http";
const READ_FALLBACK: &str = "fallback";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenExecutionCluster {
    Devnet,
    Mainnet,
}

impl TokenExecutionCluster {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Devnet => "devnet",
            Self::Mainnet => "mainnet",
        }
    }

    pub fn use_mainnet(&self) -> bool {
        matches!(self, Self::Mainnet)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenMarketProfile {
    pub market_mode: String,
    pub launchpad_source: Option<String>,
    pub execution_provider: String,
    pub data_provider: String,
    pub execution_tier: String,
    pub data_tier: String,
    pub read_provider: String,
    pub read_tier: String,
    pub primary_pair_id: Option<String>,
    pub is_hot_compat: bool,
}

impl TokenMarketProfile {
    pub fn stream_native() -> Self {
        Self {
            market_mode: STREAM_NATIVE.to_string(),
            launchpad_source: Some("stream_fun".to_string()),
            execution_provider: "stream_fun".to_string(),
            data_provider: INTERNAL.to_string(),
            execution_tier: "hot".to_string(),
            data_tier: "hot".to_string(),
            read_provider: INTERNAL.to_string(),
            read_tier: "hot".to_string(),
            primary_pair_id: None,
            is_hot_compat: true,
        }
    }

    pub fn external_spl(
        data_provider: &str,
        execution_tier: &str,
        data_tier: &str,
        read_provider: &str,
        read_tier: &str,
        primary_pair_id: Option<String>,
    ) -> Self {
        Self {
            market_mode: EXTERNAL_SPL.to_string(),
            launchpad_source: None,
            execution_provider: "jupiter".to_string(),
            data_provider: data_provider.to_string(),
            execution_tier: execution_tier.to_string(),
            data_tier: data_tier.to_string(),
            read_provider: read_provider.to_string(),
            read_tier: read_tier.to_string(),
            primary_pair_id,
            is_hot_compat: execution_tier.eq_ignore_ascii_case("hot")
                || matches!(data_tier, "hot" | "warm"),
        }
    }

    pub fn unsupported_external() -> Self {
        Self {
            market_mode: EXTERNAL_SPL.to_string(),
            launchpad_source: None,
            execution_provider: "jupiter".to_string(),
            data_provider: DEFAULT_DATA_PROVIDER_TRACKER_HTTP.to_string(),
            execution_tier: "cold".to_string(),
            data_tier: "cold".to_string(),
            read_provider: DEFAULT_READ_PROVIDER_FALLBACK.to_string(),
            read_tier: "cold".to_string(),
            primary_pair_id: None,
            is_hot_compat: true,
        }
    }

    pub fn is_stream_native(&self) -> bool {
        self.market_mode == STREAM_NATIVE
    }

    pub fn is_external_spl(&self) -> bool {
        self.market_mode == EXTERNAL_SPL
    }

    pub fn prefers_stream_data(&self) -> bool {
        self.data_provider == TRACKER_STREAM
    }

    pub fn owns_reads(&self) -> bool {
        self.read_provider == INTERNAL
    }

    pub fn execution_cluster(&self) -> Option<TokenExecutionCluster> {
        if self.market_mode == STREAM_NATIVE && self.execution_provider == "stream_fun" {
            let use_mainnet = std::env::var("STREAM_FUN_USE_MAINNET")
                .map(|value| value.eq_ignore_ascii_case("true"))
                .unwrap_or(false);
            return Some(if use_mainnet {
                TokenExecutionCluster::Mainnet
            } else {
                TokenExecutionCluster::Devnet
            });
        }

        if self.market_mode == EXTERNAL_SPL && self.execution_provider == "jupiter" {
            return Some(TokenExecutionCluster::Mainnet);
        }

        None
    }
}

pub fn manual_override_mode(policy: Option<&TokenPolicy>) -> &'static str {
    match policy.and_then(|value| value.manual_hot_override) {
        Some(true) => "hot",
        Some(false) => "cold",
        None => "default",
    }
}

pub fn profile_supported_on_current_cluster(profile: &TokenMarketProfile, is_devnet: bool) -> bool {
    let current_cluster = if is_devnet {
        TokenExecutionCluster::Devnet
    } else {
        TokenExecutionCluster::Mainnet
    };

    matches!(
        profile.execution_cluster(),
        Some(execution_cluster) if execution_cluster == current_cluster
    )
}

pub fn majors_allowlist_from_env() -> HashSet<String> {
    std::env::var("TRADING_MAJORS_ALLOWLIST")
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

pub fn owned_read_majors_allowlist_from_env() -> HashSet<String> {
    let explicit = std::env::var("TRADING_OWNED_READ_MAJORS")
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
        .collect::<HashSet<_>>();

    if explicit.is_empty() {
        majors_allowlist_from_env()
    } else {
        explicit
    }
}

pub fn build_market_profile(
    policy: Option<&TokenPolicy>,
    pool_exists: bool,
    majors_allowlist: &HashSet<String>,
    _owned_read_allowlist: &HashSet<String>,
    token_mint: &str,
) -> TokenMarketProfile {
    if pool_exists {
        let mut profile = TokenMarketProfile::stream_native();
        profile.primary_pair_id = primary_pair_id_for_token(token_mint, None, true);
        return profile;
    }

    if let Some(policy) = policy {
        let mut profile = TokenMarketProfile {
            market_mode: if policy.market_mode.is_empty() {
                DEFAULT_MARKET_MODE_EXTERNAL_SPL.to_string()
            } else {
                policy.market_mode.clone()
            },
            launchpad_source: policy.launchpad_source.clone(),
            execution_provider: if policy.execution_provider.is_empty() {
                DEFAULT_EXECUTION_PROVIDER_DISABLED.to_string()
            } else {
                policy.execution_provider.clone()
            },
            data_provider: if policy.data_provider.is_empty() {
                DEFAULT_DATA_PROVIDER_TRACKER_HTTP.to_string()
            } else {
                policy.data_provider.clone()
            },
            execution_tier: if policy.execution_tier.is_empty() {
                if policy.is_hot {
                    "hot".to_string()
                } else {
                    "cold".to_string()
                }
            } else {
                policy.execution_tier.clone()
            },
            data_tier: if policy.data_tier.is_empty() {
                if policy.is_hot {
                    "hot".to_string()
                } else {
                    "cold".to_string()
                }
            } else {
                policy.data_tier.clone()
            },
            read_provider: if policy.read_provider.is_empty() {
                DEFAULT_READ_PROVIDER_FALLBACK.to_string()
            } else {
                policy.read_provider.clone()
            },
            read_tier: if policy.read_tier.is_empty() {
                "cold".to_string()
            } else {
                policy.read_tier.clone()
            },
            primary_pair_id: policy.primary_pair_id.clone(),
            is_hot_compat: policy.is_hot,
        };

        if policy.home_feed_hot && profile.market_mode == EXTERNAL_SPL {
            profile.execution_provider = "jupiter".to_string();
            profile.data_provider = TRACKER_STREAM.to_string();
            profile.execution_tier = "hot".to_string();
            profile.data_tier = "hot".to_string();
            profile.is_hot_compat = true;
        } else {
            match policy.manual_hot_override {
                Some(true) if profile.market_mode == EXTERNAL_SPL => {
                    profile.execution_provider = "jupiter".to_string();
                    profile.data_provider = TRACKER_STREAM.to_string();
                    profile.execution_tier = "hot".to_string();
                    profile.data_tier = "hot".to_string();
                    profile.is_hot_compat = true;
                }
                Some(false) if profile.market_mode == EXTERNAL_SPL => {
                    profile.execution_provider = "jupiter".to_string();
                    profile.data_provider = TRACKER_HTTP.to_string();
                    profile.execution_tier = "cold".to_string();
                    profile.data_tier = "cold".to_string();
                    profile.is_hot_compat = false;
                }
                _ => {}
            }
        }

        if policy.manual_hot_override.is_none()
            && majors_allowlist.contains(token_mint)
            && profile.market_mode == EXTERNAL_SPL
        {
            profile.data_provider = TRACKER_STREAM.to_string();
            profile.execution_provider = "jupiter".to_string();
            profile.execution_tier = "hot".to_string();
            profile.data_tier = "hot".to_string();
            profile.is_hot_compat = true;
        }

        if profile.market_mode == EXTERNAL_SPL {
            profile.read_provider = READ_FALLBACK.to_string();
            profile.read_tier = if profile.execution_tier.eq_ignore_ascii_case("hot")
                || profile.data_tier.eq_ignore_ascii_case("hot")
            {
                "hot".to_string()
            } else {
                "cold".to_string()
            };
        }

        profile.primary_pair_id = primary_pair_id_for_token(
            token_mint,
            profile.primary_pair_id.as_deref(),
            profile.owns_reads(),
        );

        return profile;
    }

    if majors_allowlist.contains(token_mint) {
        return TokenMarketProfile::external_spl(
            TRACKER_STREAM,
            "hot",
            "hot",
            READ_FALLBACK,
            "hot",
            primary_pair_id_for_token(token_mint, None, true),
        );
    }

    TokenMarketProfile::unsupported_external()
}

pub fn tracker_backed_external_profile(
    token_mint: &str,
    majors_allowlist: &HashSet<String>,
) -> TokenMarketProfile {
    if majors_allowlist.contains(token_mint) {
        TokenMarketProfile::external_spl(
            "tracker_stream",
            "hot",
            "hot",
            "fallback",
            "hot",
            Some(token_mint.to_string()),
        )
    } else {
        TokenMarketProfile::external_spl(
            "tracker_http",
            "cold",
            "cold",
            "fallback",
            "cold",
            Some(token_mint.to_string()),
        )
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use db::TokenPolicy;
    use serde_json::json;

    use super::*;

    struct EnvGuard {
        key: &'static str,
        previous: Option<String>,
    }

    impl EnvGuard {
        fn set(key: &'static str, value: &str) -> Self {
            let previous = std::env::var(key).ok();
            std::env::set_var(key, value);
            Self { key, previous }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            if let Some(previous) = self.previous.as_ref() {
                std::env::set_var(self.key, previous);
            } else {
                std::env::remove_var(self.key);
            }
        }
    }

    fn external_policy(manual_hot_override: Option<bool>, home_feed_hot: bool) -> TokenPolicy {
        TokenPolicy {
            mint: "mint".to_string(),
            symbol: None,
            name: None,
            decimals: Some(6),
            image_url: None,
            tradability_status: "active".to_string(),
            unsupported_reason: None,
            risk_flags: json!([]),
            provider_flags: json!({"jupiter": true, "pump_stm": false}),
            market_mode: "external_spl".to_string(),
            launchpad_source: None,
            execution_provider: "jupiter".to_string(),
            data_provider: "tracker_http".to_string(),
            execution_tier: "cold".to_string(),
            data_tier: "cold".to_string(),
            read_provider: "fallback".to_string(),
            read_tier: "cold".to_string(),
            primary_pair_id: None,
            home_feed_hot,
            manual_hot_override,
            manual_override_updated_at: manual_hot_override.map(|_| Utc::now()),
            is_hot: false,
            source: "test".to_string(),
            created_at: Utc::now(),
            updated_at: Utc::now(),
        }
    }

    #[test]
    fn manual_hot_override_beats_allowlist() {
        let policy = external_policy(Some(true), false);
        let mut allowlist = HashSet::new();
        allowlist.insert("mint".to_string());

        let profile =
            build_market_profile(Some(&policy), false, &allowlist, &HashSet::new(), "mint");

        assert_eq!(profile.data_provider, "tracker_stream");
        assert_eq!(profile.execution_tier, "hot");
        assert_eq!(profile.data_tier, "hot");
        assert!(profile.is_hot_compat);
    }

    #[test]
    fn manual_cold_override_beats_allowlist() {
        let policy = external_policy(Some(false), false);
        let mut allowlist = HashSet::new();
        allowlist.insert("mint".to_string());

        let profile =
            build_market_profile(Some(&policy), false, &allowlist, &HashSet::new(), "mint");

        assert_eq!(profile.data_provider, "tracker_http");
        assert_eq!(profile.execution_tier, "cold");
        assert_eq!(profile.data_tier, "cold");
        assert!(!profile.is_hot_compat);
    }

    #[test]
    fn stream_native_ignores_manual_override() {
        let policy = external_policy(Some(false), false);
        let profile = build_market_profile(
            Some(&policy),
            true,
            &HashSet::new(),
            &HashSet::new(),
            "mint",
        );

        assert!(profile.is_stream_native());
        assert_eq!(profile.execution_provider, "stream_fun");
        assert_eq!(profile.read_provider, "internal");
    }

    #[test]
    fn owned_read_allowlist_does_not_internalize_external_reads() {
        let policy = external_policy(None, false);
        let mut owned = HashSet::new();
        owned.insert("mint".to_string());

        let profile = build_market_profile(Some(&policy), false, &HashSet::new(), &owned, "mint");

        assert_eq!(profile.read_provider, "fallback");
        assert_eq!(profile.read_tier, "cold");
    }

    #[test]
    fn owned_read_allowlist_without_policy_keeps_external_reads_tracker_backed() {
        let mut owned = HashSet::new();
        owned.insert("mint".to_string());

        let profile = build_market_profile(None, false, &HashSet::new(), &owned, "mint");

        assert_eq!(profile.market_mode, "external_spl");
        assert_eq!(profile.execution_provider, "jupiter");
        assert_eq!(profile.data_provider, "tracker_http");
        assert_eq!(profile.read_provider, "fallback");
        assert_eq!(profile.read_tier, "cold");
    }

    #[test]
    fn external_profile_uses_primary_pair_registry_override() {
        let _guard = EnvGuard::set("TRADING_PRIMARY_PAIR_REGISTRY", "mint=pool-1");

        let profile = build_market_profile(
            Some(&external_policy(None, false)),
            false,
            &HashSet::new(),
            &HashSet::new(),
            "mint",
        );

        assert_eq!(profile.primary_pair_id.as_deref(), Some("pool-1"));
    }

    #[test]
    fn home_feed_hot_beats_manual_cold_override() {
        let policy = external_policy(Some(false), true);

        let profile = build_market_profile(
            Some(&policy),
            false,
            &HashSet::new(),
            &HashSet::new(),
            "mint",
        );

        assert_eq!(profile.data_provider, "tracker_stream");
        assert_eq!(profile.execution_tier, "hot");
        assert_eq!(profile.data_tier, "hot");
        assert!(profile.is_hot_compat);
    }

    #[test]
    fn manual_hot_override_keeps_external_reads_tracker_backed() {
        let policy = external_policy(Some(true), false);
        let mut owned = HashSet::new();
        owned.insert("mint".to_string());

        let profile = build_market_profile(Some(&policy), false, &HashSet::new(), &owned, "mint");

        assert_eq!(profile.execution_provider, "jupiter");
        assert_eq!(profile.data_provider, "tracker_stream");
        assert_eq!(profile.execution_tier, "hot");
        assert_eq!(profile.data_tier, "hot");
        assert_eq!(profile.read_provider, "fallback");
        assert_eq!(profile.read_tier, "hot");
    }

    #[test]
    fn manual_cold_override_keeps_external_reads_tracker_backed() {
        let policy = external_policy(Some(false), false);
        let mut owned = HashSet::new();
        owned.insert("mint".to_string());

        let profile = build_market_profile(Some(&policy), false, &HashSet::new(), &owned, "mint");

        assert_eq!(profile.execution_provider, "jupiter");
        assert_eq!(profile.data_provider, "tracker_http");
        assert_eq!(profile.execution_tier, "cold");
        assert_eq!(profile.data_tier, "cold");
        assert_eq!(profile.read_provider, "fallback");
        assert_eq!(profile.read_tier, "cold");
    }

    #[test]
    fn mixed_runtime_supports_stream_and_jupiter_clusters() {
        let _guard = EnvGuard::set("STREAM_FUN_USE_MAINNET", "false");
        let stream = TokenMarketProfile::stream_native();
        let external = TokenMarketProfile::external_spl(
            "tracker_http",
            "cold",
            "cold",
            "fallback",
            "cold",
            None,
        );

        assert!(profile_supported_on_current_cluster(&stream, true));
        assert!(!profile_supported_on_current_cluster(&stream, false));
        assert!(!profile_supported_on_current_cluster(&external, true));
        assert!(profile_supported_on_current_cluster(&external, false));
        assert_eq!(
            stream.execution_cluster(),
            Some(TokenExecutionCluster::Devnet)
        );
        assert_eq!(
            external.execution_cluster(),
            Some(TokenExecutionCluster::Mainnet)
        );
    }
}
