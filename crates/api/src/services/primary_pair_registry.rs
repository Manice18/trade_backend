use std::collections::HashMap;

const PRIMARY_PAIR_REGISTRY_ENV: &str = "TRADING_PRIMARY_PAIR_REGISTRY";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PrimaryPairRegistry {
    pairs: HashMap<String, String>,
}

impl PrimaryPairRegistry {
    pub fn from_env() -> Self {
        Self::from_pairs_env(&std::env::var(PRIMARY_PAIR_REGISTRY_ENV).unwrap_or_default())
    }

    pub fn from_pairs_env(raw: &str) -> Self {
        let mut pairs = HashMap::new();

        for entry in raw
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            let mut parts = entry.splitn(2, '=');
            let token_mint = parts.next().unwrap_or_default().trim();
            let primary_pair_id = parts.next().unwrap_or_default().trim();

            if token_mint.is_empty() || primary_pair_id.is_empty() {
                continue;
            }

            pairs.insert(token_mint.to_string(), primary_pair_id.to_string());
        }

        Self { pairs }
    }

    pub fn resolve(
        &self,
        token_mint: &str,
        persisted_primary_pair_id: Option<&str>,
        owns_reads: bool,
    ) -> Option<String> {
        persisted_primary_pair_id
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToOwned::to_owned)
            .or_else(|| self.pairs.get(token_mint).cloned())
            .or_else(|| owns_reads.then(|| token_mint.to_string()))
    }

    pub fn get(&self, token_mint: &str) -> Option<&str> {
        self.pairs.get(token_mint).map(String::as_str)
    }
}

pub fn primary_pair_id_for_token(
    token_mint: &str,
    persisted_primary_pair_id: Option<&str>,
    owns_reads: bool,
) -> Option<String> {
    PrimaryPairRegistry::from_env().resolve(token_mint, persisted_primary_pair_id, owns_reads)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_registry_entries() {
        let registry = PrimaryPairRegistry::from_pairs_env("WBTC=pool-a,SOL=pool-b");

        assert_eq!(registry.get("WBTC"), Some("pool-a"));
        assert_eq!(registry.get("SOL"), Some("pool-b"));
    }

    #[test]
    fn persisted_primary_pair_beats_env() {
        let registry = PrimaryPairRegistry::from_pairs_env("WBTC=pool-a");

        assert_eq!(
            registry.resolve("WBTC", Some("persisted"), true).as_deref(),
            Some("persisted")
        );
    }

    #[test]
    fn owned_reads_fall_back_to_token_mint() {
        let registry = PrimaryPairRegistry::default();

        assert_eq!(
            registry.resolve("WBTC", None, true).as_deref(),
            Some("WBTC")
        );
        assert_eq!(registry.resolve("WBTC", None, false), None);
    }
}
