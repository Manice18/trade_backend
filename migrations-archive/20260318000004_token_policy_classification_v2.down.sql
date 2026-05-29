DROP INDEX IF EXISTS idx_token_policy_execution_routing;
DROP INDEX IF EXISTS idx_token_policy_data_routing;
DROP INDEX IF EXISTS idx_token_policy_market_mode;

ALTER TABLE token_policy
    DROP COLUMN IF EXISTS data_tier,
    DROP COLUMN IF EXISTS execution_tier,
    DROP COLUMN IF EXISTS data_provider,
    DROP COLUMN IF EXISTS execution_provider,
    DROP COLUMN IF EXISTS launchpad_source,
    DROP COLUMN IF EXISTS market_mode;
