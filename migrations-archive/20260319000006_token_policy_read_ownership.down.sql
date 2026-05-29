DROP INDEX IF EXISTS idx_token_policy_read_path;

ALTER TABLE token_policy
    DROP COLUMN IF EXISTS primary_pair_id,
    DROP COLUMN IF EXISTS read_tier,
    DROP COLUMN IF EXISTS read_provider;
