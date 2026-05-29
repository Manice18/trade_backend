DROP INDEX IF EXISTS idx_token_policy_manual_hot_override;

ALTER TABLE token_policy
    DROP COLUMN IF EXISTS manual_override_updated_at,
    DROP COLUMN IF EXISTS manual_hot_override;
