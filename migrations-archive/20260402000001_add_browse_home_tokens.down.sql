DROP INDEX IF EXISTS idx_browse_home_tokens_active_position;
DROP TABLE IF EXISTS browse_home_tokens;

DROP INDEX IF EXISTS idx_token_policy_home_feed_hot;

ALTER TABLE token_policy
    DROP COLUMN IF EXISTS home_feed_hot;
