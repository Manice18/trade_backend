ALTER TABLE token_policy
    ADD COLUMN read_provider VARCHAR(32) NOT NULL DEFAULT 'fallback'
        CHECK (read_provider IN ('internal', 'fallback')),
    ADD COLUMN read_tier VARCHAR(16) NOT NULL DEFAULT 'cold'
        CHECK (read_tier IN ('hot', 'cold')),
    ADD COLUMN primary_pair_id VARCHAR(128);

UPDATE token_policy
SET read_provider = CASE
        WHEN market_mode = 'stream_native' THEN 'internal'
        ELSE 'fallback'
    END,
    read_tier = CASE
        WHEN market_mode = 'stream_native' THEN 'hot'
        ELSE 'cold'
    END,
    primary_pair_id = mint;

CREATE INDEX idx_token_policy_read_path
    ON token_policy(read_provider, read_tier, updated_at DESC);
