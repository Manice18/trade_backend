ALTER TABLE token_policy
    ADD COLUMN manual_hot_override BOOLEAN,
    ADD COLUMN manual_override_updated_at TIMESTAMPTZ;

CREATE INDEX idx_token_policy_manual_hot_override
    ON token_policy(manual_hot_override, updated_at DESC);
