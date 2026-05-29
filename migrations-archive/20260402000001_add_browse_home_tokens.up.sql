ALTER TABLE token_policy
    ADD COLUMN home_feed_hot BOOLEAN NOT NULL DEFAULT FALSE;

CREATE INDEX idx_token_policy_home_feed_hot
    ON token_policy(home_feed_hot, updated_at DESC);

CREATE TABLE browse_home_tokens (
    token_mint VARCHAR(44) PRIMARY KEY,
    display_name TEXT NOT NULL CHECK (char_length(btrim(display_name)) > 0),
    position BIGINT NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_by UUID REFERENCES users(id) ON DELETE SET NULL,
    updated_by UUID REFERENCES users(id) ON DELETE SET NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_browse_home_tokens_active_position
    ON browse_home_tokens(is_active, position ASC, updated_at DESC);
