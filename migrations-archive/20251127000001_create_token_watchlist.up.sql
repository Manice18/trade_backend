-- Token watchlist table for user-saved tokens
CREATE TABLE token_watchlist (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    token_mint VARCHAR(44) NOT NULL,
    added_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(user_id, token_mint)
);

-- Index for efficient user-specific queries with pagination
CREATE INDEX idx_token_watchlist_user_added
    ON token_watchlist(user_id, added_at DESC, id);

-- Index for token mint lookups
CREATE INDEX idx_token_watchlist_token_mint
    ON token_watchlist(token_mint);

COMMENT ON TABLE token_watchlist IS
    'Stores user watchlists for tokens they want to track';

COMMENT ON INDEX idx_token_watchlist_user_added IS
    'Supports cursor-based pagination for user watchlist queries ordered by added_at';
