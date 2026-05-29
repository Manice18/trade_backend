-- Optimize token activity endpoint query path.
-- 1) Align keyset pagination sort with a composite index.
-- 2) Speed up wallet join against active users with a functional index.

CREATE INDEX IF NOT EXISTS idx_indexed_trades_token_created_id
ON indexed_trades (token_mint, created_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_users_wallet_address_lower_active
ON users (LOWER(wallet_address))
WHERE deleted_at IS NULL;

ANALYZE indexed_trades;
ANALYZE users;
