-- Add total_supply column to indexed_tokens and performance index for holders query
-- Token Holders API endpoint support

-- Add total_supply column (match amount_token precision: NUMERIC(20,9))
-- Default 1B for Solana SPL tokens standard supply
ALTER TABLE indexed_tokens
ADD COLUMN IF NOT EXISTS total_supply NUMERIC(20, 9) NOT NULL DEFAULT 1000000000.000000000;

-- Comment for documentation
COMMENT ON COLUMN indexed_tokens.total_supply IS 'Total supply of the token (default 1B for standard Solana SPL tokens)';

-- Performance index for holders query (token_mint, user_address grouping)
-- This significantly improves the performance of get_token_holders query
-- Note: Using regular CREATE INDEX (not CONCURRENTLY) since SQLx runs migrations in transactions
CREATE INDEX IF NOT EXISTS idx_indexed_trades_token_user
ON indexed_trades(token_mint, user_address);
