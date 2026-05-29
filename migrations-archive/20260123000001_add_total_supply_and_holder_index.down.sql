-- Rollback: Remove total_supply column and holder index

-- Drop the performance index
DROP INDEX IF EXISTS idx_indexed_trades_token_user;

-- Remove total_supply column
ALTER TABLE indexed_tokens
DROP COLUMN IF EXISTS total_supply;
