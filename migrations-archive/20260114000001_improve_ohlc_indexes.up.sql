-- ============================================================================
-- Migration: Improve OHLC query performance with covering index
-- Expected improvement: 10-20x faster queries (50-200ms to 5-20ms)
-- ============================================================================

-- Step 1: Create the new covering index
-- This index contains all columns needed by queries, eliminating heap fetches
-- Note: CONCURRENTLY removed for SQLx compatibility (runs in transaction)
-- For production, run manually with CONCURRENTLY outside transaction
CREATE INDEX IF NOT EXISTS idx_ohlc_covering
ON ohlc_candles (pair, interval_ms, bucket_ts DESC)
INCLUDE (open, high, low, close, volume, vwap, created_at, updated_at);

-- Step 2: Add index for trade queries by token and time
-- Note: Partial indexes with NOW() not possible (not immutable)
-- Using a regular index instead
CREATE INDEX IF NOT EXISTS idx_trades_token_time
ON indexed_trades (token_mint, created_at DESC);

-- Step 3: Analyze tables to update statistics
ANALYZE ohlc_candles;
ANALYZE indexed_trades;
