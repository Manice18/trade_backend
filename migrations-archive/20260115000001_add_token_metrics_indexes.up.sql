-- ============================================================================
-- Migration: Add covering indexes for token metrics SQL aggregations
-- Expected improvement: 5-20x faster aggregation queries
-- These indexes support the optimized get_token_metrics() and
-- get_trending_tokens_by_volume() functions that use SQL GROUP BY
-- ============================================================================
--
-- PRODUCTION DEPLOYMENT NOTE:
-- For production databases with large tables, run these indexes MANUALLY
-- using CREATE INDEX CONCURRENTLY BEFORE deploying:
--
--   CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trades_metrics_covering
--   ON indexed_trades (token_mint, created_at DESC)
--   INCLUDE (transaction_type, current_price_in_sol, amount_sol, amount_token);
--
--   CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trades_trending_covering
--   ON indexed_trades (created_at DESC, token_mint)
--   INCLUDE (transaction_type, current_price_in_sol, amount_sol, amount_token);
--
-- CONCURRENTLY cannot be used inside a transaction (migrations run in tx),
-- so you must run them manually, then skip this migration with:
--   sqlx migrate add --skip 20260115000001_add_token_metrics_indexes
--
-- ============================================================================

-- Index for token metrics aggregations
-- Supports queries that filter by token_mint and aggregate over time windows
-- INCLUDE columns cover all fields needed for volume calculations
CREATE INDEX IF NOT EXISTS idx_trades_metrics_covering
ON indexed_trades (token_mint, created_at DESC)
INCLUDE (transaction_type, current_price_in_sol, amount_sol, amount_token);

-- Index for trending tokens aggregations
-- Supports queries that filter by created_at and group by token_mint
-- This enables efficient GROUP BY token_mint with SUM aggregations
CREATE INDEX IF NOT EXISTS idx_trades_trending_covering
ON indexed_trades (created_at DESC, token_mint)
INCLUDE (transaction_type, current_price_in_sol, amount_sol, amount_token);

-- Update statistics for query planner
ANALYZE indexed_trades;
