-- Rollback: Remove token metrics covering indexes
DROP INDEX IF EXISTS idx_trades_metrics_covering;
DROP INDEX IF EXISTS idx_trades_trending_covering;
