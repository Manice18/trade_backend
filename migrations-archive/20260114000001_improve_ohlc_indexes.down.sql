-- Rollback: Remove new indexes (keep original behavior)
DROP INDEX IF EXISTS idx_ohlc_covering;
DROP INDEX IF EXISTS idx_trades_token_time;
