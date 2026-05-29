DROP INDEX IF EXISTS idx_trade_idempotency_expires_at;
DROP INDEX IF EXISTS idx_trade_idempotency_signature;
DROP INDEX IF EXISTS idx_trade_idempotency_user_key;
DROP TABLE IF EXISTS trade_idempotency;
