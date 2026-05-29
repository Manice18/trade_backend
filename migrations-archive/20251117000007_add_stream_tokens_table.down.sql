-- Rollback: Drop stream_tokens table and associated indexes

DROP INDEX IF EXISTS idx_stream_tokens_tokenmint;
DROP INDEX IF EXISTS idx_stream_tokens_category;
DROP TABLE IF EXISTS stream_tokens;
