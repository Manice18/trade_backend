-- Drop initial schema (rollback migration)

DROP TRIGGER IF EXISTS update_streams_updated_at ON streams;
DROP TRIGGER IF EXISTS update_users_updated_at ON users;
DROP FUNCTION IF EXISTS update_updated_at_column();

DROP INDEX IF EXISTS idx_trades_created_at;
DROP INDEX IF EXISTS idx_trades_token;
DROP INDEX IF EXISTS idx_trades_user;
DROP INDEX IF EXISTS idx_tokens_mint;
DROP INDEX IF EXISTS idx_tokens_streamer;
DROP INDEX IF EXISTS idx_follows_following;
DROP INDEX IF EXISTS idx_follows_follower;
DROP INDEX IF EXISTS idx_streams_is_live;
DROP INDEX IF EXISTS idx_streams_user_live;

DROP TABLE IF EXISTS trades;
DROP TABLE IF EXISTS tokens;
DROP TABLE IF EXISTS follows;
DROP TABLE IF EXISTS streams;
DROP TABLE IF EXISTS users;