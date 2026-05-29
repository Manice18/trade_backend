-- Schema Improvements Migration
-- 1. Add soft deletes to users table
-- 2. Fix chat_rooms timestamp types
-- 3. Add missing updated_at triggers
-- 4. Fix decimal precision for avg_viewers
-- 5. Add Solana address format validation
-- 6. Add streams.started_at index
-- 7. Drop viewer_count_history table (data moved to Redis)

-- =============================================================================
-- 1. SOFT DELETES: Add deleted_at column to users table
-- =============================================================================
ALTER TABLE users ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ DEFAULT NULL;

-- Index for efficient queries filtering active users
CREATE INDEX IF NOT EXISTS idx_users_deleted_at ON users(deleted_at) WHERE deleted_at IS NULL;

-- =============================================================================
-- 2. TIMESTAMP CONSISTENCY: Fix chat_rooms to use TIMESTAMPTZ
-- =============================================================================
ALTER TABLE chat_rooms
  ALTER COLUMN created_at TYPE TIMESTAMPTZ USING created_at AT TIME ZONE 'UTC',
  ALTER COLUMN updated_at TYPE TIMESTAMPTZ USING updated_at AT TIME ZONE 'UTC';

-- =============================================================================
-- 3. MISSING TRIGGERS: Add updated_at triggers for tables that need them
-- =============================================================================

-- Trigger for ohlc_candles
DROP TRIGGER IF EXISTS update_ohlc_candles_updated_at ON ohlc_candles;
CREATE TRIGGER update_ohlc_candles_updated_at
  BEFORE UPDATE ON ohlc_candles
  FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Trigger for streamer_metrics
DROP TRIGGER IF EXISTS update_streamer_metrics_updated_at ON streamer_metrics;
CREATE TRIGGER update_streamer_metrics_updated_at
  BEFORE UPDATE ON streamer_metrics
  FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Trigger for recording_metrics
DROP TRIGGER IF EXISTS update_recording_metrics_updated_at ON recording_metrics;
CREATE TRIGGER update_recording_metrics_updated_at
  BEFORE UPDATE ON recording_metrics
  FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- =============================================================================
-- 4. DECIMAL PRECISION: Fix avg_viewers_last_10_streams precision
-- =============================================================================
ALTER TABLE streamer_metrics
  ALTER COLUMN avg_viewers_last_10_streams TYPE DECIMAL(12,4);

-- =============================================================================
-- 5. SOLANA ADDRESS VALIDATION: Add CHECK constraints for base58 format
-- =============================================================================

-- Validate existing data first (these will fail if invalid data exists)
-- Base58 regex: ^[1-9A-HJ-NP-Za-km-z]{32,44}$

-- indexed_tokens.token_mint
ALTER TABLE indexed_tokens
  ADD CONSTRAINT chk_token_mint_format
  CHECK (token_mint ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$');

-- indexed_trades.token_mint and user_address
ALTER TABLE indexed_trades
  ADD CONSTRAINT chk_trade_token_mint_format
  CHECK (token_mint ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$');

ALTER TABLE indexed_trades
  ADD CONSTRAINT chk_trade_user_address_format
  CHECK (user_address ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$');

-- user_metrics.user_address and token_mint
ALTER TABLE user_metrics
  ADD CONSTRAINT chk_user_metrics_address_format
  CHECK (user_address ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$');

ALTER TABLE user_metrics
  ADD CONSTRAINT chk_user_metrics_token_format
  CHECK (token_mint ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$');

-- users.wallet_address (nullable, so allow NULL)
ALTER TABLE users
  ADD CONSTRAINT chk_wallet_address_format
  CHECK (wallet_address IS NULL OR wallet_address ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$');

-- vanity_keypairs.public_key
ALTER TABLE vanity_keypairs
  ADD CONSTRAINT chk_vanity_pubkey_format
  CHECK (public_key ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$');

-- =============================================================================
-- 6. PERFORMANCE INDEX: Add index on streams.started_at
-- =============================================================================
CREATE INDEX IF NOT EXISTS idx_streams_started_at ON streams(started_at DESC)
  WHERE started_at IS NOT NULL;

-- =============================================================================
-- 7. DROP viewer_count_history TABLE (data moved to Redis)
-- =============================================================================
DROP TABLE IF EXISTS viewer_count_history;
