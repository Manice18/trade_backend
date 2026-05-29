-- Rollback Schema Improvements Migration

-- =============================================================================
-- 7. RECREATE viewer_count_history TABLE
-- =============================================================================
CREATE TABLE IF NOT EXISTS viewer_count_history (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    stream_id UUID NOT NULL REFERENCES streams(id) ON DELETE CASCADE,
    viewer_count INTEGER NOT NULL CHECK (viewer_count >= 0),
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source VARCHAR(50) DEFAULT 'ivs' CHECK (source IN ('ivs', 'websocket', 'estimated'))
);

CREATE INDEX IF NOT EXISTS idx_viewer_count_history_stream ON viewer_count_history(stream_id, recorded_at DESC);
CREATE INDEX IF NOT EXISTS idx_viewer_count_history_recorded_at ON viewer_count_history(recorded_at);

-- =============================================================================
-- 6. DROP streams.started_at index
-- =============================================================================
DROP INDEX IF EXISTS idx_streams_started_at;

-- =============================================================================
-- 5. REMOVE Solana address validation constraints
-- =============================================================================
ALTER TABLE vanity_keypairs DROP CONSTRAINT IF EXISTS chk_vanity_pubkey_format;
ALTER TABLE users DROP CONSTRAINT IF EXISTS chk_wallet_address_format;
ALTER TABLE user_metrics DROP CONSTRAINT IF EXISTS chk_user_metrics_token_format;
ALTER TABLE user_metrics DROP CONSTRAINT IF EXISTS chk_user_metrics_address_format;
ALTER TABLE indexed_trades DROP CONSTRAINT IF EXISTS chk_trade_user_address_format;
ALTER TABLE indexed_trades DROP CONSTRAINT IF EXISTS chk_trade_token_mint_format;
ALTER TABLE indexed_tokens DROP CONSTRAINT IF EXISTS chk_token_mint_format;

-- =============================================================================
-- 4. REVERT decimal precision for avg_viewers_last_10_streams
-- =============================================================================
ALTER TABLE streamer_metrics
  ALTER COLUMN avg_viewers_last_10_streams TYPE DECIMAL(10,2);

-- =============================================================================
-- 3. DROP updated_at triggers
-- =============================================================================
DROP TRIGGER IF EXISTS update_recording_metrics_updated_at ON recording_metrics;
DROP TRIGGER IF EXISTS update_streamer_metrics_updated_at ON streamer_metrics;
DROP TRIGGER IF EXISTS update_ohlc_candles_updated_at ON ohlc_candles;

-- =============================================================================
-- 2. REVERT chat_rooms timestamp types (cannot easily revert TIMESTAMPTZ to TIMESTAMP)
-- Note: This is a lossy operation - timezone info will be lost
-- =============================================================================
ALTER TABLE chat_rooms
  ALTER COLUMN created_at TYPE TIMESTAMP USING created_at AT TIME ZONE 'UTC',
  ALTER COLUMN updated_at TYPE TIMESTAMP USING updated_at AT TIME ZONE 'UTC';

-- =============================================================================
-- 1. REMOVE soft deletes from users table
-- =============================================================================
DROP INDEX IF EXISTS idx_users_deleted_at;
ALTER TABLE users DROP COLUMN IF EXISTS deleted_at;
