-- Remove deprecated IVS columns from streams table
-- These columns have been moved to the user_channels table for better data management
-- Channels are now persistent across multiple streams, so channel data belongs in user_channels
-- not in individual stream records.

ALTER TABLE streams DROP COLUMN IF EXISTS ivs_channel_arn;
ALTER TABLE streams DROP COLUMN IF EXISTS ivs_stream_key;
ALTER TABLE streams DROP COLUMN IF EXISTS ivs_playback_url;

-- Add comment documenting the migration
COMMENT ON TABLE streams IS 'Stream sessions created by users. Channel provisioning data (ARN, stream key, playback URL) is stored in user_channels table.';
