-- Remove channel_arn column
DROP INDEX IF EXISTS idx_recordings_channel_arn;
ALTER TABLE stream_recordings DROP COLUMN IF EXISTS channel_arn;
