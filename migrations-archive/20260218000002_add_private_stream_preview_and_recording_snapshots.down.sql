DROP INDEX IF EXISTS idx_stream_recordings_user_visibility_created;

ALTER TABLE stream_recordings
DROP CONSTRAINT IF EXISTS stream_recordings_preview_seconds_snapshot_check;
ALTER TABLE stream_recordings
DROP CONSTRAINT IF EXISTS stream_recordings_private_unlock_price_snapshot_check;
ALTER TABLE stream_recordings
DROP CONSTRAINT IF EXISTS stream_recordings_recording_kind_check;
ALTER TABLE stream_recordings
DROP CONSTRAINT IF EXISTS stream_recordings_unlock_currency_snapshot_check;
ALTER TABLE stream_recordings
DROP CONSTRAINT IF EXISTS stream_recordings_visibility_snapshot_check;

ALTER TABLE stream_recordings
DROP COLUMN IF EXISTS preview_seconds_snapshot,
DROP COLUMN IF EXISTS recording_kind,
DROP COLUMN IF EXISTS unlock_currency_snapshot,
DROP COLUMN IF EXISTS unlock_price_snapshot,
DROP COLUMN IF EXISTS visibility_snapshot;

DROP INDEX IF EXISTS idx_streams_live_visibility_preview_created;

ALTER TABLE streams
DROP CONSTRAINT IF EXISTS streams_preview_status_check;
ALTER TABLE streams
DROP CONSTRAINT IF EXISTS streams_preview_seconds_check;

ALTER TABLE streams
DROP COLUMN IF EXISTS preview_generated_at,
DROP COLUMN IF EXISTS preview_s3_key,
DROP COLUMN IF EXISTS preview_status,
DROP COLUMN IF EXISTS preview_seconds;
