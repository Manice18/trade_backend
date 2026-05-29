ALTER TABLE streams
ADD COLUMN IF NOT EXISTS preview_seconds SMALLINT NOT NULL DEFAULT 30,
ADD COLUMN IF NOT EXISTS preview_status VARCHAR(20) NOT NULL DEFAULT 'none',
ADD COLUMN IF NOT EXISTS preview_s3_key VARCHAR(512),
ADD COLUMN IF NOT EXISTS preview_generated_at TIMESTAMPTZ;

ALTER TABLE streams
DROP CONSTRAINT IF EXISTS streams_preview_seconds_check;
ALTER TABLE streams
ADD CONSTRAINT streams_preview_seconds_check
CHECK (preview_seconds BETWEEN 1 AND 60);

ALTER TABLE streams
DROP CONSTRAINT IF EXISTS streams_preview_status_check;
ALTER TABLE streams
ADD CONSTRAINT streams_preview_status_check
CHECK (preview_status IN ('none', 'processing', 'available', 'failed'));

CREATE INDEX IF NOT EXISTS idx_streams_live_visibility_preview_created
ON streams(is_live, visibility, preview_status, created_at DESC);

ALTER TABLE stream_recordings
ADD COLUMN IF NOT EXISTS visibility_snapshot VARCHAR(20) NOT NULL DEFAULT 'public',
ADD COLUMN IF NOT EXISTS unlock_price_snapshot NUMERIC(20, 9),
ADD COLUMN IF NOT EXISTS unlock_currency_snapshot VARCHAR(10) NOT NULL DEFAULT 'SOL',
ADD COLUMN IF NOT EXISTS recording_kind VARCHAR(20) NOT NULL DEFAULT 'full',
ADD COLUMN IF NOT EXISTS preview_seconds_snapshot SMALLINT;

ALTER TABLE stream_recordings
DROP CONSTRAINT IF EXISTS stream_recordings_visibility_snapshot_check;
ALTER TABLE stream_recordings
ADD CONSTRAINT stream_recordings_visibility_snapshot_check
CHECK (visibility_snapshot IN ('public', 'private'));

ALTER TABLE stream_recordings
DROP CONSTRAINT IF EXISTS stream_recordings_unlock_currency_snapshot_check;
ALTER TABLE stream_recordings
ADD CONSTRAINT stream_recordings_unlock_currency_snapshot_check
CHECK (unlock_currency_snapshot = 'SOL');

ALTER TABLE stream_recordings
DROP CONSTRAINT IF EXISTS stream_recordings_recording_kind_check;
ALTER TABLE stream_recordings
ADD CONSTRAINT stream_recordings_recording_kind_check
CHECK (recording_kind IN ('full', 'preview_segment'));

ALTER TABLE stream_recordings
DROP CONSTRAINT IF EXISTS stream_recordings_private_unlock_price_snapshot_check;
ALTER TABLE stream_recordings
ADD CONSTRAINT stream_recordings_private_unlock_price_snapshot_check
CHECK (
    (visibility_snapshot = 'public')
    OR (unlock_price_snapshot IS NOT NULL AND unlock_price_snapshot > 0)
);

ALTER TABLE stream_recordings
DROP CONSTRAINT IF EXISTS stream_recordings_preview_seconds_snapshot_check;
ALTER TABLE stream_recordings
ADD CONSTRAINT stream_recordings_preview_seconds_snapshot_check
CHECK (
    preview_seconds_snapshot IS NULL
    OR (preview_seconds_snapshot BETWEEN 1 AND 60)
);

CREATE INDEX IF NOT EXISTS idx_stream_recordings_user_visibility_created
ON stream_recordings(user_id, visibility_snapshot, created_at DESC);
