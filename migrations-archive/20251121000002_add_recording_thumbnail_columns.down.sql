-- Rollback: Remove thumbnail columns from stream_recordings

DROP INDEX IF EXISTS idx_recordings_thumbnail_url;

ALTER TABLE stream_recordings
DROP COLUMN IF EXISTS thumbnail_url,
DROP COLUMN IF EXISTS thumbnail_s3_key;
