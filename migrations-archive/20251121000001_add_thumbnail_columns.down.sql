-- Remove thumbnail columns and index from streams table
DROP INDEX IF EXISTS idx_streams_thumbnail_generated;

ALTER TABLE streams
DROP COLUMN IF EXISTS thumbnail_url,
DROP COLUMN IF EXISTS thumbnail_generated_at;
