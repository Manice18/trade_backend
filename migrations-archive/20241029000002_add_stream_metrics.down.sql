-- Drop streamer_metrics table
DROP TABLE IF EXISTS streamer_metrics;

-- Remove indexes from streams table
DROP INDEX IF EXISTS idx_streams_views;
DROP INDEX IF EXISTS idx_streams_category;

-- Remove metrics columns from streams table
ALTER TABLE streams 
DROP COLUMN IF EXISTS duration_seconds,
DROP COLUMN IF EXISTS peak_viewers,
DROP COLUMN IF EXISTS avg_viewers,
DROP COLUMN IF EXISTS views,
DROP COLUMN IF EXISTS category;
