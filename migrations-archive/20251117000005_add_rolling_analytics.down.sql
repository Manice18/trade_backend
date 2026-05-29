-- Remove per-stream follower tracking columns from streams table
ALTER TABLE streams
DROP COLUMN IF EXISTS follower_count_at_start,
DROP COLUMN IF EXISTS follower_count_at_end,
DROP COLUMN IF EXISTS followers_gained;

-- Remove follower growth tracking columns from streamer_metrics
ALTER TABLE streamer_metrics
DROP COLUMN IF EXISTS total_followers_gained;

-- Remove rolling analytics from streamer_metrics table
ALTER TABLE streamer_metrics
DROP COLUMN IF EXISTS avg_viewers_last_10_streams;

-- Drop the index
DROP INDEX IF EXISTS idx_streams_user_ended_at;
