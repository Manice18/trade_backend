-- Add rolling analytics to streamer_metrics table
ALTER TABLE streamer_metrics
ADD COLUMN avg_viewers_last_10_streams DECIMAL(10,2) DEFAULT 0;

-- Add follower growth tracking columns to streamer_metrics
ALTER TABLE streamer_metrics
ADD COLUMN total_followers_gained BIGINT DEFAULT 0;

-- Add per-stream follower tracking columns to streams table
ALTER TABLE streams
ADD COLUMN follower_count_at_start INT,
ADD COLUMN follower_count_at_end INT,
ADD COLUMN followers_gained INT DEFAULT 0;

-- Add index for efficient queries of last N streams
CREATE INDEX idx_streams_user_ended_at ON streams(user_id, ended_at DESC NULLS LAST);

-- Add comment for documentation
COMMENT ON COLUMN streamer_metrics.avg_viewers_last_10_streams IS 'Rolling average of avg_viewers from the last 10 completed streams';
COMMENT ON COLUMN streamer_metrics.total_followers_gained IS 'Cumulative count of followers gained across all streams';
COMMENT ON COLUMN streams.follower_count_at_start IS 'Number of followers when stream started';
COMMENT ON COLUMN streams.follower_count_at_end IS 'Number of followers when stream ended';
COMMENT ON COLUMN streams.followers_gained IS 'New followers gained during this stream';
