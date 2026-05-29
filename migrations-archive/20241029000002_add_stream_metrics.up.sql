-- Add category and metrics columns to streams table
ALTER TABLE streams 
ADD COLUMN category VARCHAR(50),
ADD COLUMN views INT DEFAULT 0,
ADD COLUMN avg_viewers DECIMAL(10,2) DEFAULT 0,
ADD COLUMN peak_viewers INT DEFAULT 0,
ADD COLUMN duration_seconds INT;

-- Add indexes for category and views
CREATE INDEX idx_streams_category ON streams(category);
CREATE INDEX idx_streams_views ON streams(views DESC);

-- Create streamer_metrics table for aggregate user metrics
CREATE TABLE streamer_metrics (
    user_id UUID PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    total_streams INT DEFAULT 0,
    total_watch_time_seconds BIGINT DEFAULT 0,
    total_views BIGINT DEFAULT 0,
    avg_stream_duration_seconds INT DEFAULT 0,
    updated_at TIMESTAMP DEFAULT NOW()
);

-- Add index for faster lookups
CREATE INDEX idx_streamer_metrics_user ON streamer_metrics(user_id);
