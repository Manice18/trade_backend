-- Create viewer_count_history table for tracking viewer count snapshots
-- This enables calculation of peak viewers and average viewers for stream sessions

CREATE TABLE IF NOT EXISTS viewer_count_history (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    stream_id UUID NOT NULL REFERENCES streams(id) ON DELETE CASCADE,
    viewer_count INTEGER NOT NULL CHECK (viewer_count >= 0),
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source VARCHAR(50) DEFAULT 'ivs' CHECK (source IN ('ivs', 'websocket', 'estimated'))
);

-- Index for efficient stream-based queries (most recent first)
CREATE INDEX idx_viewer_count_history_stream ON viewer_count_history(stream_id, recorded_at DESC);

-- Index for cleanup queries (finding old data)
CREATE INDEX idx_viewer_count_history_recorded_at ON viewer_count_history(recorded_at);

-- Comment for documentation
COMMENT ON TABLE viewer_count_history IS 'Historical viewer count snapshots for calculating peak/avg viewers and analytics';
COMMENT ON COLUMN viewer_count_history.source IS 'Source of viewer count: ivs (AWS IVS API), websocket (client connections), estimated (fallback)';
COMMENT ON COLUMN viewer_count_history.recorded_at IS 'Timestamp when this snapshot was taken (usually every 30 seconds during sync job)';
