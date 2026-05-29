-- Persist per-stream total watch time for completed streams
-- This is derived from IVS viewer count samples (viewer_count * sample_interval_seconds).

ALTER TABLE streams
ADD COLUMN IF NOT EXISTS total_watch_time_seconds BIGINT NOT NULL DEFAULT 0;

COMMENT ON COLUMN streams.total_watch_time_seconds IS
    'Total accumulated watch time for this stream (viewer-seconds estimated from IVS viewer count samples).';

