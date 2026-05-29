-- Create stream_leaderboards table for efficient leaderboard queries
-- This table is maintained by triggers/application logic when gifts are sent

CREATE TABLE stream_leaderboards (
    stream_id UUID NOT NULL REFERENCES streams(id) ON DELETE CASCADE,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    total_value_sol NUMERIC(20, 9) NOT NULL DEFAULT 0,
    gift_count BIGINT NOT NULL DEFAULT 0,
    last_gift_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (stream_id, user_id)
);

-- Index for efficient leaderboard queries (ordered by total_value_sol DESC, gift_count DESC)
CREATE INDEX idx_stream_leaderboards_rank ON stream_leaderboards(stream_id, total_value_sol DESC, gift_count DESC);

-- Index for user lookups
CREATE INDEX idx_stream_leaderboards_user ON stream_leaderboards(user_id, stream_id);
