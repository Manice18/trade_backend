-- Add content moderation infrastructure

-- User ban fields on users table
ALTER TABLE users ADD COLUMN IF NOT EXISTS is_banned BOOLEAN DEFAULT FALSE;
ALTER TABLE users ADD COLUMN IF NOT EXISTS ban_reason TEXT;
ALTER TABLE users ADD COLUMN IF NOT EXISTS banned_at TIMESTAMPTZ;
ALTER TABLE users ADD COLUMN IF NOT EXISTS banned_until TIMESTAMPTZ;

-- Partial index for efficiently finding banned users
CREATE INDEX IF NOT EXISTS idx_users_is_banned ON users(is_banned) WHERE is_banned = TRUE;

-- Moderation strikes table
-- Strikes accumulate and can lead to bans
-- expires_at enables 30-day decay (strikes older than 30 days don't count toward thresholds)
CREATE TABLE IF NOT EXISTS moderation_strikes (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    stream_id UUID REFERENCES streams(id) ON DELETE SET NULL,
    severity VARCHAR(20) NOT NULL CHECK (severity IN ('warning', 'standard', 'severe', 'critical')),
    reason TEXT NOT NULL,
    detection_labels JSONB,
    evidence_s3_key TEXT,
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_moderation_strikes_user_id ON moderation_strikes(user_id);
-- Index for querying active (non-expired) strikes by user
-- Note: Cannot use NOW() in partial index predicate as it's not immutable
-- The query planner will use this index efficiently for expires_at comparisons
CREATE INDEX idx_moderation_strikes_user_active ON moderation_strikes(user_id, expires_at);
CREATE INDEX idx_moderation_strikes_stream_id ON moderation_strikes(stream_id)
    WHERE stream_id IS NOT NULL;

-- Moderation events table (audit log)
-- Records all moderation actions for compliance and debugging
CREATE TABLE IF NOT EXISTS moderation_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    stream_id UUID REFERENCES streams(id) ON DELETE SET NULL,
    event_type VARCHAR(50) NOT NULL,
    action_taken VARCHAR(50) NOT NULL,
    detection_tier VARCHAR(20),
    detection_labels JSONB,
    confidence_score REAL,
    evidence_s3_key TEXT,
    metadata JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_moderation_events_user_id ON moderation_events(user_id);
CREATE INDEX idx_moderation_events_stream_id ON moderation_events(stream_id)
    WHERE stream_id IS NOT NULL;
CREATE INDEX idx_moderation_events_created_at ON moderation_events(created_at);
CREATE INDEX idx_moderation_events_event_type ON moderation_events(event_type);

-- Moderation queue table (human review)
-- Items flagged for manual review by moderators
CREATE TABLE IF NOT EXISTS moderation_queue (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    stream_id UUID REFERENCES streams(id) ON DELETE SET NULL,
    queue_type VARCHAR(30) NOT NULL CHECK (queue_type IN ('auto_flagged', 'user_reported', 'appeal')),
    status VARCHAR(20) NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'in_review', 'resolved', 'escalated')),
    priority INTEGER NOT NULL DEFAULT 0,
    detection_labels JSONB,
    evidence_s3_key TEXT,
    reviewer_id UUID REFERENCES users(id) ON DELETE SET NULL,
    resolution TEXT,
    resolved_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_moderation_queue_status ON moderation_queue(status) WHERE status != 'resolved';
CREATE INDEX idx_moderation_queue_priority ON moderation_queue(priority DESC, created_at ASC)
    WHERE status = 'pending';
CREATE INDEX idx_moderation_queue_user_id ON moderation_queue(user_id);
CREATE INDEX idx_moderation_queue_reviewer ON moderation_queue(reviewer_id)
    WHERE reviewer_id IS NOT NULL;

-- Moderation appeals table
-- User appeals against moderation actions
CREATE TABLE IF NOT EXISTS moderation_appeals (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    strike_id UUID REFERENCES moderation_strikes(id) ON DELETE SET NULL,
    appeal_text TEXT NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'in_review', 'approved', 'denied')),
    reviewer_id UUID REFERENCES users(id) ON DELETE SET NULL,
    reviewer_notes TEXT,
    resolved_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_moderation_appeals_user_id ON moderation_appeals(user_id);
CREATE INDEX idx_moderation_appeals_status ON moderation_appeals(status) WHERE status IN ('pending', 'in_review');
CREATE INDEX idx_moderation_appeals_strike_id ON moderation_appeals(strike_id)
    WHERE strike_id IS NOT NULL;

-- Stream moderation state table
-- Tracks per-stream sampling mode and detection history
CREATE TABLE IF NOT EXISTS stream_moderation_state (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    stream_id UUID NOT NULL REFERENCES streams(id) ON DELETE CASCADE,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    channel_arn TEXT,
    sampling_mode VARCHAR(20) NOT NULL DEFAULT 'baseline' CHECK (sampling_mode IN ('baseline', 'suspicious', 'burst', 'paused')),
    burst_samples_taken INTEGER NOT NULL DEFAULT 0,
    last_sample_at TIMESTAMPTZ,
    last_detection_at TIMESTAMPTZ,
    detection_count INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(stream_id)
);

CREATE INDEX idx_stream_moderation_state_user_id ON stream_moderation_state(user_id);
CREATE INDEX idx_stream_moderation_state_sampling_mode ON stream_moderation_state(sampling_mode);

-- Apply updated_at trigger to new tables
CREATE TRIGGER update_moderation_queue_updated_at BEFORE UPDATE ON moderation_queue
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_moderation_appeals_updated_at BEFORE UPDATE ON moderation_appeals
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_stream_moderation_state_updated_at BEFORE UPDATE ON stream_moderation_state
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
