-- Create viewer_sessions table for audit logging of playback requests
-- Tracks who requested signed playback URLs and when they expire
-- Useful for analytics, abuse prevention, and debugging

CREATE TABLE viewer_sessions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    stream_id UUID NOT NULL REFERENCES streams(id) ON DELETE CASCADE,
    user_id UUID REFERENCES users(id) ON DELETE SET NULL,
    viewer_ip VARCHAR(45),  -- IPv6 support (max 45 chars for full IPv6 address)
    signed_url_issued_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    signed_url_expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    -- Constraints
    CONSTRAINT viewer_sessions_expires_after_issued CHECK (signed_url_expires_at > signed_url_issued_at)
);

-- Indexes for efficient queries
CREATE INDEX idx_viewer_sessions_stream ON viewer_sessions(stream_id);
CREATE INDEX idx_viewer_sessions_user ON viewer_sessions(user_id) WHERE user_id IS NOT NULL;
CREATE INDEX idx_viewer_sessions_created_at ON viewer_sessions(created_at DESC);

-- Add table comment
COMMENT ON TABLE viewer_sessions IS 'Audit log of playback URL requests for streams. Tracks both authenticated and anonymous viewers.';
COMMENT ON COLUMN viewer_sessions.viewer_ip IS 'IP address of the viewer (for anonymous users). NULL for authenticated users with valid user_id.';
COMMENT ON COLUMN viewer_sessions.signed_url_expires_at IS 'When the signed playback URL expires (typically 10 minutes after issuance).';
