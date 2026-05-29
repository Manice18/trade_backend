ALTER TABLE users
    ADD COLUMN has_streamed_before BOOLEAN NOT NULL DEFAULT FALSE;

CREATE TABLE user_channels (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    channel_arn VARCHAR(255) NOT NULL,
    stream_key VARCHAR(255) NOT NULL,
    playback_url VARCHAR(500) NOT NULL,
    ingest_endpoint VARCHAR(255),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_used_at TIMESTAMPTZ
);

CREATE UNIQUE INDEX idx_user_channels_user ON user_channels(user_id);

CREATE TRIGGER update_user_channels_updated_at
    BEFORE UPDATE ON user_channels
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
