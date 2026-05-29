CREATE TABLE stream_recordings (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    stream_id UUID NOT NULL REFERENCES streams(id) ON DELETE CASCADE,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    s3_bucket VARCHAR(255) NOT NULL,
    s3_key VARCHAR(512) NOT NULL,
    recording_url TEXT,
    ivs_recording_id VARCHAR(255),
    status VARCHAR(50) NOT NULL DEFAULT 'processing',
    file_size_bytes BIGINT DEFAULT 0,
    recorded_at TIMESTAMP NOT NULL,
    expires_at TIMESTAMP,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_recordings_user_latest ON stream_recordings(user_id, recorded_at DESC);
CREATE INDEX idx_recordings_stream ON stream_recordings(stream_id);
CREATE INDEX idx_recordings_status ON stream_recordings(status);
CREATE INDEX idx_recordings_expires ON stream_recordings(expires_at) WHERE status = 'available';

COMMENT ON TABLE stream_recordings IS 'Stores metadata for recorded streams saved to S3';
COMMENT ON COLUMN stream_recordings.status IS 'Status: processing, available, failed, deleted';
COMMENT ON COLUMN stream_recordings.file_size_bytes IS 'Total size of recording in bytes (25GB limit)';
COMMENT ON COLUMN stream_recordings.expires_at IS 'When this recording should be cleaned up';
