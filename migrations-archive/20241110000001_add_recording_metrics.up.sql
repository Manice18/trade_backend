-- Add recording_metrics table for tracking recording lifecycle health
CREATE TABLE recording_metrics (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    recording_id UUID NOT NULL REFERENCES stream_recordings(id) ON DELETE CASCADE,
    check_count INT NOT NULL DEFAULT 0,
    first_checked_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    became_available_at TIMESTAMPTZ,
    failed_at TIMESTAMPTZ,
    time_to_availability_seconds INT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT unique_recording_id UNIQUE (recording_id)
);

-- Add index for querying by recording_id
CREATE INDEX idx_recording_metrics_recording_id ON recording_metrics(recording_id);

-- Add index for finding recordings that became available (for health reports)
CREATE INDEX idx_recording_metrics_became_available ON recording_metrics(became_available_at) WHERE became_available_at IS NOT NULL;

-- Add index for finding failed recordings
CREATE INDEX idx_recording_metrics_failed ON recording_metrics(failed_at) WHERE failed_at IS NOT NULL;

-- Add index for health report queries (by created_at for time-based filtering)
CREATE INDEX idx_recording_metrics_created_at ON recording_metrics(created_at);

-- Add comment for documentation
COMMENT ON TABLE recording_metrics IS 'Tracks recording lifecycle metrics for monitoring and health reports';
COMMENT ON COLUMN recording_metrics.check_count IS 'Number of times S3 was checked for this recording';
COMMENT ON COLUMN recording_metrics.first_checked_at IS 'First time the recording status was checked';
COMMENT ON COLUMN recording_metrics.became_available_at IS 'When the recording became available in S3';
COMMENT ON COLUMN recording_metrics.failed_at IS 'When the recording was marked as failed';
COMMENT ON COLUMN recording_metrics.time_to_availability_seconds IS 'Time from first check to availability';
