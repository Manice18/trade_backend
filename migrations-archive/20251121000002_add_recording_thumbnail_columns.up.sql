-- Add thumbnail support for stream recordings
-- AWS IVS automatically generates thumbnails at {recording_prefix}/media/thumbnails/thumb0.jpg
-- This migration adds columns to track those thumbnail URLs

ALTER TABLE stream_recordings
ADD COLUMN thumbnail_url TEXT,
ADD COLUMN thumbnail_s3_key VARCHAR(512);

-- Add index for querying recordings with thumbnails
CREATE INDEX idx_recordings_thumbnail_url
ON stream_recordings(thumbnail_url)
WHERE thumbnail_url IS NOT NULL;

-- Add comment for documentation
COMMENT ON COLUMN stream_recordings.thumbnail_url IS 'CloudFront/S3 URL for the recording thumbnail (thumb0.jpg from IVS)';
COMMENT ON COLUMN stream_recordings.thumbnail_s3_key IS 'S3 key for the thumbnail file (e.g., ivs/v1/.../media/thumbnails/thumb0.jpg)';
