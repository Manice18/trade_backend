-- Add channel_arn to stream_recordings to support AWS IVS recording path resolution
ALTER TABLE stream_recordings ADD COLUMN channel_arn VARCHAR(255);

-- Index for faster lookups when searching for recordings by channel
CREATE INDEX idx_recordings_channel_arn ON stream_recordings(channel_arn) WHERE channel_arn IS NOT NULL;

COMMENT ON COLUMN stream_recordings.channel_arn IS 'AWS IVS channel ARN - used to locate recordings in S3 (IVS path: ivs/v1/{account}/{channel_id}/...)';
