-- Add last_streamed_at column to user_channels table
ALTER TABLE user_channels
ADD COLUMN last_streamed_at TIMESTAMPTZ;

-- Backfill existing records with last_used_at or created_at
UPDATE user_channels
SET last_streamed_at = COALESCE(last_used_at, created_at);

-- Add index for efficient cleanup queries
CREATE INDEX idx_user_channels_last_streamed
ON user_channels(last_streamed_at)
WHERE last_streamed_at IS NOT NULL;
