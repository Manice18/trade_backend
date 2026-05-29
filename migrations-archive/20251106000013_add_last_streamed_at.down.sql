-- Remove index
DROP INDEX IF EXISTS idx_user_channels_last_streamed;

-- Remove last_streamed_at column from user_channels table
ALTER TABLE user_channels
DROP COLUMN IF EXISTS last_streamed_at;
