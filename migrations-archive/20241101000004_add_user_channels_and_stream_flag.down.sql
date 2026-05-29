DROP TRIGGER IF EXISTS update_user_channels_updated_at ON user_channels;

DROP TABLE IF EXISTS user_channels;

ALTER TABLE users
    DROP COLUMN IF EXISTS has_streamed_before;
