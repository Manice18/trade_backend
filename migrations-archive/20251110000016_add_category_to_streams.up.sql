-- Add category field to streams table for content classification
ALTER TABLE streams ADD COLUMN IF NOT EXISTS category VARCHAR(100);

-- Add index for category-based queries
CREATE INDEX IF NOT EXISTS idx_streams_category ON streams(category);

-- Add composite index for efficient stream creation queries
CREATE INDEX IF NOT EXISTS idx_streams_user_is_live_created
    ON streams(user_id, is_live, created_at);

-- Add comment for documentation
COMMENT ON COLUMN streams.category IS 'Stream category (e.g., Gaming, Just Chatting, Music)';
