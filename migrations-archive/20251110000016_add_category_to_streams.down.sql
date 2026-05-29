-- Rollback category field addition

-- Drop indexes first
DROP INDEX IF EXISTS idx_streams_user_is_live_created;
DROP INDEX IF EXISTS idx_streams_category;

-- Drop category column
ALTER TABLE streams DROP COLUMN IF EXISTS category;
