-- Add composite index on follows table for improved query performance
-- This index optimizes:
-- 1. Follow status checks (WHERE follower_id = ? AND following_id = ?)
-- 2. Duplicate detection during follow operations
-- 3. Unfollow operations with compound WHERE clause

CREATE INDEX IF NOT EXISTS idx_follows_composite ON follows(follower_id, following_id);
