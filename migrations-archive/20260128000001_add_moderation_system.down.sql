-- Remove content moderation infrastructure

-- Drop triggers first
DROP TRIGGER IF EXISTS update_stream_moderation_state_updated_at ON stream_moderation_state;
DROP TRIGGER IF EXISTS update_moderation_appeals_updated_at ON moderation_appeals;
DROP TRIGGER IF EXISTS update_moderation_queue_updated_at ON moderation_queue;

-- Drop tables in reverse order of creation (respecting foreign key constraints)
DROP TABLE IF EXISTS stream_moderation_state;
DROP TABLE IF EXISTS moderation_appeals;
DROP TABLE IF EXISTS moderation_queue;
DROP TABLE IF EXISTS moderation_events;
DROP TABLE IF EXISTS moderation_strikes;

-- Drop indexes on users table
DROP INDEX IF EXISTS idx_users_is_banned;

-- Remove user ban columns
ALTER TABLE users DROP COLUMN IF EXISTS banned_until;
ALTER TABLE users DROP COLUMN IF EXISTS banned_at;
ALTER TABLE users DROP COLUMN IF EXISTS ban_reason;
ALTER TABLE users DROP COLUMN IF EXISTS is_banned;
