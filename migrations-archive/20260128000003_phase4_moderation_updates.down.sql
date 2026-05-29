-- Rollback Phase 4: Moderation system updates

-- Remove indexes
DROP INDEX IF EXISTS idx_users_strike_count;
DROP INDEX IF EXISTS idx_moderation_events_action_type;
DROP INDEX IF EXISTS idx_moderation_appeals_event_id;

-- Remove columns from moderation_appeals (order matters for dependencies)
ALTER TABLE moderation_appeals DROP COLUMN IF EXISTS review_notes;
ALTER TABLE moderation_appeals DROP COLUMN IF EXISTS reviewed_at;
ALTER TABLE moderation_appeals DROP COLUMN IF EXISTS appeal_reason;
ALTER TABLE moderation_appeals DROP COLUMN IF EXISTS moderation_event_id;

-- Remove processing_time_ms from moderation_events
ALTER TABLE moderation_events DROP COLUMN IF EXISTS processing_time_ms;

-- Remove user moderation columns
ALTER TABLE users DROP COLUMN IF EXISTS last_strike_at;
ALTER TABLE users DROP COLUMN IF EXISTS moderation_strike_count;
