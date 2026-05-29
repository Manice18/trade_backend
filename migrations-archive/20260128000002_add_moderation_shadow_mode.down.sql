-- Remove shadow mode and analyzer tracking columns from moderation_events

DROP INDEX IF EXISTS idx_moderation_events_shadow;

ALTER TABLE moderation_events DROP COLUMN IF EXISTS is_shadow_mode;
ALTER TABLE moderation_events DROP COLUMN IF EXISTS highest_confidence;
ALTER TABLE moderation_events DROP COLUMN IF EXISTS analyzer_name;

ALTER TABLE moderation_queue DROP COLUMN IF EXISTS notes;
