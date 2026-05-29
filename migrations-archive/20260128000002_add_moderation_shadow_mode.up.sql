-- Add shadow mode and analyzer tracking columns to moderation_events

ALTER TABLE moderation_events ADD COLUMN IF NOT EXISTS is_shadow_mode BOOLEAN DEFAULT FALSE;
ALTER TABLE moderation_events ADD COLUMN IF NOT EXISTS highest_confidence REAL;
ALTER TABLE moderation_events ADD COLUMN IF NOT EXISTS analyzer_name TEXT;

-- Index for querying shadow mode events (useful for tuning thresholds)
CREATE INDEX IF NOT EXISTS idx_moderation_events_shadow ON moderation_events(is_shadow_mode, created_at);

-- Add notes column to moderation_queue for reviewer feedback
ALTER TABLE moderation_queue ADD COLUMN IF NOT EXISTS notes TEXT;
