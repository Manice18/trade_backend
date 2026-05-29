-- Phase 4: Moderation system updates for admin dashboard and appeals

-- Add missing user moderation columns
ALTER TABLE users ADD COLUMN IF NOT EXISTS moderation_strike_count INTEGER DEFAULT 0;
ALTER TABLE users ADD COLUMN IF NOT EXISTS last_strike_at TIMESTAMPTZ;

-- Add processing time tracking to moderation_events
ALTER TABLE moderation_events ADD COLUMN IF NOT EXISTS processing_time_ms INTEGER;

-- Update moderation_appeals for event-based appeals (in addition to strike-based)
ALTER TABLE moderation_appeals ADD COLUMN IF NOT EXISTS moderation_event_id UUID REFERENCES moderation_events(id) ON DELETE SET NULL;
ALTER TABLE moderation_appeals ADD COLUMN IF NOT EXISTS appeal_reason TEXT;
ALTER TABLE moderation_appeals ADD COLUMN IF NOT EXISTS reviewed_at TIMESTAMPTZ;
ALTER TABLE moderation_appeals ADD COLUMN IF NOT EXISTS review_notes TEXT;

-- Backfill appeal_reason from appeal_text for existing records
UPDATE moderation_appeals SET appeal_reason = appeal_text WHERE appeal_reason IS NULL AND appeal_text IS NOT NULL;

-- Index for event-based appeals
CREATE INDEX IF NOT EXISTS idx_moderation_appeals_event_id ON moderation_appeals(moderation_event_id) WHERE moderation_event_id IS NOT NULL;

-- Index for faster stats queries
CREATE INDEX IF NOT EXISTS idx_moderation_events_action_type ON moderation_events(action_taken, event_type);

-- Index for user strike tracking
CREATE INDEX IF NOT EXISTS idx_users_strike_count ON users(moderation_strike_count) WHERE moderation_strike_count > 0;
