ALTER TABLE user_profiles
ADD COLUMN IF NOT EXISTS show_in_home_feed BOOLEAN NOT NULL DEFAULT TRUE;

COMMENT ON COLUMN user_profiles.show_in_home_feed IS 'Whether creator content is visible in home feed sections';
