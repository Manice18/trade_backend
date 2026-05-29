-- Create user_profiles table for extended user information
-- Separate from users table to keep Turnkey authentication flow untouched
-- 1:1 relationship with users table

CREATE TABLE user_profiles (
    user_id UUID PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    bio VARCHAR(500),
    location VARCHAR(50),
    twitter VARCHAR(50),
    instagram VARCHAR(50),
    follower_count INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    -- Constraints
    CONSTRAINT user_profiles_bio_length CHECK (LENGTH(bio) <= 500),
    CONSTRAINT user_profiles_location_length CHECK (LENGTH(location) <= 50),
    CONSTRAINT user_profiles_twitter_length CHECK (LENGTH(twitter) <= 50),
    CONSTRAINT user_profiles_instagram_length CHECK (LENGTH(instagram) <= 50),
    CONSTRAINT user_profiles_follower_count_non_negative CHECK (follower_count >= 0)
);

-- Index for follower count queries (e.g., top users by followers)
CREATE INDEX idx_user_profiles_follower_count ON user_profiles(follower_count DESC);

-- Add table comment
COMMENT ON TABLE user_profiles IS 'Extended user profile information separate from authentication data. Contains bio, social links, and cached follower counts.';
COMMENT ON COLUMN user_profiles.bio IS 'User biography/description (max 500 characters)';
COMMENT ON COLUMN user_profiles.location IS 'User location (max 50 characters)';
COMMENT ON COLUMN user_profiles.twitter IS 'Twitter username or handle (max 50 characters)';
COMMENT ON COLUMN user_profiles.instagram IS 'Instagram username or handle (max 50 characters)';
COMMENT ON COLUMN user_profiles.follower_count IS 'Cached count of followers. Updated periodically by background job.';
