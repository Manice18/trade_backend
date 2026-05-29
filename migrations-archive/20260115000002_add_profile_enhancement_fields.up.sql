-- Add profile enhancement fields for new user profile API
-- Adds avatar_url, cover_image_url, featured_token_mint, and notification_preference

-- Add new columns to user_profiles table
ALTER TABLE user_profiles
ADD COLUMN IF NOT EXISTS avatar_url VARCHAR(500),
ADD COLUMN IF NOT EXISTS cover_image_url VARCHAR(500),
ADD COLUMN IF NOT EXISTS featured_token_mint VARCHAR(44),
ADD COLUMN IF NOT EXISTS notification_preference VARCHAR(20) NOT NULL DEFAULT 'always_on';

-- Add constraint for notification_preference valid values
ALTER TABLE user_profiles
ADD CONSTRAINT user_profiles_notification_preference_check
CHECK (notification_preference IN ('always_on', 'go_live_only', 'off'));

-- Add length constraints for new URL fields
ALTER TABLE user_profiles
ADD CONSTRAINT user_profiles_avatar_url_length CHECK (LENGTH(avatar_url) <= 500),
ADD CONSTRAINT user_profiles_cover_image_url_length CHECK (LENGTH(cover_image_url) <= 500),
ADD CONSTRAINT user_profiles_featured_token_mint_length CHECK (LENGTH(featured_token_mint) <= 44);

-- Add index for featured token lookups (sparse index for non-null values)
CREATE INDEX IF NOT EXISTS idx_user_profiles_featured_token
ON user_profiles(featured_token_mint)
WHERE featured_token_mint IS NOT NULL;

-- Add column comments
COMMENT ON COLUMN user_profiles.avatar_url IS 'User profile picture URL (S3/CloudFront, max 500 chars)';
COMMENT ON COLUMN user_profiles.cover_image_url IS 'User profile cover/banner image URL (S3/CloudFront, max 500 chars)';
COMMENT ON COLUMN user_profiles.featured_token_mint IS 'Solana mint address of user featured token (base58, max 44 chars)';
COMMENT ON COLUMN user_profiles.notification_preference IS 'Notification setting: always_on (default), go_live_only, or off';
