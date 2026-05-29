-- Revert profile enhancement fields

-- Drop constraints first
ALTER TABLE user_profiles
DROP CONSTRAINT IF EXISTS user_profiles_notification_preference_check,
DROP CONSTRAINT IF EXISTS user_profiles_avatar_url_length,
DROP CONSTRAINT IF EXISTS user_profiles_cover_image_url_length,
DROP CONSTRAINT IF EXISTS user_profiles_featured_token_mint_length;

-- Drop index
DROP INDEX IF EXISTS idx_user_profiles_featured_token;

-- Drop columns
ALTER TABLE user_profiles
DROP COLUMN IF EXISTS avatar_url,
DROP COLUMN IF EXISTS cover_image_url,
DROP COLUMN IF EXISTS featured_token_mint,
DROP COLUMN IF EXISTS notification_preference;
