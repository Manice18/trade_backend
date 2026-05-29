-- Drop user_profiles table and all related objects

DROP INDEX IF EXISTS idx_user_profiles_follower_count;
DROP TABLE IF EXISTS user_profiles;
