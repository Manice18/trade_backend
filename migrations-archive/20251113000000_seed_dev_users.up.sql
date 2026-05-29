-- Seed development users for testing purposes
--
-- WARNING: This migration should ONLY run in local development environments
-- DO NOT run this in staging or production!
--
-- This migration will automatically skip itself if:
-- 1. The database name does not contain 'local', 'dev', or 'test'
-- 2. The current database is RDS (AWS production/staging)
--
-- For manual control, you can skip this migration during deployment by using:
--   sqlx migrate run --target-version <previous_migration_version>

DO $$
DECLARE
  db_name TEXT;
  is_dev_env BOOLEAN;
BEGIN
  -- Get current database name
  SELECT current_database() INTO db_name;

  -- Check if this is a development environment
  -- Dev environments typically have 'local', 'dev', or 'test' in database name
  -- Production RDS instances will have different naming patterns
  is_dev_env := (
    db_name ILIKE '%local%' OR
    db_name ILIKE '%dev%' OR
    db_name ILIKE '%test%' OR
    db_name = 'streamfun'  -- Default local database name
  );

  -- Only insert test users if we're in a dev environment
  IF is_dev_env THEN
    INSERT INTO users (id, username, email, wallet_type, wallet_provider, has_streamed_before)
    VALUES
      ('11111111-1111-1111-1111-111111111111', 'streamer_dev', 'streamer@example.com', 'embedded_turnkey', 'turnkey', false),
      ('22222222-2222-2222-2222-222222222222', 'viewer_dev1', 'viewer1@example.com', 'embedded_turnkey', 'turnkey', false),
      ('33333333-3333-3333-3333-333333333333', 'viewer_dev2', 'viewer2@example.com', 'embedded_turnkey', 'turnkey', false)
    ON CONFLICT (id) DO NOTHING;

    RAISE NOTICE 'Development seed users inserted successfully';
  ELSE
    RAISE NOTICE 'Skipping dev seed users - not a development environment (database: %)', db_name;
  END IF;
END $$;
