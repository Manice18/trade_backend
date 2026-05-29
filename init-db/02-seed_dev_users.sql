-- Development seed users (local Docker / dev databases only).
-- Idempotent: safe to run on every `make start` via deploy/scripts/seed-dev-users.sh.

DO $$
DECLARE
  db_name TEXT;
  is_dev_env BOOLEAN;
BEGIN
  SELECT current_database() INTO db_name;

  is_dev_env := (
    db_name ILIKE '%local%' OR
    db_name ILIKE '%dev%' OR
    db_name ILIKE '%test%' OR
    db_name = 'streamfun'
  );

  IF NOT is_dev_env THEN
    RAISE NOTICE 'Skipping dev seed users (database: %)', db_name;
    RETURN;
  END IF;

  INSERT INTO users (id, username, email, auth_method, wallet_type, wallet_provider)
  SELECT id, username, email, auth_method, wallet_type, wallet_provider
  FROM (
    VALUES
      ('11111111-1111-1111-1111-111111111111'::uuid, 'streamer_dev'::varchar, 'streamer@example.com'::varchar, 'password'::varchar, NULL::varchar, NULL::varchar),
      ('22222222-2222-2222-2222-222222222222'::uuid, 'viewer_dev1'::varchar, 'viewer1@example.com'::varchar, 'password'::varchar, NULL::varchar, NULL::varchar),
      ('33333333-3333-3333-3333-333333333333'::uuid, 'viewer_dev2'::varchar, 'viewer2@example.com'::varchar, 'password'::varchar, NULL::varchar, NULL::varchar)
  ) AS seed(id, username, email, auth_method, wallet_type, wallet_provider)
  WHERE NOT EXISTS (SELECT 1 FROM users u WHERE u.id = seed.id);

  RAISE NOTICE 'Development seed users ensured';
END $$;
