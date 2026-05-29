-- Rollback: Make username required again
-- Migration rollback created: 2024-11-05

-- Step 1: Remove identifier constraint
ALTER TABLE users DROP CONSTRAINT IF EXISTS chk_user_identifier;

-- Step 2: Update any NULL usernames with auto-generated values
UPDATE users
SET username = CONCAT('wallet_', SUBSTRING(wallet_address, 1, 8))
WHERE username IS NULL AND wallet_address IS NOT NULL;

-- Step 3: Drop partial unique index
DROP INDEX IF EXISTS idx_users_username_not_null;

-- Step 4: Make username NOT NULL again
ALTER TABLE users ALTER COLUMN username SET NOT NULL;

-- Step 5: Restore unique constraint
ALTER TABLE users ADD CONSTRAINT users_username_key UNIQUE (username);

-- Step 6: Remove comment
COMMENT ON COLUMN users.username IS NULL;
