-- Make username optional for wallet-first users
-- Migration created: 2024-11-05

-- Step 1: Make username column nullable
ALTER TABLE users ALTER COLUMN username DROP NOT NULL;

-- Step 2: Drop existing unique constraint on username
ALTER TABLE users DROP CONSTRAINT IF EXISTS users_username_key;

-- Step 3: Add partial unique index (enforces uniqueness only for non-NULL values)
CREATE UNIQUE INDEX idx_users_username_not_null
    ON users(username)
    WHERE username IS NOT NULL;

-- Step 4: Add constraint to ensure user has at least one identifier
ALTER TABLE users ADD CONSTRAINT chk_user_identifier
    CHECK (username IS NOT NULL OR wallet_address IS NOT NULL);

-- Step 5: Add comment for documentation
COMMENT ON COLUMN users.username IS 'Username - nullable for wallet-only users. Auto-generated as wallet_{address_prefix} if not provided during wallet signup.';
