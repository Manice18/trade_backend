-- Add turnkey_sub_org_id column to users table for tracking Turnkey sub-organizations
-- This enables proper cleanup of orphaned Turnkey resources if user creation fails

ALTER TABLE users
ADD COLUMN IF NOT EXISTS turnkey_sub_org_id TEXT;

-- Add index for faster lookups by Turnkey sub-org ID
CREATE INDEX IF NOT EXISTS idx_users_turnkey_sub_org_id ON users(turnkey_sub_org_id)
WHERE turnkey_sub_org_id IS NOT NULL;

-- Add comment explaining the column's purpose
COMMENT ON COLUMN users.turnkey_sub_org_id IS 'Turnkey sub-organization ID for wallet custody integration. Nullable for users created before Turnkey integration or external wallet users.';
