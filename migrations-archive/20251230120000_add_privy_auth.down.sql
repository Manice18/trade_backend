-- Rollback Privy auth migration
-- WARNING: This migration loses Privy user data and delegation status

-- Drop delegation events table
DROP TABLE IF EXISTS privy_delegation_events;

-- Drop new constraints
ALTER TABLE users DROP CONSTRAINT IF EXISTS chk_delegation_status;
ALTER TABLE users DROP CONSTRAINT IF EXISTS chk_wallet_type;
ALTER TABLE users DROP CONSTRAINT IF EXISTS chk_wallet_provider;

-- Drop index
DROP INDEX IF EXISTS idx_users_privy_user_id;

-- Drop Privy columns
ALTER TABLE users DROP COLUMN IF EXISTS delegation_granted_at;
ALTER TABLE users DROP COLUMN IF EXISTS delegation_status;
ALTER TABLE users DROP COLUMN IF EXISTS privy_wallet_id;
ALTER TABLE users DROP COLUMN IF EXISTS privy_user_id;

-- Note: wallet_provider and wallet_type values that were set to NULL cannot be restored
-- Users will need to re-authenticate after rollback
