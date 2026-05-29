-- Rollback Turnkey authentication support

-- Remove check constraint
ALTER TABLE users DROP CONSTRAINT IF EXISTS chk_auth_method;

-- Remove indexes
DROP INDEX IF EXISTS idx_users_turnkey_sub_org;
DROP INDEX IF EXISTS idx_users_auth_method;

-- Remove Turnkey columns
ALTER TABLE users DROP COLUMN IF EXISTS turnkey_sub_org_id;
ALTER TABLE users DROP COLUMN IF EXISTS turnkey_user_id;
ALTER TABLE users DROP COLUMN IF EXISTS turnkey_wallet_id;
ALTER TABLE users DROP COLUMN IF EXISTS auth_method;
