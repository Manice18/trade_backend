-- Remove Turnkey/passkey/OAuth authentication system
-- Migration created as part of Privy integration

-- Drop passkey tables
DROP TABLE IF EXISTS passkey_registrations CASCADE;
DROP TABLE IF EXISTS passkey_credentials CASCADE;
DROP TABLE IF EXISTS passkey_challenges CASCADE;

-- Drop OAuth tables
DROP TABLE IF EXISTS user_oauth_accounts CASCADE;
DROP TABLE IF EXISTS oauth_states CASCADE;

-- Drop Turnkey columns from users table
ALTER TABLE users DROP COLUMN IF EXISTS turnkey_sub_org_id;
ALTER TABLE users DROP COLUMN IF EXISTS turnkey_user_id;
ALTER TABLE users DROP COLUMN IF EXISTS turnkey_wallet_id;

-- Drop Turnkey indexes (if they exist)
DROP INDEX IF EXISTS idx_users_turnkey_sub_org;
DROP INDEX IF EXISTS idx_users_turnkey_sub_org_id;

-- Update auth_method constraint to only allow password and wallet_connect
ALTER TABLE users DROP CONSTRAINT IF EXISTS chk_auth_method;
ALTER TABLE users ADD CONSTRAINT chk_auth_method
    CHECK (auth_method IN ('password', 'wallet_connect'));

-- Note: wallet_challenges table is kept as it's used by Privy
-- Note: Existing user data and sessions are preserved
