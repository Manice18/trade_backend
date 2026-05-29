-- Drop index and constraint for account_status
DROP INDEX IF EXISTS idx_users_account_status_disabled;

ALTER TABLE users
DROP CONSTRAINT IF EXISTS chk_account_status;

-- Drop the account_status column
ALTER TABLE users
DROP COLUMN IF EXISTS account_status;

