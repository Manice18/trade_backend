-- Add logical account status for users (active/disabled)
ALTER TABLE users
ADD COLUMN IF NOT EXISTS account_status VARCHAR(20) NOT NULL DEFAULT 'active';

-- Ensure only known statuses are allowed
ALTER TABLE users
ADD CONSTRAINT chk_account_status
CHECK (account_status IN ('active', 'disabled'));

-- Partial index to quickly find disabled accounts (e.g. for reporting/cleanup)
CREATE INDEX IF NOT EXISTS idx_users_account_status_disabled
ON users(account_status)
WHERE account_status = 'disabled';

