-- Rollback server wallet columns

DROP INDEX IF EXISTS idx_users_server_wallet_address;
DROP INDEX IF EXISTS idx_users_server_wallet_id;

ALTER TABLE users DROP COLUMN IF EXISTS server_wallet_address;
ALTER TABLE users DROP COLUMN IF EXISTS server_wallet_id;
