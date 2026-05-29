-- Remove turnkey_sub_org_id column from users table

DROP INDEX IF EXISTS idx_users_turnkey_sub_org_id;

ALTER TABLE users
DROP COLUMN IF EXISTS turnkey_sub_org_id;
