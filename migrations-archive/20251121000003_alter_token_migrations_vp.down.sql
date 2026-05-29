-- Restore NOT NULL constraints on token_mint and threshold_value
ALTER TABLE token_migrations
ALTER COLUMN token_mint SET NOT NULL,
ALTER COLUMN threshold_value SET NOT NULL;

-- Restore original precision of threshold_value
ALTER TABLE token_migrations
ALTER COLUMN threshold_value TYPE NUMERIC(20, 9);

-- Drop unique index and virtual_pool_address column from token_migrations table
DROP INDEX IF EXISTS idx_token_migrations_virtual_pool_address;
ALTER TABLE token_migrations
DROP COLUMN IF EXISTS virtual_pool_address;

