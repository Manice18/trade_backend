-- Add virtual_pool_address columns to token_migrations table
ALTER TABLE token_migrations
ADD COLUMN virtual_pool_address VARCHAR(44);

-- Create unique index on virtual_pool_address for upsert operations
CREATE UNIQUE INDEX IF NOT EXISTS idx_token_migrations_virtual_pool_address ON token_migrations(virtual_pool_address);

-- Increase precision of threshold_value to support larger values (e.g., 300000000000)
ALTER TABLE token_migrations
ALTER COLUMN threshold_value TYPE NUMERIC(30, 9);

-- Remove NOT NULL constraints from token_mint and threshold_value
ALTER TABLE token_migrations
ALTER COLUMN token_mint DROP NOT NULL,
ALTER COLUMN threshold_value DROP NOT NULL;