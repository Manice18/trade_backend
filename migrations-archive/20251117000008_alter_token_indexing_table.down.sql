-- Drop virtual_pool_address and config_address columns from indexed_tokens table
ALTER TABLE indexed_tokens
DROP COLUMN IF EXISTS virtual_pool_address,
DROP COLUMN IF EXISTS config_address;

