-- Add virtual_pool_address and config_address columns to indexed_tokens table
ALTER TABLE indexed_tokens
ADD COLUMN virtual_pool_address VARCHAR(44),
ADD COLUMN config_address VARCHAR(44);
