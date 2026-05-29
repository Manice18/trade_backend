-- Rollback code generation system

-- Drop trigger first
DROP TRIGGER IF EXISTS update_codes_updated_at ON codes;

-- Drop indexes
DROP INDEX IF EXISTS idx_streams_stream_code;
DROP INDEX IF EXISTS idx_users_platform_code;
DROP INDEX IF EXISTS idx_codes_type_active;
DROP INDEX IF EXISTS idx_codes_code;

-- Remove columns from streams table
ALTER TABLE streams DROP COLUMN IF EXISTS stream_code;

-- Remove columns from users table
ALTER TABLE users DROP COLUMN IF EXISTS is_admin;
ALTER TABLE users DROP COLUMN IF EXISTS platform_code_id;

-- Drop codes table
DROP TABLE IF EXISTS codes;
