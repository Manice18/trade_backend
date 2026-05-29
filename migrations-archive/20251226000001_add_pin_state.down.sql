-- Revert pin_state column addition
-- Note: locked_at column is preserved for backward compatibility

DROP INDEX IF EXISTS idx_device_pins_state;
ALTER TABLE device_pins DROP COLUMN IF EXISTS pin_state;
