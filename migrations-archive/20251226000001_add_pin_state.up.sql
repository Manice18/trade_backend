-- Add pin_state column to device_pins table
-- States: 'active' (normal), 'forgotten' (awaiting re-setup), 'locked' (too many failures)

-- Add the column with default 'active'
ALTER TABLE device_pins
ADD COLUMN pin_state VARCHAR(20) NOT NULL DEFAULT 'active'
CHECK (pin_state IN ('active', 'forgotten', 'locked'));

-- Migrate existing locked rows to use 'locked' state
UPDATE device_pins
SET pin_state = 'locked'
WHERE locked_at IS NOT NULL;

-- Add index for efficient filtering by state
CREATE INDEX idx_device_pins_state ON device_pins(user_id, pin_state);

-- Add comment for documentation
COMMENT ON COLUMN device_pins.pin_state IS 'PIN state: active (normal), forgotten (awaiting re-setup), locked (too many failures)';
