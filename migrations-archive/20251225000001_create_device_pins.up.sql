-- Device PIN storage for mobile authentication
-- Per-device PIN with lockout tracking

CREATE TABLE device_pins (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    -- User relationship
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,

    -- Device identification (client-generated UUID)
    device_id VARCHAR(500) NOT NULL,

    -- PIN storage (Argon2id hash)
    pin_hash VARCHAR(255) NOT NULL,

    -- Security tracking
    failed_attempts INTEGER NOT NULL DEFAULT 0,
    locked_at TIMESTAMPTZ,  -- Set when failed_attempts >= 3
    last_verified_at TIMESTAMPTZ,

    -- Timestamps
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    -- Constraints
    CONSTRAINT unique_user_device_pin UNIQUE (user_id, device_id),
    CONSTRAINT chk_failed_attempts CHECK (failed_attempts >= 0 AND failed_attempts <= 10)
);

-- Indexes for efficient lookups
CREATE INDEX idx_device_pins_user_id ON device_pins(user_id);
CREATE INDEX idx_device_pins_device_id ON device_pins(device_id);
CREATE INDEX idx_device_pins_locked ON device_pins(user_id, locked_at) WHERE locked_at IS NOT NULL;

-- Updated at trigger
CREATE OR REPLACE FUNCTION update_device_pins_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trigger_device_pins_updated_at
    BEFORE UPDATE ON device_pins
    FOR EACH ROW
    EXECUTE FUNCTION update_device_pins_updated_at();

-- Comments
COMMENT ON TABLE device_pins IS 'Per-device PIN authentication for mobile apps';
COMMENT ON COLUMN device_pins.pin_hash IS 'Argon2id hash of 4-6 digit PIN';
COMMENT ON COLUMN device_pins.failed_attempts IS 'Failed PIN verification attempts (resets on success)';
COMMENT ON COLUMN device_pins.locked_at IS 'Timestamp when device was locked after 3 failed attempts';
