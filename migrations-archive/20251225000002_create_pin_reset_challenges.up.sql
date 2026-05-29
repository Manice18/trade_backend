-- PIN reset challenges (similar to wallet_challenges pattern)
-- Stores wallet signature challenges for PIN reset flow

CREATE TABLE pin_reset_challenges (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    device_id VARCHAR(500) NOT NULL,
    challenge TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL,
    used BOOLEAN NOT NULL DEFAULT FALSE
);

-- Indexes for efficient lookups
CREATE INDEX idx_pin_reset_challenges_user ON pin_reset_challenges(user_id);
CREATE INDEX idx_pin_reset_challenges_device ON pin_reset_challenges(device_id);
CREATE INDEX idx_pin_reset_challenges_expires ON pin_reset_challenges(expires_at);
CREATE INDEX idx_pin_reset_challenges_active ON pin_reset_challenges(id, used, expires_at)
    WHERE used = FALSE;

-- Comments
COMMENT ON TABLE pin_reset_challenges IS 'Wallet signature challenges for PIN reset';
COMMENT ON COLUMN pin_reset_challenges.challenge IS 'Message to be signed by wallet';
COMMENT ON COLUMN pin_reset_challenges.used IS 'Marked true after successful reset (single-use)';
