-- Recreate email_auth_challenges table (rollback migration)
-- This allows rolling back to AWS SES email OTP authentication if needed

CREATE TABLE email_auth_challenges (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email CITEXT NOT NULL,
    purpose VARCHAR(20) NOT NULL CHECK (purpose IN ('signup', 'login', 'recovery')),
    code_hash TEXT NOT NULL,
    magic_link_token_hash TEXT,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 5,
    expires_at TIMESTAMPTZ NOT NULL,
    consumed_at TIMESTAMPTZ,
    metadata JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_email_auth_challenges_email ON email_auth_challenges(email);
CREATE INDEX idx_email_auth_challenges_expires_at ON email_auth_challenges(expires_at);
CREATE INDEX idx_email_auth_challenges_active ON email_auth_challenges(id, expires_at, consumed_at)
WHERE consumed_at IS NULL;

COMMENT ON TABLE email_auth_challenges IS 'Temporary OTP codes for passwordless email authentication';
COMMENT ON COLUMN email_auth_challenges.email IS 'User email address (case-insensitive)';
COMMENT ON COLUMN email_auth_challenges.purpose IS 'signup: new account creation, login: existing account, recovery: password reset';
COMMENT ON COLUMN email_auth_challenges.code_hash IS 'Argon2id hash of 6-digit OTP code';
COMMENT ON COLUMN email_auth_challenges.magic_link_token_hash IS 'Optional Argon2id hash of magic link token';
COMMENT ON COLUMN email_auth_challenges.attempt_count IS 'Number of verification attempts (max 5 to prevent brute force)';
COMMENT ON COLUMN email_auth_challenges.expires_at IS 'Challenge expiry timestamp (typically 15 minutes from creation)';
COMMENT ON COLUMN email_auth_challenges.consumed_at IS 'Timestamp when challenge was successfully used (prevents replay)';
COMMENT ON COLUMN email_auth_challenges.metadata IS 'Additional data like requested username for signup';
