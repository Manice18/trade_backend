-- Upgrade passkey storage for full WebAuthn ceremonies

ALTER TABLE passkey_credentials
    ADD COLUMN credential JSONB,
    ADD COLUMN user_handle BYTEA,
    ADD COLUMN backup_eligible BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN backup_state BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN user_verified BOOLEAN NOT NULL DEFAULT TRUE,
    ADD COLUMN attestation_format TEXT,
    ADD COLUMN attestation_metadata JSONB,
    ADD COLUMN registration_policy TEXT;

-- Existing rows (if any) cannot satisfy NOT NULL requirements; permit nulls until data is migrated.

ALTER TABLE passkey_challenges
    ADD COLUMN user_id UUID REFERENCES users(id) ON DELETE CASCADE,
    ADD COLUMN request_options JSONB,
    ADD COLUMN auth_state JSONB,
    ADD COLUMN purpose TEXT NOT NULL DEFAULT 'login';

CREATE TABLE passkey_registrations (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    username TEXT,
    email TEXT,
    user_handle BYTEA NOT NULL,
    options JSONB NOT NULL,
    state JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL,
    used BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE INDEX idx_passkey_registrations_expires_at ON passkey_registrations(expires_at);
