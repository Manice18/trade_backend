-- Rollback Turnkey auth removal
-- This migration restores the Turnkey/passkey/OAuth tables and columns
-- Note: Data will NOT be restored, only the schema

-- Restore Turnkey columns to users table
ALTER TABLE users ADD COLUMN IF NOT EXISTS turnkey_sub_org_id VARCHAR(255);
ALTER TABLE users ADD COLUMN IF NOT EXISTS turnkey_user_id VARCHAR(255);
ALTER TABLE users ADD COLUMN IF NOT EXISTS turnkey_wallet_id VARCHAR(255);

-- Restore indexes
CREATE INDEX IF NOT EXISTS idx_users_turnkey_sub_org ON users(turnkey_sub_org_id);
CREATE INDEX IF NOT EXISTS idx_users_turnkey_sub_org_id ON users(turnkey_sub_org_id) WHERE turnkey_sub_org_id IS NOT NULL;

-- Restore auth_method constraint with all methods
ALTER TABLE users DROP CONSTRAINT IF EXISTS chk_auth_method;
ALTER TABLE users ADD CONSTRAINT chk_auth_method
    CHECK (auth_method IN (
        'password',
        'oauth_google',
        'oauth_apple',
        'oauth_facebook',
        'oauth_twitter',
        'oauth_discord',
        'passkey',
        'email_otp',
        'wallet_connect'
    ));

-- Restore passkey tables (schema only, no data)
CREATE TABLE IF NOT EXISTS passkey_credentials (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    credential_id TEXT NOT NULL UNIQUE,
    public_key BYTEA NOT NULL,
    sign_count BIGINT NOT NULL DEFAULT 0,
    transports TEXT[] NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_used_at TIMESTAMPTZ,
    credential JSONB,
    user_handle BYTEA,
    backup_eligible BOOLEAN NOT NULL DEFAULT FALSE,
    backup_state BOOLEAN NOT NULL DEFAULT FALSE,
    user_verified BOOLEAN NOT NULL DEFAULT TRUE,
    attestation_format TEXT,
    attestation_metadata JSONB,
    registration_policy TEXT,
    UNIQUE(user_id, credential_id)
);

CREATE INDEX IF NOT EXISTS idx_passkey_credentials_user_id ON passkey_credentials(user_id);
CREATE INDEX IF NOT EXISTS idx_passkey_credentials_credential_id ON passkey_credentials(credential_id);

CREATE TABLE IF NOT EXISTS passkey_challenges (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email_or_username TEXT NOT NULL,
    challenge TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL,
    used BOOLEAN NOT NULL DEFAULT FALSE,
    user_id UUID REFERENCES users(id) ON DELETE CASCADE,
    request_options JSONB,
    auth_state JSONB,
    purpose TEXT NOT NULL DEFAULT 'login'
);

CREATE INDEX IF NOT EXISTS idx_passkey_challenges_email_or_username ON passkey_challenges(email_or_username);
CREATE INDEX IF NOT EXISTS idx_passkey_challenges_expires_at ON passkey_challenges(expires_at);

CREATE TABLE IF NOT EXISTS passkey_registrations (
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

CREATE INDEX IF NOT EXISTS idx_passkey_registrations_expires_at ON passkey_registrations(expires_at);

-- Restore OAuth tables (schema only, no data)
CREATE TABLE IF NOT EXISTS user_oauth_accounts (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    provider TEXT NOT NULL,
    subject TEXT NOT NULL,
    email TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (provider, subject)
);

CREATE INDEX IF NOT EXISTS idx_user_oauth_accounts_user_id ON user_oauth_accounts(user_id);
CREATE INDEX IF NOT EXISTS idx_user_oauth_accounts_provider_subject ON user_oauth_accounts(provider, subject);

CREATE TABLE IF NOT EXISTS oauth_states (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    state VARCHAR(255) NOT NULL UNIQUE,
    provider VARCHAR(50) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL,
    used_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_oauth_states_state ON oauth_states(state);
CREATE INDEX IF NOT EXISTS idx_oauth_states_expires ON oauth_states(expires_at);
CREATE INDEX IF NOT EXISTS idx_oauth_states_provider ON oauth_states(provider);
