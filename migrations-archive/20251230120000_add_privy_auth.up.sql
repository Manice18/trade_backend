-- Add Privy-specific columns to users table
-- These columns track Privy user identity and delegation status

-- Privy user ID (e.g., "did:privy:abc123")
ALTER TABLE users ADD COLUMN IF NOT EXISTS privy_user_id VARCHAR(255);

-- Privy wallet ID for the embedded wallet
ALTER TABLE users ADD COLUMN IF NOT EXISTS privy_wallet_id VARCHAR(255);

-- Delegation status: none, pending, active, revoked
ALTER TABLE users ADD COLUMN IF NOT EXISTS delegation_status VARCHAR(20) DEFAULT 'none';

-- When delegation was granted
ALTER TABLE users ADD COLUMN IF NOT EXISTS delegation_granted_at TIMESTAMPTZ;

-- Create unique index for Privy user lookup
-- This is the primary way we'll look up users after Phase 4
CREATE UNIQUE INDEX IF NOT EXISTS idx_users_privy_user_id
    ON users(privy_user_id)
    WHERE privy_user_id IS NOT NULL;

-- Drop existing wallet_provider constraint if it exists
ALTER TABLE users DROP CONSTRAINT IF EXISTS chk_wallet_provider;

-- Migrate legacy users: set wallet_provider to NULL for non-privy users
-- This allows them to re-authenticate via Privy
UPDATE users SET wallet_provider = NULL WHERE wallet_provider IS NOT NULL AND wallet_provider != 'privy';

-- Add new constraint - only NULL or privy allowed
ALTER TABLE users ADD CONSTRAINT chk_wallet_provider
    CHECK (wallet_provider IS NULL OR wallet_provider = 'privy');

-- Update wallet_type constraint for Privy types
ALTER TABLE users DROP CONSTRAINT IF EXISTS chk_wallet_type;

-- Drop NOT NULL constraint on wallet_type to allow NULL values
ALTER TABLE users ALTER COLUMN wallet_type DROP NOT NULL;

-- Migrate legacy wallet types to NULL
UPDATE users SET wallet_type = NULL WHERE wallet_type IS NOT NULL AND wallet_type NOT IN ('privy_embedded', 'privy_delegated');

-- New constraint with only Privy wallet types
ALTER TABLE users ADD CONSTRAINT chk_wallet_type
    CHECK (wallet_type IS NULL OR wallet_type IN ('privy_embedded', 'privy_delegated'));

-- Add delegation status constraint
ALTER TABLE users DROP CONSTRAINT IF EXISTS chk_delegation_status;
ALTER TABLE users ADD CONSTRAINT chk_delegation_status
    CHECK (delegation_status IS NULL OR delegation_status IN ('none', 'pending', 'active', 'revoked'));

-- Create audit table for delegation events
CREATE TABLE IF NOT EXISTS privy_delegation_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    event_type VARCHAR(20) NOT NULL,  -- granted, revoked, refreshed
    privy_wallet_id VARCHAR(255),
    metadata JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_delegation_events_user_id
    ON privy_delegation_events(user_id);

CREATE INDEX IF NOT EXISTS idx_delegation_events_created_at
    ON privy_delegation_events(created_at DESC);

-- Add comments for documentation
COMMENT ON COLUMN users.privy_user_id IS 'Privy DID (e.g., did:privy:abc123)';
COMMENT ON COLUMN users.delegation_status IS 'Wallet delegation: none, pending, active, revoked';
