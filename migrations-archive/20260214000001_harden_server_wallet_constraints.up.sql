-- Harden server wallet integrity constraints
-- This migration intentionally fails fast if existing data violates
-- uniqueness or Solana address format constraints.

-- Replace legacy non-unique indexes with unique indexes
DROP INDEX IF EXISTS idx_users_server_wallet_id;
DROP INDEX IF EXISTS idx_users_server_wallet_address;

-- Enforce Solana base58 format for server wallet addresses
ALTER TABLE users DROP CONSTRAINT IF EXISTS chk_server_wallet_address_format;
ALTER TABLE users
    ADD CONSTRAINT chk_server_wallet_address_format
    CHECK (
        server_wallet_address IS NULL
        OR server_wallet_address ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$'
    );

-- Ensure a server wallet cannot be assigned to multiple users
CREATE UNIQUE INDEX IF NOT EXISTS idx_users_server_wallet_id_unique
    ON users(server_wallet_id)
    WHERE server_wallet_id IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS idx_users_server_wallet_address_unique
    ON users(server_wallet_address)
    WHERE server_wallet_address IS NOT NULL;
