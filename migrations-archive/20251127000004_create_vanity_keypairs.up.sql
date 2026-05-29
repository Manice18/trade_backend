-- Create vanity_keypairs table for storing pre-generated Solana keypairs with vanity addresses
CREATE TABLE IF NOT EXISTS vanity_keypairs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    public_key VARCHAR(44) NOT NULL UNIQUE, -- Base58 encoded public key
    secret_key BYTEA NOT NULL, -- Base58-decoded secret key (64 bytes)
    status VARCHAR(20) NOT NULL DEFAULT 'available', -- 'available' or 'consumed'
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    consumed_at TIMESTAMPTZ,
    consumed_by UUID -- References users.id (optional, tracks who consumed it)
);

-- Indexes for efficient queries (IF NOT EXISTS)
CREATE INDEX IF NOT EXISTS idx_vanity_keypairs_status ON vanity_keypairs(status);
CREATE INDEX IF NOT EXISTS idx_vanity_keypairs_created_at ON vanity_keypairs(created_at);

-- Add comment to table
COMMENT ON TABLE vanity_keypairs IS 'Pool of pre-generated Solana keypairs with vanity addresses ending with "stm"';
COMMENT ON COLUMN vanity_keypairs.secret_key IS 'Raw secret key bytes (64 bytes) - handle securely';
COMMENT ON COLUMN vanity_keypairs.status IS 'Keypair status: available, consumed';
