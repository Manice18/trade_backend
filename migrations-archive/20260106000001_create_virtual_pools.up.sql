-- Virtual pool registry for token -> pool address mapping
-- Used by trading APIs to quickly look up pool addresses for tokens
CREATE TABLE virtual_pools (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    -- Pool identification
    pool_address VARCHAR(44) UNIQUE NOT NULL,
    token_mint VARCHAR(44) UNIQUE NOT NULL,

    -- Creator information
    creator_address VARCHAR(44) NOT NULL,

    -- Vault addresses
    base_vault VARCHAR(44) NOT NULL,
    quote_vault VARCHAR(44) NOT NULL,

    -- Initial reserves (for display/analytics)
    initial_virtual_sol_reserve NUMERIC(20, 9) NOT NULL,
    initial_virtual_token_reserve NUMERIC(20, 9) NOT NULL,

    -- Status tracking
    status VARCHAR(20) NOT NULL DEFAULT 'active', -- active, migrated, closed

    -- Transaction reference
    creation_tx VARCHAR(88) NOT NULL,

    -- Metadata
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Indexes for fast lookups
CREATE INDEX idx_virtual_pools_token_mint ON virtual_pools(token_mint);
CREATE INDEX idx_virtual_pools_creator ON virtual_pools(creator_address);
CREATE INDEX idx_virtual_pools_created_at ON virtual_pools(created_at DESC);
CREATE INDEX idx_virtual_pools_status ON virtual_pools(status);
