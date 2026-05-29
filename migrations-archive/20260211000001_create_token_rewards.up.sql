-- Track creator token trading fee rewards (claimed + unclaimed).
-- Unclaimed is read from on-chain VirtualPool.creator_quote_fee.
-- Claimed is persisted here so "total earned" is stable across claims.

CREATE TABLE IF NOT EXISTS token_rewards (
    token_mint TEXT PRIMARY KEY,
    creator_address TEXT NOT NULL,
    total_claimed_lamports NUMERIC(39, 0) NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_token_rewards_creator_address
ON token_rewards (creator_address);

