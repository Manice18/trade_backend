-- Add user_metrics table to track user balances per token mint
-- This maintains a running balance of SOL and token amounts spent/earned per user per token

CREATE TABLE IF NOT EXISTS user_metrics (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_address VARCHAR(44) NOT NULL,  -- User wallet address (pubkey)
    token_mint VARCHAR(44) NOT NULL,  -- Token mint address
    transaction_type VARCHAR(10) NOT NULL CHECK (transaction_type IN ('buy', 'sell')),
    total_sol_spent NUMERIC(20, 9) NOT NULL DEFAULT 0,  -- Total SOL spent (increases on buy, decreases on sell)
    total_token_spent NUMERIC(20, 9) NOT NULL DEFAULT 0,  -- Total tokens spent (increases on buy, decreases on sell)
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Indexes for performance
CREATE INDEX idx_user_metrics_user_address ON user_metrics(user_address);
CREATE INDEX idx_user_metrics_token_mint ON user_metrics(token_mint);
CREATE INDEX idx_user_metrics_transaction_type ON user_metrics(transaction_type);
CREATE INDEX idx_user_metrics_user_token ON user_metrics(user_address, token_mint);


