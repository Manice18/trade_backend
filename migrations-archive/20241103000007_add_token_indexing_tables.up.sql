-- Add token indexing tables for Create and Swap transactions

-- Tokens table for Create transactions
-- This replaces/extends the existing tokens table with indexer-specific fields
CREATE TABLE IF NOT EXISTS indexed_tokens (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    token_mint VARCHAR(44) UNIQUE NOT NULL,  -- Solana mint address
    create_transaction_hash VARCHAR(88) NOT NULL,  -- Transaction signature
    creator_address VARCHAR(44) NOT NULL,  -- Creator wallet address
    token_name VARCHAR(100) NOT NULL,
    token_symbol VARCHAR(20) NOT NULL,
    token_uri TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Trade table for Buy/Sell transactions
CREATE TABLE IF NOT EXISTS indexed_trades (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    token_mint VARCHAR(44) NOT NULL,
    transaction_hash VARCHAR(88) UNIQUE NOT NULL,  -- Transaction signature
    transaction_type VARCHAR(10) NOT NULL CHECK (transaction_type IN ('buy', 'sell')),
    current_price_in_sol NUMERIC(20, 9) NOT NULL,  -- Current price in SOL
    amount_sol NUMERIC(20, 9) NOT NULL,  -- Amount in SOL
    amount_token NUMERIC(20, 9) NOT NULL,  -- Amount in tokens
    user_address VARCHAR(44) NOT NULL,  -- User wallet address
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Indexes for performance
CREATE INDEX idx_indexed_tokens_mint ON indexed_tokens(token_mint);
CREATE INDEX idx_indexed_tokens_created_at ON indexed_tokens(created_at);

CREATE INDEX idx_indexed_trades_token_mint ON indexed_trades(token_mint);
CREATE INDEX idx_indexed_trades_transaction_hash ON indexed_trades(transaction_hash);
CREATE INDEX idx_indexed_trades_user_address ON indexed_trades(user_address);
CREATE INDEX idx_indexed_trades_type ON indexed_trades(transaction_type);
CREATE INDEX idx_indexed_trades_created_at ON indexed_trades(created_at DESC);
CREATE INDEX idx_indexed_trades_token_created ON indexed_trades(token_mint, created_at DESC);

