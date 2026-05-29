-- Track all trading transactions executed via delegated signing
-- Provides audit log and user trade history for API-initiated trades
CREATE TABLE trade_transactions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    -- User and trade information
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    wallet_address VARCHAR(44) NOT NULL,

    -- Transaction details
    signature VARCHAR(88) UNIQUE NOT NULL,
    token_mint VARCHAR(44) NOT NULL,
    pool_address VARCHAR(44) NOT NULL,

    -- Trade type and amounts
    trade_type VARCHAR(10) NOT NULL CHECK (trade_type IN ('buy', 'sell', 'create')),
    amount_in NUMERIC(20, 9) NOT NULL,
    amount_out NUMERIC(20, 9) NOT NULL,

    -- Pricing
    price NUMERIC(20, 9) NOT NULL,
    price_impact_bps INT NOT NULL,

    -- Status tracking
    status VARCHAR(20) NOT NULL DEFAULT 'pending', -- pending, confirmed, failed
    error_message TEXT,

    -- Timing
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    confirmed_at TIMESTAMPTZ,

    -- Metadata
    priority_fee BIGINT,
    slot BIGINT
);

-- Indexes for common queries
CREATE INDEX idx_trade_txs_user ON trade_transactions(user_id, created_at DESC);
CREATE INDEX idx_trade_txs_signature ON trade_transactions(signature);
CREATE INDEX idx_trade_txs_token_mint ON trade_transactions(token_mint, created_at DESC);
CREATE INDEX idx_trade_txs_status ON trade_transactions(status);
CREATE INDEX idx_trade_txs_wallet ON trade_transactions(wallet_address);
