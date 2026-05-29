-- Initial schema based on CLAUDE.md database design

-- Users table
CREATE TABLE users (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    username VARCHAR(50) UNIQUE NOT NULL,
    email VARCHAR(255) UNIQUE,  -- nullable for wallet-only users
    password_hash VARCHAR(255),  -- nullable for wallet-only users
    wallet_address VARCHAR(44) UNIQUE,  -- Solana address length
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Streams table
CREATE TABLE streams (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    title VARCHAR(255) NOT NULL,
    description TEXT,
    ivs_channel_arn VARCHAR(255),  -- AWS IVS channel ARN
    ivs_stream_key VARCHAR(255),   -- Encrypted stream key
    ivs_playback_url VARCHAR(500), -- Playback URL
    is_live BOOLEAN NOT NULL DEFAULT FALSE,
    viewer_count INTEGER NOT NULL DEFAULT 0,
    started_at TIMESTAMPTZ,
    ended_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Follows table (social features)
CREATE TABLE follows (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    follower_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    following_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(follower_id, following_id),
    CHECK (follower_id != following_id)  -- Can't follow yourself
);

-- Tokens table (Solana tokens)
CREATE TABLE tokens (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    streamer_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    mint_address VARCHAR(44) UNIQUE NOT NULL,  -- Solana mint address
    name VARCHAR(100) NOT NULL,
    symbol VARCHAR(20) NOT NULL,
    total_supply BIGINT NOT NULL,
    meteora_pool_address VARCHAR(44),  -- Meteora DAMM pool address
    launch_signature VARCHAR(88),      -- Solana transaction signature
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Trades table (token trading history)
CREATE TABLE trades (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    token_id UUID NOT NULL REFERENCES tokens(id) ON DELETE CASCADE,
    trade_type VARCHAR(10) NOT NULL CHECK (trade_type IN ('buy', 'sell')),
    amount BIGINT NOT NULL,  -- Amount in smallest token unit
    price BIGINT NOT NULL,   -- Price in lamports
    signature VARCHAR(88) NOT NULL,  -- Solana transaction signature
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Indexes for performance
CREATE INDEX idx_streams_user_live ON streams(user_id, is_live);
CREATE INDEX idx_streams_is_live ON streams(is_live) WHERE is_live = true;
CREATE INDEX idx_follows_follower ON follows(follower_id);
CREATE INDEX idx_follows_following ON follows(following_id);
CREATE INDEX idx_tokens_streamer ON tokens(streamer_id);
CREATE INDEX idx_tokens_mint ON tokens(mint_address);
CREATE INDEX idx_trades_user ON trades(user_id);
CREATE INDEX idx_trades_token ON trades(token_id);
CREATE INDEX idx_trades_created_at ON trades(created_at);

-- Updated_at trigger function
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Apply updated_at trigger to tables
CREATE TRIGGER update_users_updated_at BEFORE UPDATE ON users
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_streams_updated_at BEFORE UPDATE ON streams
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();