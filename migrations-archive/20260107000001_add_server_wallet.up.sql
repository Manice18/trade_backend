-- Add server wallet columns for Privy server-controlled wallets
-- These wallets are app-owned (no delegation required)

ALTER TABLE users ADD COLUMN IF NOT EXISTS server_wallet_id VARCHAR(255);
ALTER TABLE users ADD COLUMN IF NOT EXISTS server_wallet_address VARCHAR(44);

-- Index for looking up users by server wallet
CREATE INDEX IF NOT EXISTS idx_users_server_wallet_id
ON users(server_wallet_id)
WHERE server_wallet_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_users_server_wallet_address
ON users(server_wallet_address)
WHERE server_wallet_address IS NOT NULL;

COMMENT ON COLUMN users.server_wallet_id IS 'Privy server wallet ID for trading operations';
COMMENT ON COLUMN users.server_wallet_address IS 'Solana address of the server wallet (base58)';
