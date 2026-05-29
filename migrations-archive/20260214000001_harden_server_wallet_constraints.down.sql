-- Roll back strict server wallet constraints

DROP INDEX IF EXISTS idx_users_server_wallet_id_unique;
DROP INDEX IF EXISTS idx_users_server_wallet_address_unique;

ALTER TABLE users DROP CONSTRAINT IF EXISTS chk_server_wallet_address_format;

-- Restore legacy non-unique lookup indexes
CREATE INDEX IF NOT EXISTS idx_users_server_wallet_id
    ON users(server_wallet_id)
    WHERE server_wallet_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_users_server_wallet_address
    ON users(server_wallet_address)
    WHERE server_wallet_address IS NOT NULL;
