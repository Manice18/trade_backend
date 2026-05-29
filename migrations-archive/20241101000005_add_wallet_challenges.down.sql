ALTER TABLE users DROP CONSTRAINT IF EXISTS chk_wallet_provider;
ALTER TABLE users DROP CONSTRAINT IF EXISTS chk_wallet_type;

DROP INDEX IF EXISTS idx_wallet_challenges_address;
DROP INDEX IF EXISTS idx_wallet_challenges_expires;
DROP TABLE IF EXISTS wallet_challenges;

ALTER TABLE users
    DROP COLUMN IF EXISTS wallet_provider,
    DROP COLUMN IF EXISTS wallet_type;
