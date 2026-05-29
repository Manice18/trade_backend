ALTER TABLE users
    ADD COLUMN wallet_provider VARCHAR(20),
    ADD COLUMN wallet_type VARCHAR(20) NOT NULL DEFAULT 'embedded_turnkey';

CREATE TABLE wallet_challenges (
    id UUID PRIMARY KEY,
    wallet_address VARCHAR(44) NOT NULL,
    challenge TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL,
    used BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE INDEX idx_wallet_challenges_address ON wallet_challenges(wallet_address);
CREATE INDEX idx_wallet_challenges_expires ON wallet_challenges(expires_at);

ALTER TABLE users
    ADD CONSTRAINT chk_wallet_type
    CHECK (wallet_type IN ('embedded_turnkey', 'external_wallet'));

ALTER TABLE users
    ADD CONSTRAINT chk_wallet_provider
    CHECK (
        wallet_provider IS NULL
        OR wallet_provider IN ('turnkey', 'phantom', 'solflare', 'backpack')
    );

UPDATE users
SET wallet_provider = COALESCE(wallet_provider, 'turnkey')
WHERE turnkey_sub_org_id IS NOT NULL;
