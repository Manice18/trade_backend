-- Create regular_gifts table for configurable non-onchain gifts

CREATE TABLE regular_gifts (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    gift_id VARCHAR(64) NOT NULL UNIQUE,
    name VARCHAR(100) NOT NULL,
    tier VARCHAR(50) NOT NULL,
    price_dollars NUMERIC(20, 9) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

