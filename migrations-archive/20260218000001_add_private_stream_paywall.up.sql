-- Add private stream paywall fields to streams
ALTER TABLE streams
ADD COLUMN IF NOT EXISTS visibility VARCHAR(20) NOT NULL DEFAULT 'public',
ADD COLUMN IF NOT EXISTS unlock_price NUMERIC(20, 9),
ADD COLUMN IF NOT EXISTS unlock_currency VARCHAR(10) NOT NULL DEFAULT 'SOL',
ADD COLUMN IF NOT EXISTS unlock_generation INT NOT NULL DEFAULT 0;

-- Visibility and currency constraints
ALTER TABLE streams
DROP CONSTRAINT IF EXISTS streams_visibility_check;
ALTER TABLE streams
ADD CONSTRAINT streams_visibility_check
CHECK (visibility IN ('public', 'private'));

ALTER TABLE streams
DROP CONSTRAINT IF EXISTS streams_unlock_currency_check;
ALTER TABLE streams
ADD CONSTRAINT streams_unlock_currency_check
CHECK (unlock_currency = 'SOL');

-- Private streams must have a positive unlock price
ALTER TABLE streams
DROP CONSTRAINT IF EXISTS streams_private_unlock_price_check;
ALTER TABLE streams
ADD CONSTRAINT streams_private_unlock_price_check
CHECK (
    (visibility = 'public')
    OR (unlock_price IS NOT NULL AND unlock_price > 0)
);

CREATE INDEX IF NOT EXISTS idx_streams_visibility_live_created
ON streams(visibility, is_live, created_at DESC);

-- Per-user stream unlock entitlements
CREATE TABLE IF NOT EXISTS stream_unlocks (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    stream_id UUID NOT NULL REFERENCES streams(id) ON DELETE CASCADE,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    unlock_generation INT NOT NULL,
    total_cost_sol NUMERIC(20, 9) NOT NULL,
    currency VARCHAR(10) NOT NULL DEFAULT 'SOL',
    transaction_signature VARCHAR(128),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT stream_unlocks_currency_check CHECK (currency = 'SOL')
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_stream_unlocks_unique_generation
ON stream_unlocks(stream_id, user_id, unlock_generation);

CREATE INDEX IF NOT EXISTS idx_stream_unlocks_lookup
ON stream_unlocks(stream_id, user_id, unlock_generation, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_stream_unlocks_stream_created
ON stream_unlocks(stream_id, created_at DESC);
