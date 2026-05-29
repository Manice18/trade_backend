DROP INDEX IF EXISTS idx_stream_unlocks_stream_created;
DROP INDEX IF EXISTS idx_stream_unlocks_lookup;
DROP INDEX IF EXISTS idx_stream_unlocks_unique_generation;
DROP TABLE IF EXISTS stream_unlocks;

DROP INDEX IF EXISTS idx_streams_visibility_live_created;

ALTER TABLE streams DROP CONSTRAINT IF EXISTS streams_private_unlock_price_check;
ALTER TABLE streams DROP CONSTRAINT IF EXISTS streams_unlock_currency_check;
ALTER TABLE streams DROP CONSTRAINT IF EXISTS streams_visibility_check;

ALTER TABLE streams
DROP COLUMN IF EXISTS unlock_generation,
DROP COLUMN IF EXISTS unlock_currency,
DROP COLUMN IF EXISTS unlock_price,
DROP COLUMN IF EXISTS visibility;
