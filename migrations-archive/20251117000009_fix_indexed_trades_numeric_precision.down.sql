-- Revert numeric precision changes
-- WARNING: This may cause data loss if values exceed the old limits

ALTER TABLE indexed_trades 
    ALTER COLUMN market_cap TYPE NUMERIC(20, 9),
    ALTER COLUMN amount_token TYPE NUMERIC(20, 9),
    DROP COLUMN IF EXISTS quote_reserve;
