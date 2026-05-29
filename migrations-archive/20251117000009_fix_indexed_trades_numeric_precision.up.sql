-- Fix numeric precision for indexed_trades columns to prevent overflow
-- Market cap can be very large (billions/trillions), so increase precision
-- Amount token can also be very large depending on token decimals

ALTER TABLE indexed_trades 
    ALTER COLUMN market_cap TYPE NUMERIC(30, 2),
    ALTER COLUMN amount_token TYPE NUMERIC(30, 9),
    ADD COLUMN IF NOT EXISTS quote_reserve NUMERIC(30, 9);

-- bonding_curve_progress is 0-1 range, current precision is fine
-- current_price_in_sol and amount_sol are reasonable with current precision
