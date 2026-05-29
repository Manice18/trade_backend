-- Add new columns to indexed_trades table
ALTER TABLE indexed_trades 
    ADD COLUMN IF NOT EXISTS virtual_pool VARCHAR(44),
    ADD COLUMN IF NOT EXISTS bonding_curve_progress NUMERIC(20, 9),
    ADD COLUMN IF NOT EXISTS market_cap NUMERIC(20, 9);

-- Update existing rows to have default values (if needed)
-- Note: Since these are new columns, existing rows will have NULL values
-- You may want to backfill these values if you have the data

-- Add comments for documentation
COMMENT ON COLUMN indexed_trades.virtual_pool IS 'Virtual pool address';
COMMENT ON COLUMN indexed_trades.bonding_curve_progress IS 'Progress of the bonding curve (0-1)';
COMMENT ON COLUMN indexed_trades.market_cap IS 'Market cap in USD';
