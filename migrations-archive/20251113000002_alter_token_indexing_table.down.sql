-- Remove the added columns from indexed_trades table
ALTER TABLE indexed_trades 
    DROP COLUMN IF EXISTS virtual_pool,
    DROP COLUMN IF EXISTS bonding_curve_progress,
    DROP COLUMN IF EXISTS market_cap;
