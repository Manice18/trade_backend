-- Add SOL/USD price at time of trade for historical price calculations
ALTER TABLE indexed_trades ADD COLUMN sol_usd_price NUMERIC(20, 9);

COMMENT ON COLUMN indexed_trades.sol_usd_price IS 'SOL/USD price at time of trade';
