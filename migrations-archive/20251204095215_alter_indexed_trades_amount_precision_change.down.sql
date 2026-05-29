-- Add down migration script here
ALTER TABLE indexed_trades 
    ALTER COLUMN amount_sol TYPE NUMERIC(20, 9);