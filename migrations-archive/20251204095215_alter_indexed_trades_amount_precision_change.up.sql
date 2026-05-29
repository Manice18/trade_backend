-- Add up migration script here
ALTER TABLE indexed_trades 
    ALTER COLUMN amount_sol TYPE NUMERIC(30, 2);