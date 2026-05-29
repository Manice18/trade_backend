-- Revert numeric column sizes (may cause data loss if large values exist)
ALTER TABLE virtual_pools
    ALTER COLUMN initial_virtual_sol_reserve TYPE NUMERIC(20, 9),
    ALTER COLUMN initial_virtual_token_reserve TYPE NUMERIC(20, 9);
