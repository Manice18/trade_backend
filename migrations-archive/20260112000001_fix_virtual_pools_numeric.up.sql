-- Fix numeric overflow for virtual pool reserves
-- The token reserve can be up to 10^15 (1 quadrillion), needs more digits

ALTER TABLE virtual_pools
    ALTER COLUMN initial_virtual_sol_reserve TYPE NUMERIC(30, 9),
    ALTER COLUMN initial_virtual_token_reserve TYPE NUMERIC(30, 9);
