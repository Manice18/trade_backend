-- Add 'receive' to the trade_type check constraint for trade_transactions table
-- This enables tracking incoming transfers alongside buy/sell/create/send trades
--
-- This migration handles constraints with any name by finding the constraint
-- on the trade_type column dynamically.

DO $$
DECLARE
    constraint_name TEXT;
    constraint_def TEXT;
BEGIN
    -- Find the check constraint on trade_type column (by definition, not name)
    SELECT c.conname, pg_get_constraintdef(c.oid)
    INTO constraint_name, constraint_def
    FROM pg_constraint c
    JOIN pg_class t ON c.conrelid = t.oid
    JOIN pg_namespace n ON t.relnamespace = n.oid
    WHERE t.relname = 'trade_transactions'
      AND c.contype = 'c'  -- Check constraint
      AND pg_get_constraintdef(c.oid) LIKE '%trade_type%'
    LIMIT 1;

    -- If constraint exists and already has 'receive', we're done
    IF constraint_def IS NOT NULL AND constraint_def LIKE '%receive%' THEN
        RAISE NOTICE 'trade_type constraint already includes receive - no changes needed';
        RETURN;
    END IF;

    -- Drop the existing constraint if found
    IF constraint_name IS NOT NULL THEN
        EXECUTE format('ALTER TABLE trade_transactions DROP CONSTRAINT %I', constraint_name);
        RAISE NOTICE 'Dropped constraint: %', constraint_name;
    END IF;

    -- Add the new constraint with 'receive' included
    ALTER TABLE trade_transactions ADD CONSTRAINT trade_transactions_trade_type_check
        CHECK (trade_type IN ('buy', 'sell', 'create', 'send', 'receive'));

    RAISE NOTICE 'Added trade_type constraint with receive support';
END $$;

