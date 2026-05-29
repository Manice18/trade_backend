-- Remove 'receive' from the trade_type check constraint
-- Only safe if no 'receive' records exist
--
-- This migration handles constraints with any name by finding the constraint
-- on the trade_type column dynamically.

DO $$
DECLARE
    constraint_name TEXT;
    receive_count INTEGER;
BEGIN
    -- Check if any receive records exist
    SELECT COUNT(*) INTO receive_count FROM trade_transactions WHERE trade_type = 'receive';

    IF receive_count > 0 THEN
        RAISE NOTICE 'Cannot remove receive trade type: % receive records exist', receive_count;
        RETURN;
    END IF;

    -- Find the check constraint on trade_type column (by definition, not name)
    SELECT c.conname
    INTO constraint_name
    FROM pg_constraint c
    JOIN pg_class t ON c.conrelid = t.oid
    JOIN pg_namespace n ON t.relnamespace = n.oid
    WHERE t.relname = 'trade_transactions'
      AND c.contype = 'c'  -- Check constraint
      AND pg_get_constraintdef(c.oid) LIKE '%trade_type%'
    LIMIT 1;

    -- Drop the existing constraint if found
    IF constraint_name IS NOT NULL THEN
        EXECUTE format('ALTER TABLE trade_transactions DROP CONSTRAINT %I', constraint_name);
        RAISE NOTICE 'Dropped constraint: %', constraint_name;
    END IF;

    -- Add the constraint without 'receive'
    ALTER TABLE trade_transactions ADD CONSTRAINT trade_transactions_trade_type_check
        CHECK (trade_type IN ('buy', 'sell', 'create', 'send'));

    RAISE NOTICE 'Restored trade_type constraint without receive';
END $$;

