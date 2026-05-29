-- Revert amount_in/amount_out precision to previous definition.

ALTER TABLE trade_transactions
    ALTER COLUMN amount_in TYPE NUMERIC(20, 9),
    ALTER COLUMN amount_out TYPE NUMERIC(20, 9);

