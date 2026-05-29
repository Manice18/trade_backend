-- Widen amount_in/amount_out precision to safely store large lamport values
-- for SOL and SPL tokens emitted by the wallet indexer.

ALTER TABLE trade_transactions
    ALTER COLUMN amount_in TYPE NUMERIC(30, 9),
    ALTER COLUMN amount_out TYPE NUMERIC(30, 9);

