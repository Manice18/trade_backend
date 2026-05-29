-- Remove recipient_address column
-- Only safe if no send records use it, or if we're OK losing that data

DROP INDEX IF EXISTS idx_trade_transactions_recipient_address;
ALTER TABLE trade_transactions DROP COLUMN IF EXISTS recipient_address;
