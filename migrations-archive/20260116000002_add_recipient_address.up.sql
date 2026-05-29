-- Add recipient_address column for token send operations
-- This stores the destination wallet for 'send' trade types,
-- avoiding misuse of pool_address which should remain the trading pool

ALTER TABLE trade_transactions
ADD COLUMN IF NOT EXISTS recipient_address VARCHAR(64);

-- Add index for efficient lookups by recipient
CREATE INDEX IF NOT EXISTS idx_trade_transactions_recipient_address
ON trade_transactions(recipient_address)
WHERE recipient_address IS NOT NULL;

COMMENT ON COLUMN trade_transactions.recipient_address IS 'Destination wallet address for send operations';
