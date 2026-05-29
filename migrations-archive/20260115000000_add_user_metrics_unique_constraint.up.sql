-- Add unique constraint on user_metrics for ON CONFLICT support
-- Required by batch_writer.rs upsert queries

-- First deduplicate existing data by keeping only the row with max totals per group
DELETE FROM user_metrics a
USING (
    SELECT user_address, token_mint, transaction_type,
           MAX(ctid) as keep_ctid
    FROM user_metrics
    GROUP BY user_address, token_mint, transaction_type
    HAVING COUNT(*) > 1
) b
WHERE a.user_address = b.user_address
  AND a.token_mint = b.token_mint
  AND a.transaction_type = b.transaction_type
  AND a.ctid != b.keep_ctid;

-- Now add the unique constraint
ALTER TABLE user_metrics
ADD CONSTRAINT user_metrics_user_token_type_unique
UNIQUE (user_address, token_mint, transaction_type);
