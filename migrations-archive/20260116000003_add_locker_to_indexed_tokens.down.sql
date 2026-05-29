-- Remove locker-related fields from indexed_tokens

ALTER TABLE indexed_tokens
DROP COLUMN IF EXISTS escrow_address;
