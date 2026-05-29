-- Add locker-related fields to indexed_tokens
-- We currently only need to persist the escrow address derived for the locker.

ALTER TABLE indexed_tokens
ADD COLUMN IF NOT EXISTS escrow_address VARCHAR(44);
