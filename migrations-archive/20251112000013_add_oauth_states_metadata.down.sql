-- Drop the metadata column and its index
DROP INDEX IF EXISTS idx_oauth_states_metadata;

ALTER TABLE oauth_states
DROP COLUMN IF EXISTS metadata;
