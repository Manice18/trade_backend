-- Add metadata column to store Turnkey request IDs and other OAuth flow data
ALTER TABLE oauth_states
ADD COLUMN metadata JSONB DEFAULT NULL;

-- Create index for faster metadata queries
CREATE INDEX idx_oauth_states_metadata ON oauth_states USING GIN (metadata);
