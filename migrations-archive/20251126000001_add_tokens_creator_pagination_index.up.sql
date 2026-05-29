-- Composite index for paginated creator token queries
-- Supports: ORDER BY created_at DESC with creator_address filtering
CREATE INDEX idx_indexed_tokens_creator_created
    ON indexed_tokens(creator_address, created_at DESC, id);

COMMENT ON INDEX idx_indexed_tokens_creator_created IS
    'Supports efficient cursor-based pagination for tokens by creator';
