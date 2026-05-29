CREATE TABLE IF NOT EXISTS token_migrations (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    token_mint VARCHAR(44) NOT NULL,
    threshold_value NUMERIC(20, 9) NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'processing', 'completed', 'failed')),
    migration_metadata_signature VARCHAR(88),
    migration_signature VARCHAR(88),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Indexes for performance
CREATE INDEX IF NOT EXISTS idx_migrations_token_mint ON token_migrations(token_mint);
CREATE INDEX IF NOT EXISTS idx_migrations_status ON token_migrations(status);
CREATE INDEX IF NOT EXISTS idx_migrations_created_at ON token_migrations(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_migrations_token_status ON token_migrations(token_mint, status);

COMMENT ON TABLE token_migrations IS 'Tracks token token_migrations triggered by threshold conditions';
COMMENT ON COLUMN token_migrations.token_mint IS 'Solana token mint address';
COMMENT ON COLUMN token_migrations.threshold_value IS 'Value that triggered the migration';
COMMENT ON COLUMN token_migrations.status IS 'Current status of the migration';
COMMENT ON COLUMN token_migrations.migration_metadata_signature IS 'Solana transaction signature of the migration metadata instruction';
COMMENT ON COLUMN token_migrations.migration_signature IS 'Solana transaction signature of the migration instruction';

