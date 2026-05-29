-- Code Generation System Migration
-- Supports two code types: platform (user registration) and stream (streaming access)

-- =============================================================================
-- 1. CODES TABLE
-- =============================================================================
CREATE TABLE codes (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    code VARCHAR(12) UNIQUE NOT NULL,
    code_type VARCHAR(20) NOT NULL CHECK (code_type IN ('platform', 'stream')),

    -- Platform code specific: tracks usage limits
    max_usages INTEGER,              -- NULL for stream codes (infinite uses)
    current_usages INTEGER NOT NULL DEFAULT 0,

    -- Metadata
    description TEXT,                -- Optional admin note
    expires_at TIMESTAMPTZ,          -- Optional expiration date
    is_active BOOLEAN NOT NULL DEFAULT TRUE,

    -- Audit fields
    created_by UUID REFERENCES users(id) ON DELETE SET NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- =============================================================================
-- 2. ADD COLUMNS TO USERS TABLE
-- =============================================================================
-- Track which platform code was used during registration
ALTER TABLE users ADD COLUMN IF NOT EXISTS platform_code_id UUID REFERENCES codes(id) ON DELETE SET NULL;

-- Admin flag for admin-only endpoints
ALTER TABLE users ADD COLUMN IF NOT EXISTS is_admin BOOLEAN NOT NULL DEFAULT FALSE;

-- =============================================================================
-- 3. ADD STREAM_CODE TO STREAMS TABLE
-- =============================================================================
-- Track which stream code was used for a stream (for cleanup on stream end)
ALTER TABLE streams ADD COLUMN IF NOT EXISTS stream_code VARCHAR(12);

-- =============================================================================
-- 4. INDEXES
-- =============================================================================
-- Fast lookup by code value (case-insensitive queries will use UPPER())
CREATE UNIQUE INDEX idx_codes_code ON codes(code);

-- Active codes lookup by type
CREATE INDEX idx_codes_type_active ON codes(code_type, is_active) WHERE is_active = true;

-- Track which codes were used for registration
CREATE INDEX idx_users_platform_code ON users(platform_code_id) WHERE platform_code_id IS NOT NULL;

-- Track which streams used which codes
CREATE INDEX idx_streams_stream_code ON streams(stream_code) WHERE stream_code IS NOT NULL;

-- =============================================================================
-- 5. UPDATED_AT TRIGGER
-- =============================================================================
CREATE TRIGGER update_codes_updated_at
    BEFORE UPDATE ON codes
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
