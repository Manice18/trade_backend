-- Add stream_tokens table for optional token metadata associated with streams
-- This table has a 1:1 relationship with streams (stream_id is primary key)
-- Token metadata is stored when stream is created, tokenmint is filled when token is actually minted

CREATE TABLE stream_tokens (
    stream_id UUID PRIMARY KEY REFERENCES streams(id) ON DELETE CASCADE,
    token_name VARCHAR(100),
    token_description TEXT,
    token_category VARCHAR(100),
    tokenmint VARCHAR(44),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT stream_tokens_token_name_length CHECK (LENGTH(token_name) <= 100),
    CONSTRAINT stream_tokens_token_category_length CHECK (LENGTH(token_category) <= 100),
    CONSTRAINT stream_tokens_tokenmint_length CHECK (LENGTH(tokenmint) <= 44)
);

-- Index for looking up stream tokens by mint address
CREATE INDEX idx_stream_tokens_tokenmint ON stream_tokens(tokenmint) WHERE tokenmint IS NOT NULL;

-- Index for looking up tokens by category
CREATE INDEX idx_stream_tokens_category ON stream_tokens(token_category) WHERE token_category IS NOT NULL;
