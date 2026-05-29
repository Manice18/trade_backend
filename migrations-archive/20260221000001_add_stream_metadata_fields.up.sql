-- Stream metadata fields for mobile (title, stream_focus_token_mint, category, stream_tags, content_classification)
ALTER TABLE streams
ADD COLUMN IF NOT EXISTS stream_focus_token_mint VARCHAR(44),
ADD COLUMN IF NOT EXISTS stream_tags TEXT[] NOT NULL DEFAULT '{}',
ADD COLUMN IF NOT EXISTS content_classification VARCHAR(100);

COMMENT ON COLUMN streams.stream_focus_token_mint IS 'Token mint selected for stream focus / display (creator-owned)';
COMMENT ON COLUMN streams.stream_tags IS 'Selected tag values from backend-provided list';
COMMENT ON COLUMN streams.content_classification IS 'Content classification string selected by creator';

-- Backend-provided selectable tag list for Add Tags page
CREATE TABLE IF NOT EXISTS stream_tag_options (
    value TEXT PRIMARY KEY,
    sort_order INT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE stream_tag_options IS 'Selectable tag list for stream_tags; frontend submits selected values';

-- Seed default tag options (can be extended via admin or later migration)
INSERT INTO stream_tag_options (value, sort_order) VALUES
    ('Crypto', 1),
    ('Education', 2),
    ('Entertainment', 3),
    ('Gaming', 4),
    ('Music', 5),
    ('Art', 6),
    ('DeFi', 7),
    ('NFT', 8),
    ('Memecoin', 9),
    ('AMA', 10)
ON CONFLICT (value) DO NOTHING;
