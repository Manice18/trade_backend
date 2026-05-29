ALTER TABLE streams
DROP COLUMN IF EXISTS stream_focus_token_mint,
DROP COLUMN IF EXISTS stream_tags,
DROP COLUMN IF EXISTS content_classification;

DROP TABLE IF EXISTS stream_tag_options;
