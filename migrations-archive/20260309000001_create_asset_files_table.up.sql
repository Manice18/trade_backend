-- Asset file catalog for CDN-hosted frontend assets (gifts, future types).
CREATE TABLE asset_files (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    asset_type VARCHAR(64) NOT NULL,
    relative_path TEXT NOT NULL,
    s3_key TEXT NOT NULL,
    cdn_url TEXT NOT NULL,
    content_type VARCHAR(255) NOT NULL,
    size_bytes BIGINT NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    imported_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT asset_files_asset_type_relative_path_unique UNIQUE (asset_type, relative_path)
);

CREATE INDEX idx_asset_files_asset_type_active ON asset_files(asset_type, is_active);
CREATE INDEX idx_asset_files_asset_type ON asset_files(asset_type);
