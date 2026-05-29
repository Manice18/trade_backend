-- Create gift_vaults table to track user gift vaults
CREATE TABLE IF NOT EXISTS gift_vaults (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    gift_vault_address VARCHAR(44) NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT gift_vaults_user_id_unique UNIQUE (user_id)
);

-- Create sticker_collections table to track sticker collections
CREATE TABLE IF NOT EXISTS sticker_collections (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    gift_vault_id UUID NOT NULL REFERENCES gift_vaults(id) ON DELETE CASCADE,
    sticker_collection_address VARCHAR(44) NOT NULL UNIQUE,
    mint_address VARCHAR(44) NOT NULL,
    name VARCHAR(255) NOT NULL,
    symbol VARCHAR(50) NOT NULL,
    uri TEXT,
    total_supply BIGINT NOT NULL,
    price BIGINT NOT NULL,
    is_one_time_use BOOLEAN NOT NULL DEFAULT FALSE,
    is_private_stream BOOLEAN NOT NULL DEFAULT FALSE,
    collection_count BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Create sticker_purchases table to track sticker purchases
CREATE TABLE IF NOT EXISTS sticker_purchases (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    sticker_collection_id UUID NOT NULL REFERENCES sticker_collections(id) ON DELETE CASCADE,
    buyer_user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    amount BIGINT NOT NULL,
    transaction_signature VARCHAR(88) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Create indexes
CREATE INDEX IF NOT EXISTS idx_gift_vaults_user_id ON gift_vaults(user_id);
CREATE INDEX IF NOT EXISTS idx_gift_vaults_address ON gift_vaults(gift_vault_address);
CREATE INDEX IF NOT EXISTS idx_sticker_collections_gift_vault_id ON sticker_collections(gift_vault_id);
CREATE INDEX IF NOT EXISTS idx_sticker_collections_address ON sticker_collections(sticker_collection_address);
CREATE INDEX IF NOT EXISTS idx_sticker_purchases_collection_id ON sticker_purchases(sticker_collection_id);
CREATE INDEX IF NOT EXISTS idx_sticker_purchases_buyer_user_id ON sticker_purchases(buyer_user_id);
