-- Drop indexes
DROP INDEX IF EXISTS idx_sticker_purchases_buyer_user_id;
DROP INDEX IF EXISTS idx_sticker_purchases_collection_id;
DROP INDEX IF EXISTS idx_sticker_collections_address;
DROP INDEX IF EXISTS idx_sticker_collections_gift_vault_id;
DROP INDEX IF EXISTS idx_gift_vaults_address;
DROP INDEX IF EXISTS idx_gift_vaults_user_id;

-- Drop tables
DROP TABLE IF EXISTS sticker_purchases;
DROP TABLE IF EXISTS sticker_collections;
DROP TABLE IF EXISTS gift_vaults;
