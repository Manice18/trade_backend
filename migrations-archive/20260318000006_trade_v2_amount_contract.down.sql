ALTER TABLE trade_orders_v2
    DROP COLUMN IF EXISTS quote_asset_decimals,
    DROP COLUMN IF EXISTS token_decimals,
    DROP COLUMN IF EXISTS actual_out,
    DROP COLUMN IF EXISTS expected_out;
