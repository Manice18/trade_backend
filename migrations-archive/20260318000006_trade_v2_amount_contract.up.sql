ALTER TABLE trade_orders_v2
    ADD COLUMN expected_out NUMERIC(30, 0),
    ADD COLUMN actual_out NUMERIC(30, 0),
    ADD COLUMN token_decimals SMALLINT,
    ADD COLUMN quote_asset_decimals SMALLINT NOT NULL DEFAULT 9;

UPDATE trade_orders_v2
SET expected_out = minimum_out
WHERE expected_out IS NULL;

UPDATE trade_orders_v2
SET token_decimals = COALESCE((policy_snapshot->>'decimals')::smallint, 6)
WHERE token_decimals IS NULL;
