CREATE INDEX IF NOT EXISTS idx_trade_orders_v2_user_order
    ON trade_orders_v2(user_id, order_id);

CREATE INDEX IF NOT EXISTS idx_trade_outbox_v2_order_id_id
    ON trade_outbox_v2(order_id, id);
