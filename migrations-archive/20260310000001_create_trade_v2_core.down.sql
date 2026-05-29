DROP INDEX IF EXISTS idx_token_policy_hot;
DROP INDEX IF EXISTS idx_token_policy_status;
DROP TABLE IF EXISTS token_policy;

DROP INDEX IF EXISTS idx_trade_outbox_v2_status_due;
DROP TABLE IF EXISTS trade_outbox_v2;

DROP INDEX IF EXISTS idx_trade_order_events_v2_created;
DROP INDEX IF EXISTS idx_trade_order_events_v2_order_seq;
DROP TABLE IF EXISTS trade_order_events_v2;

DROP INDEX IF EXISTS idx_trade_orders_v2_signature;
DROP INDEX IF EXISTS idx_trade_orders_v2_status;
DROP INDEX IF EXISTS idx_trade_orders_v2_user_created;
DROP INDEX IF EXISTS idx_trade_orders_v2_user_idem;
DROP TABLE IF EXISTS trade_orders_v2;
