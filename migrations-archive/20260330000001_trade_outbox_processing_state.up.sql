ALTER TABLE trade_outbox_v2
DROP CONSTRAINT IF EXISTS trade_outbox_v2_status_check;

ALTER TABLE trade_outbox_v2
ADD CONSTRAINT trade_outbox_v2_status_check
CHECK (status IN ('pending', 'processing', 'published', 'failed'));
