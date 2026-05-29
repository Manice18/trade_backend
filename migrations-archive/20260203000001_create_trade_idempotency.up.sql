CREATE TABLE trade_idempotency (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    idempotency_key TEXT NOT NULL,
    request_type TEXT NOT NULL,
    status TEXT NOT NULL, -- in_progress | pending | confirmed | failed
    signature VARCHAR(88),
    response_json JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL
);

CREATE UNIQUE INDEX idx_trade_idempotency_user_key
    ON trade_idempotency(user_id, idempotency_key);

CREATE INDEX idx_trade_idempotency_signature
    ON trade_idempotency(signature);

CREATE INDEX idx_trade_idempotency_expires_at
    ON trade_idempotency(expires_at);
