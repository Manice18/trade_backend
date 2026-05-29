CREATE TABLE trade_orders_v2 (
    order_id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    idempotency_key TEXT,
    token_mint VARCHAR(44) NOT NULL,
    side VARCHAR(10) NOT NULL CHECK (side IN ('buy', 'sell')),
    amount_in NUMERIC(30, 0) NOT NULL,
    minimum_out NUMERIC(30, 0) NOT NULL,
    status VARCHAR(20) NOT NULL CHECK (status IN ('queued', 'pending', 'confirmed', 'failed')),
    lifecycle_seq BIGINT NOT NULL,
    signature VARCHAR(88),
    adapter VARCHAR(32) NOT NULL,
    provider VARCHAR(32) NOT NULL,
    quote_id TEXT,
    route_fingerprint TEXT,
    valid_until_ms BIGINT,
    fee_breakdown JSONB NOT NULL DEFAULT '{}'::jsonb,
    execution_constraints JSONB NOT NULL DEFAULT '{}'::jsonb,
    policy_snapshot JSONB NOT NULL DEFAULT '{}'::jsonb,
    error_class VARCHAR(64),
    retryable BOOLEAN,
    unsupported_reason VARCHAR(128),
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    confirmed_at TIMESTAMPTZ
);

CREATE UNIQUE INDEX idx_trade_orders_v2_user_idem
    ON trade_orders_v2(user_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX idx_trade_orders_v2_user_created
    ON trade_orders_v2(user_id, created_at DESC);

CREATE INDEX idx_trade_orders_v2_status
    ON trade_orders_v2(status, updated_at DESC);

CREATE INDEX idx_trade_orders_v2_signature
    ON trade_orders_v2(signature)
    WHERE signature IS NOT NULL;

CREATE TABLE trade_order_events_v2 (
    event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id UUID NOT NULL REFERENCES trade_orders_v2(order_id) ON DELETE CASCADE,
    lifecycle_seq BIGINT NOT NULL,
    from_status VARCHAR(20),
    to_status VARCHAR(20) NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    adapter VARCHAR(32) NOT NULL,
    provider VARCHAR(32) NOT NULL,
    quote_id TEXT,
    route_fingerprint TEXT,
    error_class VARCHAR(64),
    retryable BOOLEAN,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(order_id, lifecycle_seq)
);

CREATE INDEX idx_trade_order_events_v2_order_seq
    ON trade_order_events_v2(order_id, lifecycle_seq);

CREATE INDEX idx_trade_order_events_v2_created
    ON trade_order_events_v2(created_at DESC);

CREATE TABLE trade_outbox_v2 (
    id BIGSERIAL PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES trade_orders_v2(order_id) ON DELETE CASCADE,
    event_id UUID NOT NULL REFERENCES trade_order_events_v2(event_id) ON DELETE CASCADE,
    topic VARCHAR(128) NOT NULL,
    payload JSONB NOT NULL,
    status VARCHAR(20) NOT NULL CHECK (status IN ('pending', 'published', 'failed')) DEFAULT 'pending',
    publish_attempts INT NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ
);

CREATE INDEX idx_trade_outbox_v2_status_due
    ON trade_outbox_v2(status, next_attempt_at, id);

CREATE TABLE token_policy (
    mint VARCHAR(44) PRIMARY KEY,
    symbol TEXT,
    name TEXT,
    decimals SMALLINT,
    image_url TEXT,
    tradability_status VARCHAR(20) NOT NULL CHECK (tradability_status IN ('active', 'restricted', 'quarantined', 'blocked')),
    unsupported_reason VARCHAR(128),
    risk_flags JSONB NOT NULL DEFAULT '[]'::jsonb,
    provider_flags JSONB NOT NULL DEFAULT '{}'::jsonb,
    is_hot BOOLEAN NOT NULL DEFAULT FALSE,
    source VARCHAR(32) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_token_policy_status
    ON token_policy(tradability_status);

CREATE INDEX idx_token_policy_hot
    ON token_policy(is_hot, updated_at DESC);
