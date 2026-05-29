-- Create gift_transactions table for regular gift events

CREATE TABLE gift_transactions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    sender_user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    recipient_user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    stream_id UUID NOT NULL REFERENCES streams(id) ON DELETE CASCADE,
    gift_id VARCHAR(64) NOT NULL,
    quantity INTEGER NOT NULL DEFAULT 1,
    total_cost_sol NUMERIC(20, 9) NOT NULL,
    currency VARCHAR(10) NOT NULL DEFAULT 'SOL',
    message TEXT,
    combo_count INTEGER NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Indexes for efficient queries
CREATE INDEX idx_gift_transactions_stream_id ON gift_transactions(stream_id, created_at DESC);
CREATE INDEX idx_gift_transactions_sender ON gift_transactions(sender_user_id, created_at DESC);
CREATE INDEX idx_gift_transactions_recipient ON gift_transactions(recipient_user_id, created_at DESC);
CREATE INDEX idx_gift_transactions_stream_sender ON gift_transactions(stream_id, sender_user_id);
