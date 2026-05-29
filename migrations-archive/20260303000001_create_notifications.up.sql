-- Create user notifications table for in-app and push notifications
CREATE TABLE IF NOT EXISTS user_notifications (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    notification_type VARCHAR(50) NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    is_read BOOLEAN NOT NULL DEFAULT FALSE,
    deep_link TEXT,
    actor_user_id UUID REFERENCES users(id) ON DELETE SET NULL,
    metadata JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Restrict notification_type to known values
ALTER TABLE user_notifications
ADD CONSTRAINT user_notifications_type_check
CHECK (
    notification_type IN (
        'go_live',
        'token_event',
        'wallet_transaction',
        'account_update',
        'system_critical',
        'follow',
        'direct_message',
        'group_message'
    )
);

-- Indexes to support per-user feeds and unread queries
CREATE INDEX IF NOT EXISTS idx_user_notifications_user_created_at
    ON user_notifications (user_id, created_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_user_notifications_user_is_read_created_at
    ON user_notifications (user_id, is_read, created_at DESC, id DESC);

-- Device push tokens (FCM)
CREATE TABLE IF NOT EXISTS user_push_devices (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    token TEXT NOT NULL,
    platform VARCHAR(20) NOT NULL,
    token_type VARCHAR(20) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Ensure a token is only stored once per user
CREATE UNIQUE INDEX IF NOT EXISTS idx_user_push_devices_user_token
    ON user_push_devices (user_id, token);

-- Basic validation for platform and token_type
ALTER TABLE user_push_devices
ADD CONSTRAINT user_push_devices_platform_check
CHECK (platform IN ('ios', 'android'));

ALTER TABLE user_push_devices
ADD CONSTRAINT user_push_devices_token_type_check
CHECK (token_type IN ('fcm'));

-- Per-user notification settings for granular preferences
CREATE TABLE IF NOT EXISTS user_notification_settings (
    user_id UUID PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    follow BOOLEAN NOT NULL DEFAULT TRUE,
    token_event BOOLEAN NOT NULL DEFAULT TRUE,
    wallet_transaction BOOLEAN NOT NULL DEFAULT TRUE,
    account_update BOOLEAN NOT NULL DEFAULT TRUE,
    -- system_critical is intentionally always true and should not be user-toggleable
    system_critical BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE user_notification_settings IS 'Per-user notification channel preferences (excluding go_live which uses user_profiles.notification_preference)';
COMMENT ON COLUMN user_notification_settings.system_critical IS 'System-critical notifications are always enabled and should not be user-toggleable';

