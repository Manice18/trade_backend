CREATE TABLE username_changes (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    old_username VARCHAR(50),
    new_username VARCHAR(50),
    changed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_username_changes_user_id ON username_changes(user_id);
CREATE INDEX idx_username_changes_changed_at ON username_changes(changed_at DESC);
