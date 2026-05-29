-- Add Turnkey authentication support to users table

-- Add Turnkey columns
ALTER TABLE users ADD COLUMN turnkey_sub_org_id VARCHAR(255) UNIQUE;
ALTER TABLE users ADD COLUMN turnkey_user_id VARCHAR(255);
ALTER TABLE users ADD COLUMN turnkey_wallet_id VARCHAR(255);
ALTER TABLE users ADD COLUMN auth_method VARCHAR(20) NOT NULL DEFAULT 'password';

-- Create index for Turnkey sub-org lookup
CREATE INDEX idx_users_turnkey_sub_org ON users(turnkey_sub_org_id);
CREATE INDEX idx_users_auth_method ON users(auth_method);

-- Update existing nullable columns to support Turnkey-only users
-- Email and password_hash are already nullable, so no changes needed

-- Add check constraint for auth methods
ALTER TABLE users ADD CONSTRAINT chk_auth_method 
    CHECK (auth_method IN (
        'password', 
        'oauth_google', 
        'oauth_apple', 
        'oauth_facebook',
        'oauth_twitter',
        'oauth_discord',
        'passkey', 
        'email_otp',
        'wallet_connect'
    ));

-- Ensure wallet_address is populated for Turnkey users
-- For existing users, wallet_address can remain NULL
-- For new Turnkey users, it will be auto-populated from Turnkey wallet creation
