DROP TABLE IF EXISTS passkey_registrations;

ALTER TABLE passkey_challenges
    DROP COLUMN IF EXISTS user_id,
    DROP COLUMN IF EXISTS request_options,
    DROP COLUMN IF EXISTS auth_state,
    DROP COLUMN IF EXISTS purpose;

ALTER TABLE passkey_credentials
    DROP COLUMN IF EXISTS credential,
    DROP COLUMN IF EXISTS user_handle,
    DROP COLUMN IF EXISTS backup_eligible,
    DROP COLUMN IF EXISTS backup_state,
    DROP COLUMN IF EXISTS user_verified,
    DROP COLUMN IF EXISTS attestation_format,
    DROP COLUMN IF EXISTS attestation_metadata,
    DROP COLUMN IF EXISTS registration_policy;
