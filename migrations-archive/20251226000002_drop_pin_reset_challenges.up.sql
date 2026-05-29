-- Drop pin_reset_challenges table (no longer needed with forgot PIN flow)
-- The wallet signature reset flow has been replaced by forgot PIN + re-authentication

DROP TABLE IF EXISTS pin_reset_challenges;
