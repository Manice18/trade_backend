-- Drop wallet_challenges table (no longer needed with Privy auth)
-- Privy handles all authentication, no need for challenge/signature flow

DROP TABLE IF EXISTS wallet_challenges;
