-- Rollback unique constraint from user_metrics
ALTER TABLE user_metrics
DROP CONSTRAINT IF EXISTS user_metrics_user_token_type_unique;
