-- Drop viewer_sessions table and all related objects

DROP INDEX IF EXISTS idx_viewer_sessions_created_at;
DROP INDEX IF EXISTS idx_viewer_sessions_user;
DROP INDEX IF EXISTS idx_viewer_sessions_stream;
DROP TABLE IF EXISTS viewer_sessions;
