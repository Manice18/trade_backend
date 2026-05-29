-- Rollback viewer_count_history table creation

DROP INDEX IF EXISTS idx_viewer_count_history_recorded_at;
DROP INDEX IF EXISTS idx_viewer_count_history_stream;
DROP TABLE IF EXISTS viewer_count_history;
