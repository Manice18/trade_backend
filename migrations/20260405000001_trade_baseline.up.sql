-- Squash marker for databases that already applied migrations through 20260402000001.
-- Fresh databases load the full schema from init-db/01-schema.sql (Docker) or
-- deploy/scripts/bootstrap-schema-if-empty.sh before sqlx migrate run.
SELECT 1;
