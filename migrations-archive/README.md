# Archived SQL migrations

Migrations through `20260402000001_add_browse_home_tokens` were squashed on 2026-04-05.

- **Do not delete** this directory if you need to audit schema history or debug upgrades from older deployments.
- **Do not re-add** these files to `migrations/`; that would break databases that already recorded the squash marker `20260405000001`.
- New schema changes: add files under `migrations/` with `make migrate-new NAME=...`.

Fresh database setup:

1. `init-db/01-schema.sql` (Docker first boot or `deploy/scripts/bootstrap-schema-if-empty.sh`)
2. `sqlx migrate run` (applies `20260405000001_trade_baseline` marker and any newer migrations)
