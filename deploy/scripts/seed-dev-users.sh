#!/bin/bash
# Ensure local dev seed users exist (idempotent; safe on every make start).
set -euo pipefail

if [ -z "${DATABASE_URL:-}" ]; then
  echo "DATABASE_URL is not set" >&2
  exit 1
fi

if ! command -v psql &> /dev/null; then
  echo "psql is required to seed dev users" >&2
  exit 1
fi

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
SEED_FILE="${ROOT_DIR}/init-db/02-seed_dev_users.sql"

if [ ! -f "$SEED_FILE" ]; then
  echo "Dev seed file not found: $SEED_FILE" >&2
  exit 1
fi

if ! psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -tAc \
  "SELECT 1 FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'users' LIMIT 1" \
  | grep -q 1; then
  echo "Users table not found; run 'make migrate' first" >&2
  exit 1
fi

psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f "$SEED_FILE" -q
echo "Dev users ready (streamer_dev, viewer_dev1, viewer_dev2)"
