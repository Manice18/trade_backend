#!/bin/bash
# Load init-db/01-schema.sql when the database has no application tables yet.
# Safe to run before every `sqlx migrate run` (no-op when schema already exists).
set -euo pipefail

if [ -z "${DATABASE_URL:-}" ]; then
  echo "DATABASE_URL is not set" >&2
  exit 1
fi

if ! command -v psql &> /dev/null; then
  echo "psql is required to bootstrap an empty database schema" >&2
  exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
SCHEMA_FILE="${ROOT_DIR}/init-db/01-schema.sql"

if [ ! -f "$SCHEMA_FILE" ]; then
  echo "Schema bootstrap file not found: $SCHEMA_FILE" >&2
  exit 1
fi

if psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -tAc \
  "SELECT 1 FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'users' LIMIT 1" \
  | grep -q 1; then
  echo "Schema already present (users table exists); skipping bootstrap"
  "${SCRIPT_DIR}/seed-dev-users.sh"
  exit 0
fi

echo "Empty database detected; applying ${SCHEMA_FILE}..."
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f "$SCHEMA_FILE"
echo "Schema bootstrap complete"
"${SCRIPT_DIR}/seed-dev-users.sh"
