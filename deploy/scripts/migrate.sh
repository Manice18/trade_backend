#!/bin/bash
set -euo pipefail

ENVIRONMENT=${1:-dev}
AWS_REGION=${2:-us-east-1}

echo "Running database migrations for $ENVIRONMENT"

ensure_production_live_platform_code() {
  if ! command -v psql &> /dev/null; then
    echo "Error: psql is required to ensure the production LIVE platform code" >&2
    exit 1
  fi

  echo "Ensuring production platform code LIVE exists with 5000 max usages..."

  psql "$DATABASE_URL" -v ON_ERROR_STOP=1 <<'SQL'
DO $$
BEGIN
  IF EXISTS (
    SELECT 1
    FROM codes
    WHERE UPPER(code) = 'LIVE'
      AND code_type <> 'platform'
  ) THEN
    RAISE EXCEPTION 'Cannot upsert LIVE: existing code is not a platform code';
  END IF;

  INSERT INTO codes (code, code_type, max_usages, description, is_active)
  VALUES ('LIVE', 'platform', 5000, 'Production platform code', TRUE)
  ON CONFLICT (code) DO UPDATE
  SET
    max_usages = EXCLUDED.max_usages,
    is_active = TRUE,
    expires_at = NULL,
    description = COALESCE(codes.description, EXCLUDED.description),
    updated_at = NOW()
  WHERE codes.code_type = 'platform';
END $$;
SQL
}

DATABASE_URL=$(aws secretsmanager get-secret-value \
  --secret-id streamfun/$ENVIRONMENT/database-url \
  --query SecretString \
  --output text \
  --region $AWS_REGION)

export DATABASE_URL

if ! command -v sqlx &> /dev/null; then
    echo "Installing sqlx-cli..."
    cargo install sqlx-cli --no-default-features --features postgres
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
"${SCRIPT_DIR}/bootstrap-schema-if-empty.sh"

echo "Running migrations..."
sqlx migrate run --source migrations

if [ "$ENVIRONMENT" = "production" ]; then
  ensure_production_live_platform_code
fi

echo "Migrations complete"
