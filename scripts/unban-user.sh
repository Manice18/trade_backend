#!/bin/bash

# Unban a user by ID in the database.
# Usage:
#   ./scripts/unban-user.sh <user_id> [--env staging|production]
#
# Notes:
# - Requires a DB connection (for staging, use ./scripts/staging-tunnel.sh --background)
# - Uses AWS Secrets Manager to fetch the DB password unless PGPASSWORD is set

set -euo pipefail

ENVIRONMENT="${ENVIRONMENT:-staging}"
DB_HOST="${DB_HOST:-localhost}"
DB_PORT="${DB_PORT:-5434}"
DB_NAME="${DB_NAME:-streamfun}"
DB_USER="${DB_USER:-streamfun_admin}"
USER_ID=""

usage() {
  cat << EOF
Unban a user by ID.

Usage:
  $0 <user_id> [--env staging|production] [--host HOST] [--port PORT] [--db DB] [--db-user USER]

Environment Variables:
  ENVIRONMENT   Default environment (staging|production). Default: staging
  DB_HOST       Database host (default: localhost)
  DB_PORT       Database port (default: 5434)
  DB_NAME       Database name (default: streamfun)
  DB_USER       Database user (default: streamfun_admin)
  PGPASSWORD    Database password (overrides AWS Secrets Manager)

Examples:
  ./scripts/staging-tunnel.sh --background
  $0 db64d31e-04ee-4f60-b09e-8342979f749c --env staging
EOF
}

get_db_password() {
  if [ -n "${PGPASSWORD:-}" ]; then
    echo "$PGPASSWORD"
    return 0
  fi

  if ! command -v aws >/dev/null 2>&1; then
    echo "Error: aws CLI not found and PGPASSWORD not set." >&2
    exit 1
  fi

  aws secretsmanager get-secret-value \
    --secret-id "streamfun/${ENVIRONMENT}/db-password" \
    --query SecretString \
    --output text 2>/dev/null
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --env)
      ENVIRONMENT="$2"
      shift 2
      ;;
    --host)
      DB_HOST="$2"
      shift 2
      ;;
    --port)
      DB_PORT="$2"
      shift 2
      ;;
    --db)
      DB_NAME="$2"
      shift 2
      ;;
    --db-user)
      DB_USER="$2"
      shift 2
      ;;
    --help|-h)
      usage
      exit 0
      ;;
    *)
      if [ -z "$USER_ID" ]; then
        USER_ID="$1"
        shift
      else
        echo "Error: Unknown argument '$1'" >&2
        usage
        exit 1
      fi
      ;;
  esac
done

if [ -z "$USER_ID" ]; then
  echo "Error: user_id is required." >&2
  usage
  exit 1
fi

if ! [[ "$USER_ID" =~ ^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$ ]]; then
  echo "Error: Invalid user_id format. Expected UUID." >&2
  exit 1
fi

DB_PASSWORD="$(get_db_password)"
if [ -z "$DB_PASSWORD" ]; then
  echo "Error: Could not get database password." >&2
  exit 1
fi

RESULT=$(
  PGPASSWORD="$DB_PASSWORD" psql \
    -h "$DB_HOST" \
    -p "$DB_PORT" \
    -U "$DB_USER" \
    -d "$DB_NAME" \
    -v ON_ERROR_STOP=1 \
    -t -A \
    -c "UPDATE users SET is_banned=false, ban_reason=NULL, banned_at=NULL, banned_until=NULL WHERE id='${USER_ID}' RETURNING id, username, is_banned, banned_until;"
)

if [ -z "$RESULT" ]; then
  echo "No user found with id: $USER_ID" >&2
  exit 1
fi

echo "Unbanned user:"
echo "$RESULT" | awk -F'|' '{printf "  id: %s\n  username: %s\n  is_banned: %s\n  banned_until: %s\n", $1, $2, $3, ($4 == \"\" ? \"<null>\" : $4)}'
