#!/bin/bash
set -euo pipefail

ENVIRONMENT="${ENVIRONMENT:-staging}"
AWS_REGION="${AWS_REGION:-us-east-1}"
DB_TUNNEL_PORT="${DB_TUNNEL_PORT:-5434}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

cleanup() {
  "${SCRIPT_DIR}/staging-tunnel.sh" --stop --port "${DB_TUNNEL_PORT}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "Starting staging RDS tunnel on port ${DB_TUNNEL_PORT}..."
"${SCRIPT_DIR}/staging-tunnel.sh" --background --port "${DB_TUNNEL_PORT}"

echo "Fetching database URL secret..."
DB_URL="$(aws secretsmanager get-secret-value \
  --secret-id "streamfun/${ENVIRONMENT}/database-url" \
  --region "${AWS_REGION}" \
  --query SecretString \
  --output text)"

echo "Fetching vanity keypair encryption key..."
ENC_KEY="$(aws secretsmanager get-secret-value \
  --secret-id "streamfun/${ENVIRONMENT}/vanity-keypair-encryption-key" \
  --region "${AWS_REGION}" \
  --query SecretString \
  --output text)"

LOCAL_DB_URL="$(
  DB_URL="${DB_URL}" DB_TUNNEL_PORT="${DB_TUNNEL_PORT}" python3 - <<'PY'
import os
import urllib.parse

url = os.environ["DB_URL"]
port = os.environ.get("DB_TUNNEL_PORT", "5434")
u = urllib.parse.urlparse(url)
user = urllib.parse.quote(u.username or "", safe="")
password = urllib.parse.quote(u.password or "", safe="")
host = "127.0.0.1"
netloc = f"{user}:{password}@{host}:{port}"
print(urllib.parse.urlunparse((u.scheme, netloc, u.path, u.params, u.query, u.fragment)))
PY
)"

echo "Running vanity keypair backfill..."
ENVIRONMENT="${ENVIRONMENT}" \
DATABASE_URL="${LOCAL_DB_URL}" \
VANITY_KEYPAIR_ENCRYPTION_KEY="${ENC_KEY}" \
cargo run -p db --bin vanity_keypair_backfill

echo "Backfill complete."
