#!/bin/bash

# Generate JWT tokens for testing against staging/local environments
# Usage:
#   ./scripts/generate-jwt.sh <user_id>
#   ./scripts/generate-jwt.sh --list   # List users with server wallets
#   ./scripts/generate-jwt.sh --help

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Configuration
JWT_EXPIRY_HOURS=${JWT_EXPIRY_HOURS:-24}
DB_HOST=${DB_HOST:-localhost}
DB_PORT=${DB_PORT:-5434}
DB_NAME=${DB_NAME:-streamfun}
DB_USER=${DB_USER:-streamfun_admin}

# Get database password from AWS or environment
get_db_password() {
  if [ -n "$PGPASSWORD" ]; then
    echo "$PGPASSWORD"
  else
    aws secretsmanager get-secret-value --secret-id "streamfun/staging/db-password" --query SecretString --output text 2>/dev/null
  fi
}

# Get JWT secret from AWS or environment
get_jwt_secret() {
  if [ -n "$JWT_SECRET" ]; then
    echo "$JWT_SECRET"
  else
    aws secretsmanager get-secret-value --secret-id "streamfun/staging/jwt-secret" --query SecretString --output text 2>/dev/null
  fi
}

# List users with server wallets
list_users() {
  local db_password
  db_password=$(get_db_password)

  if [ -z "$db_password" ]; then
    echo "Error: Could not get database password" >&2
    exit 1
  fi

  echo "Users with server wallets (can use for trading tests):"
  echo "------------------------------------------------------"
  PGPASSWORD="$db_password" psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" -t -A -c "
    SELECT
      id || '|' || username || '|' || COALESCE(server_wallet_address, 'N/A')
    FROM users
    WHERE server_wallet_id IS NOT NULL
    ORDER BY created_at DESC
    LIMIT 10;
  " 2>/dev/null | while IFS='|' read -r id username wallet; do
    printf "%-40s %-20s %s\n" "$id" "$username" "$wallet"
  done
}

# Generate JWT using Python (cross-platform)
generate_jwt_python() {
  local user_id="$1"
  local jwt_secret="$2"
  local expiry_hours="$3"

  python3 << EOF
import json
import base64
import hmac
import hashlib
import time

def base64url_encode(data):
    return base64.urlsafe_b64encode(data).rstrip(b'=').decode('utf-8')

user_id = "$user_id"
secret = "$jwt_secret"
expiry_hours = $expiry_hours

now = int(time.time())
exp = now + (expiry_hours * 3600)

header = {"alg": "HS256", "typ": "JWT"}
payload = {"sub": user_id, "exp": exp, "iat": now}

header_b64 = base64url_encode(json.dumps(header, separators=(',', ':')).encode())
payload_b64 = base64url_encode(json.dumps(payload, separators=(',', ':')).encode())

message = f"{header_b64}.{payload_b64}"
signature = hmac.new(
    secret.encode(),
    message.encode(),
    hashlib.sha256
).digest()
signature_b64 = base64url_encode(signature)

print(f"{header_b64}.{payload_b64}.{signature_b64}")
EOF
}

# Generate JWT using Node.js (if available)
generate_jwt_node() {
  local user_id="$1"
  local jwt_secret="$2"
  local expiry_hours="$3"

  node << EOF
const crypto = require('crypto');

function base64urlEncode(data) {
  return Buffer.from(data).toString('base64')
    .replace(/\+/g, '-')
    .replace(/\//g, '_')
    .replace(/=/g, '');
}

const userId = '$user_id';
const secret = '$jwt_secret';
const expiryHours = $expiry_hours;

const now = Math.floor(Date.now() / 1000);
const exp = now + (expiryHours * 3600);

const header = { alg: 'HS256', typ: 'JWT' };
const payload = { sub: userId, exp: exp, iat: now };

const headerB64 = base64urlEncode(JSON.stringify(header));
const payloadB64 = base64urlEncode(JSON.stringify(payload));

const message = headerB64 + '.' + payloadB64;
const signature = crypto.createHmac('sha256', secret)
  .update(message)
  .digest();
const signatureB64 = base64urlEncode(signature);

console.log(message + '.' + signatureB64);
EOF
}

# Show help
show_help() {
  cat << EOF
Generate JWT tokens for testing against staging environments.

Usage:
  $0 <user_id>                  Generate JWT for a specific user ID
  $0 --list                     List users with server wallets
  $0 --help                     Show this help message

Prerequisites:
  - SSH tunnel to staging RDS (run scripts/staging-tunnel.sh --background first)
  - AWS credentials configured (for fetching secrets)

Environment Variables:
  JWT_SECRET         Override JWT secret (instead of fetching from AWS)
  JWT_EXPIRY_HOURS   Token expiry in hours (default: 24)
  PGPASSWORD         Database password (instead of fetching from AWS)
  DB_HOST            Database host (default: localhost)
  DB_PORT            Database port (default: 5434)

Examples:
  # List available users
  $0 --list

  # Generate token for a user
  $0 c770be3c-b5af-4962-b60c-a5eaa03b4081

  # Use the token
  export AUTH_TOKEN=\$($0 c770be3c-b5af-4962-b60c-a5eaa03b4081)
  curl -H "Authorization: Bearer \$AUTH_TOKEN" https://api-staging.stream.fun/api/v1/auth/me
EOF
}

# Main
main() {
  case "${1:-}" in
    --list|-l)
      list_users
      exit 0
      ;;
    --help|-h)
      show_help
      exit 0
      ;;
    "")
      echo "Error: User ID required" >&2
      echo "Usage: $0 <user_id> or $0 --list" >&2
      exit 1
      ;;
  esac

  local user_id="$1"

  # Validate user_id format (UUID)
  if ! [[ "$user_id" =~ ^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$ ]]; then
    echo "Error: Invalid user_id format. Expected UUID." >&2
    exit 1
  fi

  # Get JWT secret
  local jwt_secret
  jwt_secret=$(get_jwt_secret)

  if [ -z "$jwt_secret" ]; then
    echo "Error: Could not get JWT secret. Ensure AWS credentials are configured." >&2
    exit 1
  fi

  # Generate JWT (prefer Python, fall back to Node)
  if command -v python3 &> /dev/null; then
    generate_jwt_python "$user_id" "$jwt_secret" "$JWT_EXPIRY_HOURS"
  elif command -v node &> /dev/null; then
    generate_jwt_node "$user_id" "$jwt_secret" "$JWT_EXPIRY_HOURS"
  else
    echo "Error: Neither python3 nor node available for JWT generation" >&2
    exit 1
  fi
}

main "$@"
