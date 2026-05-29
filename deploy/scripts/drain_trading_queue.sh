#!/usr/bin/env bash
set -euo pipefail

# Emergency queue drain with backup and TTL.
# Usage:
#   REDIS_URL=redis://... ./deploy/scripts/drain_trading_queue.sh
# Optional:
#   QUEUE_KEY=jobs:jobs:trading BACKUP_TTL_SECS=86400 ./deploy/scripts/drain_trading_queue.sh

if [[ -z "${REDIS_URL:-}" ]]; then
  echo "REDIS_URL is required"
  exit 1
fi

QUEUE_KEY="${QUEUE_KEY:-jobs:jobs:trading}"
BACKUP_TTL_SECS="${BACKUP_TTL_SECS:-86400}"
TS="$(date -u +%Y%m%dT%H%M%SZ)"
BACKUP_KEY="backup:${QUEUE_KEY}:${TS}"

redis() {
  redis-cli -u "$REDIS_URL" "$@"
}

echo "Source depth before drain: $(redis LLEN "$QUEUE_KEY")"
echo "Creating atomic backup key: $BACKUP_KEY"

# Move queue atomically into backup key if source exists and backup key does not.
rename_result="$(redis RENAMENX "$QUEUE_KEY" "$BACKUP_KEY")"
if [[ "$rename_result" != "1" ]]; then
  echo "RENAMENX returned '$rename_result'. Queue may be empty or backup key already exists."
  echo "Source depth now: $(redis LLEN "$QUEUE_KEY")"
  exit 0
fi

redis EXPIRE "$BACKUP_KEY" "$BACKUP_TTL_SECS" >/dev/null

echo "Queue drained successfully"
echo "Source depth after drain: $(redis LLEN "$QUEUE_KEY")"
echo "Backup depth: $(redis LLEN "$BACKUP_KEY")"
echo "Backup key TTL (seconds): $(redis TTL "$BACKUP_KEY")"
echo "Backup key: $BACKUP_KEY"
