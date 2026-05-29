#!/bin/bash

# Helper script to manage SSH tunnel to staging RDS via bastion
# Can be used interactively or programmatically by tests

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BASTION_IP="${BASTION_IP:-35.172.217.33}"
RDS_ENDPOINT="${RDS_ENDPOINT:-streamfun-staging-v2.c47qog00qgqm.us-east-1.rds.amazonaws.com}"
LOCAL_PORT="${LOCAL_PORT:-5434}"  # Default to 5434 to avoid conflict with local dev (5432/5433)
MODE="${MODE:-foreground}"  # foreground or background

# Parse command line arguments
while [[ $# -gt 0 ]]; do
  case $1 in
    --port)
      LOCAL_PORT="$2"
      shift 2
      ;;
    --background)
      MODE="background"
      shift
      ;;
    --stop)
      echo "Stopping existing SSH tunnel on port ${LOCAL_PORT}..."
      pkill -f "ssh.*${LOCAL_PORT}:${RDS_ENDPOINT}:5432" || true
      echo "Tunnel stopped"
      exit 0
      ;;
    --check)
      if pgrep -f "ssh.*${LOCAL_PORT}:${RDS_ENDPOINT}:5432" > /dev/null; then
        echo "Tunnel is running on port ${LOCAL_PORT}"
        exit 0
      else
        echo "No tunnel found on port ${LOCAL_PORT}"
        exit 1
      fi
      ;;
    --fix-sg)
      echo "Checking/fixing bastion security group access..."
      "${SCRIPT_DIR}/fix-bastion-sg.sh"
      exit 0
      ;;
    *)
      echo "Unknown option: $1"
      echo "Usage: $0 [--port PORT] [--background] [--stop] [--check] [--fix-sg]"
      exit 1
      ;;
  esac
done

# Auto-fix security group before creating tunnel (if script exists and we have AWS CLI)
if [ -f "${SCRIPT_DIR}/fix-bastion-sg.sh" ] && command -v aws &> /dev/null; then
  "${SCRIPT_DIR}/fix-bastion-sg.sh" 2>/dev/null || echo "Warning: Could not verify security group rule"
fi

# Check if tunnel already exists
if pgrep -f "ssh.*${LOCAL_PORT}:${RDS_ENDPOINT}:5432" > /dev/null; then
  echo "Tunnel already running on port ${LOCAL_PORT}"
  exit 0
fi

echo "Creating SSH tunnel to RDS..."
echo "  Bastion: ${BASTION_IP}"
echo "  RDS: ${RDS_ENDPOINT}"
echo "  Local port: ${LOCAL_PORT}"
echo "  Mode: ${MODE}"

if [ "${MODE}" = "background" ]; then
  # Run in background with connection monitoring
  ssh -f -N \
    -o ServerAliveInterval=30 \
    -o ServerAliveCountMax=3 \
    -o ExitOnForwardFailure=yes \
    -L "${LOCAL_PORT}:${RDS_ENDPOINT}:5432" \
    "ec2-user@${BASTION_IP}"

  # Wait a moment and verify tunnel is established
  sleep 2
  if pgrep -f "ssh.*${LOCAL_PORT}:${RDS_ENDPOINT}:5432" > /dev/null; then
    echo "Tunnel established successfully in background"
    echo ""
    echo "To connect to database, use:"
    echo "  psql 'postgresql://streamfun_admin:PASSWORD@localhost:${LOCAL_PORT}/streamfun'"
    echo ""
    echo "To stop the tunnel, run:"
    echo "  $0 --stop --port ${LOCAL_PORT}"
  else
    echo "Failed to establish tunnel"
    exit 1
  fi
else
  # Run in foreground (interactive mode)
  echo ""
  echo "Once connected, use another terminal to connect to the database:"
  echo "  psql 'postgresql://streamfun_admin:PASSWORD@localhost:${LOCAL_PORT}/streamfun'"
  echo ""
  echo "Press Ctrl+C to close the tunnel"
  echo ""

  ssh -L "${LOCAL_PORT}:${RDS_ENDPOINT}:5432" "ec2-user@${BASTION_IP}"
fi
