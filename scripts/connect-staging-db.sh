#!/bin/bash

# Helper script to connect to staging RDS via bastion

BASTION_IP="35.172.217.33"
RDS_ENDPOINT="streamfun-staging-v2.c47qog00qgqm.us-east-1.rds.amazonaws.com"
LOCAL_PORT="5433"

echo "Creating SSH tunnel to RDS..."
echo "Bastion: $BASTION_IP"
echo "RDS: $RDS_ENDPOINT"
echo "Local port: $LOCAL_PORT"
echo ""
echo "Once connected, use another terminal to connect to the database:"
echo "  psql 'postgresql://streamfun_admin:PASSWORD@localhost:$LOCAL_PORT/streamfun'"
echo ""
echo "Press Ctrl+C to close the tunnel"
echo ""

ssh -L ${LOCAL_PORT}:${RDS_ENDPOINT}:5432 ec2-user@${BASTION_IP}
