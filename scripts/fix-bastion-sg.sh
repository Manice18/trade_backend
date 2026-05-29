#!/bin/bash

# Script to check and fix bastion -> RDS security group rule
# This rule sometimes gets removed during terraform operations
# Run this script before using staging-tunnel.sh if connection fails

set -e

# Security group IDs for staging environment
RDS_SG="sg-0c4f43b261affa2c8"
BASTION_SG="sg-0a5d6aec4dae8f330"

echo "Checking if bastion security group has access to RDS..."

# Check if the rule already exists using simpler grep-based check
RULE_EXISTS=$(aws ec2 describe-security-groups \
  --group-ids "$RDS_SG" \
  --query "SecurityGroups[0].IpPermissions[?FromPort==\`5432\`].UserIdGroupPairs[].GroupId" \
  --output text 2>/dev/null | grep -q "$BASTION_SG" && echo "yes")

if [ "$RULE_EXISTS" = "yes" ]; then
  echo "✓ Bastion -> RDS security group rule already exists"
  exit 0
fi

echo "✗ Rule missing - adding bastion security group access to RDS..."

if aws ec2 authorize-security-group-ingress \
  --group-id "$RDS_SG" \
  --protocol tcp \
  --port 5432 \
  --source-group "$BASTION_SG" \
  --tag-specifications 'ResourceType=security-group-rule,Tags=[{Key=Description,Value="PostgreSQL access from bastion host"}]' \
  2>&1; then
  echo "✓ Added bastion -> RDS security group rule"
else
  # Check if rule was already added (race condition or duplicate)
  RULE_EXISTS_NOW=$(aws ec2 describe-security-groups \
    --group-ids "$RDS_SG" \
    --query "SecurityGroups[0].IpPermissions[?FromPort==\`5432\`].UserIdGroupPairs[].GroupId" \
    --output text 2>/dev/null | grep -q "$BASTION_SG" && echo "yes")
  if [ "$RULE_EXISTS_NOW" = "yes" ]; then
    echo "✓ Bastion -> RDS security group rule already exists (added concurrently)"
    exit 0
  else
    echo "✗ Failed to add security group rule. Check AWS permissions."
    exit 1
  fi
fi
echo ""
echo "Note: This rule should be managed by terraform. If it keeps getting removed,"
echo "run 'terraform apply' in deploy/terraform to sync the state."
