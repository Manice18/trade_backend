#!/bin/bash
set -e

ENVIRONMENT=${1:-dev}
AWS_REGION=${2:-us-east-1}
REVISION=${3}

if [ -z "$REVISION" ]; then
  echo "Usage: $0 <environment> <aws-region> <task-definition-revision>"
  echo "Example: $0 production us-east-1 42"
  exit 1
fi

echo "Rolling back $ENVIRONMENT to task definition revision $REVISION"

TASK_DEFINITION_ARN="arn:aws:ecs:$AWS_REGION:$(aws sts get-caller-identity --query Account --output text):task-definition/streamfun-$ENVIRONMENT:$REVISION"

aws ecs update-service \
  --cluster streamfun-$ENVIRONMENT \
  --service streamfun-$ENVIRONMENT \
  --task-definition $TASK_DEFINITION_ARN \
  --region $AWS_REGION

echo "Waiting for rollback to complete..."
aws ecs wait services-stable \
  --cluster streamfun-$ENVIRONMENT \
  --services streamfun-$ENVIRONMENT \
  --region $AWS_REGION

echo "Rollback complete"
