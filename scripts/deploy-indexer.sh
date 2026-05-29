#!/bin/bash
set -e

# Deploy the indexer service to AWS ECS
# Usage: ./scripts/deploy-indexer.sh [staging|production]

ENV=${1:-staging}
AWS_ACCOUNT_ID=916594335305
AWS_REGION=us-east-1

echo "Deploying indexer to $ENV environment..."

# Login to ECR
echo "Logging in to ECR..."
aws ecr get-login-password --region $AWS_REGION | \
  docker login --username AWS --password-stdin $AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com

# Build the indexer ECR repository name
INDEXER_REPO="$AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com/streamfun-indexer-$ENV"

echo "Indexer ECR Repository: $INDEXER_REPO"

# Build the indexer image
echo "Building indexer Docker image..."
docker build -f Dockerfile.indexer -t streamfun-indexer:$ENV .

# Get git commit hash
GIT_HASH=$(git rev-parse --short HEAD 2>/dev/null || echo "latest")

# Tag the image
echo "Tagging image..."
docker tag streamfun-indexer:$ENV $INDEXER_REPO:latest
docker tag streamfun-indexer:$ENV $INDEXER_REPO:$ENV-$GIT_HASH

# Push the image
echo "Pushing image to ECR..."
docker push $INDEXER_REPO:latest
docker push $INDEXER_REPO:$ENV-$GIT_HASH

echo "Image pushed successfully: $INDEXER_REPO:latest"

# Check if the indexer service exists
echo "Checking if indexer service exists..."
SERVICE_EXISTS=$(aws ecs describe-services \
  --cluster streamfun-$ENV \
  --services streamfun-indexer-$ENV \
  --query 'services[0].status' \
  --output text 2>/dev/null || echo "MISSING")

if [ "$SERVICE_EXISTS" = "MISSING" ] || [ "$SERVICE_EXISTS" = "None" ]; then
  echo "Indexer service not found. You need to run terraform apply first to create it."
  echo ""
  echo "Run:"
  echo "  cd deploy/terraform"
  echo "  terraform apply -var-file=$ENV.tfvars"
  exit 1
fi

# Update ECS service (force new deployment)
echo "Updating ECS service..."
aws ecs update-service \
  --cluster streamfun-$ENV \
  --service streamfun-indexer-$ENV \
  --force-new-deployment \
  --query 'service.{Status:status,RunningCount:runningCount,DesiredCount:desiredCount}' \
  --output table

echo ""
echo "Deployment initiated successfully!"
echo ""
echo "To monitor the deployment:"
echo "  aws ecs describe-services --cluster streamfun-$ENV --services streamfun-indexer-$ENV"
echo ""
echo "To view logs:"
echo "  aws logs tail /ecs/streamfun-indexer-$ENV --follow"
