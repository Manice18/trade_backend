#!/bin/bash
set -e

ENVIRONMENT=${1:-staging}
IMAGE_TAG=${2:-latest}
AWS_REGION=${AWS_REGION:-us-east-1}

echo "========================================"
echo "Deploying Wallet Indexer Consumer to $ENVIRONMENT"
echo "Image tag: $IMAGE_TAG"
echo "========================================"

AWS_ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
ECR_URL="$AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com"
REPO_NAME="streamfun-wallet-indexer-consumer-$ENVIRONMENT"
SERVICE_NAME="wallet-indexer-consumer-$ENVIRONMENT"

echo ""
echo "Building wallet indexer consumer Docker image for linux/amd64..."
docker buildx build \
  --platform linux/amd64 \
  -f Dockerfile.wallet-indexer-consumer \
  -t wallet-indexer-consumer:$IMAGE_TAG \
  --load \
  .

echo ""
echo "Authenticating with ECR..."
aws ecr get-login-password --region $AWS_REGION | docker login --username AWS --password-stdin $ECR_URL

echo ""
echo "Tagging and pushing image..."
docker tag wallet-indexer-consumer:$IMAGE_TAG $ECR_URL/$REPO_NAME:$IMAGE_TAG
docker push $ECR_URL/$REPO_NAME:$IMAGE_TAG

if [ "$IMAGE_TAG" != "latest" ]; then
    docker tag wallet-indexer-consumer:$IMAGE_TAG $ECR_URL/$REPO_NAME:latest
    docker push $ECR_URL/$REPO_NAME:latest
fi

echo ""
echo "Checking if wallet indexer consumer service exists..."
SERVICE_EXISTS=$(aws ecs describe-services \
  --cluster streamfun-$ENVIRONMENT \
  --services $SERVICE_NAME \
  --query 'services[0].status' \
  --output text 2>/dev/null || echo "MISSING")

if [ "$SERVICE_EXISTS" = "MISSING" ] || [ "$SERVICE_EXISTS" = "None" ]; then
  echo "Wallet indexer consumer service not found. Run terraform apply first."
  exit 1
fi

echo ""
echo "Updating ECS service..."
aws ecs update-service \
  --cluster streamfun-$ENVIRONMENT \
  --service $SERVICE_NAME \
  --force-new-deployment \
  --region $AWS_REGION

echo ""
echo "Deployment initiated."
echo "If logs show UnknownTopicOrPartition for streamfun.wallet.events, create that topic once in Redpanda and redeploy."
echo "View logs with:"
echo "  aws logs tail /ecs/$SERVICE_NAME --follow"
