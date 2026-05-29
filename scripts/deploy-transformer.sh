#!/bin/bash
set -e

ENVIRONMENT=${1:-staging}
IMAGE_TAG=${2:-latest}
AWS_REGION=${AWS_REGION:-us-east-1}

echo "========================================"
echo "Deploying Transformer to $ENVIRONMENT"
echo "Image tag: $IMAGE_TAG"
echo "========================================"

# Get AWS account ID
AWS_ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
ECR_URL="$AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com"
REPO_NAME="streamfun-transformer-$ENVIRONMENT"

echo ""
echo "Building transformer Docker image..."
docker build -f Dockerfile.transformer -t streamfun-transformer:$IMAGE_TAG .

echo ""
echo "Authenticating with ECR..."
aws ecr get-login-password --region $AWS_REGION | docker login --username AWS --password-stdin $ECR_URL

echo ""
echo "Tagging and pushing image..."
docker tag streamfun-transformer:$IMAGE_TAG $ECR_URL/$REPO_NAME:$IMAGE_TAG
docker push $ECR_URL/$REPO_NAME:$IMAGE_TAG

# Also tag as latest if not already
if [ "$IMAGE_TAG" != "latest" ]; then
    docker tag streamfun-transformer:$IMAGE_TAG $ECR_URL/$REPO_NAME:latest
    docker push $ECR_URL/$REPO_NAME:latest
fi

echo ""
echo "Updating ECS service..."
aws ecs update-service \
  --cluster streamfun-$ENVIRONMENT \
  --service transformer-$ENVIRONMENT \
  --force-new-deployment \
  --region $AWS_REGION

echo ""
echo "========================================"
echo "Deployment initiated!"
echo "========================================"
echo ""
echo "Monitor deployment with:"
echo "  aws ecs describe-services --cluster streamfun-$ENVIRONMENT --services transformer-$ENVIRONMENT"
echo ""
echo "View logs with:"
echo "  aws logs tail /ecs/transformer-$ENVIRONMENT --follow"
