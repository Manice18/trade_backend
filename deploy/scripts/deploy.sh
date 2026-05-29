#!/bin/bash
set -e

ENVIRONMENT=${1:-dev}
AWS_REGION=${2:-us-east-1}
AWS_ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)

echo "Deploying streamfun backend to $ENVIRONMENT in $AWS_REGION"

cd "$(dirname "$0")/../.."

echo "Building Docker image..."
docker build -t streamfun-backend:latest .

ECR_REPOSITORY="$AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com/streamfun-$ENVIRONMENT"

echo "Logging into ECR..."
aws ecr get-login-password --region $AWS_REGION | docker login --username AWS --password-stdin $ECR_REPOSITORY

echo "Tagging image..."
docker tag streamfun-backend:latest $ECR_REPOSITORY:latest
docker tag streamfun-backend:latest $ECR_REPOSITORY:$(git rev-parse --short HEAD)

echo "Pushing to ECR..."
docker push $ECR_REPOSITORY:latest
docker push $ECR_REPOSITORY:$(git rev-parse --short HEAD)

echo "Running database migrations..."
./deploy/scripts/migrate.sh $ENVIRONMENT

echo "Deploying to ECS..."
aws ecs update-service \
  --cluster streamfun-$ENVIRONMENT \
  --service streamfun-$ENVIRONMENT \
  --force-new-deployment \
  --region $AWS_REGION

echo "Waiting for deployment to complete..."
aws ecs wait services-stable \
  --cluster streamfun-$ENVIRONMENT \
  --services streamfun-$ENVIRONMENT \
  --region $AWS_REGION

echo "Deployment complete"
