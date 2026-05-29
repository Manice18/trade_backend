#!/bin/bash
# Test script for trading infrastructure local setup

set -e

echo "=== Trading Infrastructure Test ==="
echo ""

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

pass() { echo -e "${GREEN}✓ $1${NC}"; }
fail() { echo -e "${RED}✗ $1${NC}"; exit 1; }
warn() { echo -e "${YELLOW}⚠ $1${NC}"; }

# 1. Check Docker services
echo "1. Checking Docker services..."
if docker-compose ps postgres redis redpanda 2>/dev/null | grep -q "Up"; then
    pass "Docker services running"
else
    fail "Docker services not running. Run 'make services-start-trading' first"
fi

# 2. Check Redpanda health
echo ""
echo "2. Checking Redpanda cluster health..."
if docker-compose exec -T redpanda rpk cluster health 2>/dev/null; then
    pass "Redpanda healthy"
else
    fail "Redpanda unhealthy"
fi

# 3. Check/create topics
echo ""
echo "3. Checking Redpanda topics..."
TOPICS=$(docker-compose exec -T redpanda rpk topic list 2>/dev/null || echo "")

if echo "$TOPICS" | grep -q "streamfun.raw.trades"; then
    pass "Topic streamfun.raw.trades exists"
else
    warn "Topic streamfun.raw.trades missing, creating..."
    docker-compose exec -T redpanda rpk topic create streamfun.raw.trades --partitions 3 --replicas 1
    pass "Topic streamfun.raw.trades created"
fi

if echo "$TOPICS" | grep -q "streamfun.raw.tokens"; then
    pass "Topic streamfun.raw.tokens exists"
else
    warn "Topic streamfun.raw.tokens missing, creating..."
    docker-compose exec -T redpanda rpk topic create streamfun.raw.tokens --partitions 3 --replicas 1
    pass "Topic streamfun.raw.tokens created"
fi

# 4. Test Redpanda connectivity from host
echo ""
echo "4. Testing Redpanda connectivity..."
if nc -z localhost 9092 2>/dev/null || nc -z localhost 19092 2>/dev/null; then
    pass "Redpanda port accessible"
else
    fail "Cannot connect to Redpanda on ports 9092 or 19092"
fi

# 5. Check Redis connectivity
echo ""
echo "5. Testing Redis connectivity..."
if command -v redis-cli &> /dev/null; then
    if redis-cli -p 6380 ping 2>/dev/null | grep -q "PONG"; then
        pass "Redis responding on port 6380"
    else
        warn "Redis not responding on port 6380 (may need to check docker-compose)"
    fi
else
    warn "redis-cli not installed (skipping direct connectivity test)"
fi

# 6. Check environment variables
echo ""
echo "6. Checking environment configuration..."
if [ -f .env ]; then
    pass ".env file exists"
    if grep -q "TRADING_REDPANDA_ENABLED" .env; then
        ENABLED=$(grep "^TRADING_REDPANDA_ENABLED" .env | cut -d'=' -f2)
        echo "   TRADING_REDPANDA_ENABLED=$ENABLED"
    else
        warn "TRADING_REDPANDA_ENABLED not set in .env"
    fi
    if grep -q "TRADING_REDIS_HOT_STORE" .env; then
        HOT_STORE=$(grep "^TRADING_REDIS_HOT_STORE" .env | cut -d'=' -f2)
        echo "   TRADING_REDIS_HOT_STORE=$HOT_STORE"
    fi
    if grep -q "REDPANDA_BROKERS" .env; then
        BROKERS=$(grep "^REDPANDA_BROKERS" .env | cut -d'=' -f2)
        echo "   REDPANDA_BROKERS=$BROKERS"
    fi
else
    warn ".env file not found (copy from .env.example)"
fi

# 7. Build check
echo ""
echo "7. Testing trading-stream build..."
if SQLX_OFFLINE=true cargo check -p trading-stream --quiet 2>/dev/null; then
    pass "trading-stream crate builds"
else
    warn "trading-stream crate build check failed (may have compile errors)"
fi

echo ""
echo "=== All checks passed! ==="
echo ""
echo "Next steps:"
echo "  1. Enable trading features in .env:"
echo "     TRADING_REDPANDA_ENABLED=true"
echo "     TRADING_REDIS_HOT_STORE=true"
echo ""
echo "  2. Start the transformer:"
echo "     make transformer"
echo ""
echo "  3. Start the indexer (will produce events to Redpanda):"
echo "     make dev"
echo ""
