.PHONY: start stop restart start-trading stop-trading restart-trading dev dev-stop dev-restart services-start services-stop services-status services-start-trading services-stop-trading services-status-trading transformer transformer-start transformer-stop apps-start apps-stop seed-dev-users migrate migrate-revert migrate-info migrate-new setup-hooks setup logs status

LOCAL_DEVNET_STREAM_FUN_CONFIG := F3M1Hi5TkvkywcUxEpQjXNjrS91GdyexAhWydDeV7bgB
LOCAL_BENCH_SIGNER_ENV := ./tests/load/local_benchmark_signers.env
.PHONY: services-start-wallet-indexer services-stop-wallet-indexer wallet-indexer wallet-indexer-start wallet-indexer-stop wallet-indexer-consumer wallet-indexer-consumer-start wallet-indexer-consumer-stop

services-start:
	@echo "Starting PostgreSQL, Redis, and Redpanda..."
	@docker-compose up -d postgres redis redpanda
	@echo "Waiting for services to be healthy..."
	@sleep 5
	@docker-compose ps postgres redis redpanda
	@echo "Creating Redpanda topics (trading + notifications)..."
	@docker-compose exec -T redpanda rpk topic create streamfun.raw.trades --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.raw.tokens --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.derived.ohlc --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.derived.aggregations --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.derived.market_snapshots --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.trade.confirmations --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.orders.pending --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.orders.execution --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.orders.completed --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.notifications.stream_events --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.notifications.wallet_events --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.notifications.token_events --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.notifications.user_events --partitions 3 --replicas 1 2>/dev/null || true

services-stop:
	@echo "Stopping PostgreSQL, Redis, and Redpanda..."
	@docker-compose stop postgres redis redpanda

services-status:
	@docker-compose ps postgres redis redpanda

# Trading Infrastructure Services (includes Redpanda)
services-start-trading:
	@echo "Starting PostgreSQL, Redis, Redpanda, and ClickHouse..."
	@docker-compose up -d postgres redis redpanda clickhouse
	@echo "Waiting for services to be healthy..."
	@sleep 8
	@docker-compose ps postgres redis redpanda clickhouse
	@echo "Creating Redpanda topics..."
	@docker-compose exec -T redpanda rpk topic create streamfun.raw.trades --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.raw.tokens --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.derived.ohlc --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.derived.aggregations --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.derived.market_snapshots --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.trade.confirmations --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.orders.pending --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.orders.execution --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.orders.completed --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic list

services-stop-trading:
	@echo "Stopping PostgreSQL, Redis, Redpanda, and ClickHouse..."
	@docker-compose stop postgres redis redpanda clickhouse

services-status-trading:
	@docker-compose ps postgres redis redpanda clickhouse

# Notification-only Redpanda (for notification topics)
services-start-notifications:
	@echo "Starting PostgreSQL, Redis, and Redpanda (notifications only)..."
	@docker-compose up -d postgres redis redpanda
	@echo "Waiting for services to be healthy..."
	@sleep 5
	@docker-compose ps postgres redis redpanda
	@echo "Creating Redpanda notification topics..."
	@docker-compose exec -T redpanda rpk topic create streamfun.notifications.stream_events --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.notifications.wallet_events --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.notifications.token_events --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.notifications.user_events --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic list

services-stop-notifications:
	@echo "Stopping PostgreSQL, Redis, and Redpanda (notifications)..."
	@docker-compose stop postgres redis redpanda

# Trading + notifications Redpanda
services-start-trading-notifications:
	@echo "Starting PostgreSQL, Redis, Redpanda, and ClickHouse (trading + notifications)..."
	@docker-compose up -d postgres redis redpanda clickhouse
	@echo "Waiting for services to be healthy..."
	@sleep 8
	@docker-compose ps postgres redis redpanda clickhouse
	@echo "Creating Redpanda trading topics..."
	@docker-compose exec -T redpanda rpk topic create streamfun.raw.trades --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.raw.tokens --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.derived.ohlc --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.derived.aggregations --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.derived.market_snapshots --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.trade.confirmations --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.orders.pending --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.orders.execution --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.orders.completed --partitions 3 --replicas 1 2>/dev/null || true
	@echo "Creating Redpanda notification topics..."
	@docker-compose exec -T redpanda rpk topic create streamfun.notifications.stream_events --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.notifications.wallet_events --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.notifications.token_events --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic create streamfun.notifications.user_events --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic list

services-stop-trading-notifications:
	@echo "Stopping PostgreSQL, Redis, Redpanda, and ClickHouse (trading + notifications)..."
	@docker-compose stop postgres redis redpanda clickhouse

# Wallet indexer infrastructure (PostgreSQL, Redis, Redpanda + wallet topics)
services-start-wallet-indexer:
	@echo "Starting PostgreSQL, Redis, and Redpanda (wallet indexer)..."
	@docker-compose up -d postgres redis redpanda
	@echo "Waiting for services to be healthy..."
	@sleep 5
	@docker-compose ps postgres redis redpanda
	@echo "Creating Redpanda wallet indexer topics..."
	@docker-compose exec -T redpanda rpk topic create streamfun.wallet.events --partitions 3 --replicas 1 2>/dev/null || true
	@docker-compose exec -T redpanda rpk topic list

services-stop-wallet-indexer:
	@echo "Stopping PostgreSQL, Redis, and Redpanda (wallet indexer)..."
	@docker-compose stop postgres redis redpanda

notifications-consumer:
	@echo "Starting notifications-consumer in foreground..."
	RUST_LOG=info cargo run -p notifications-consumer

notifications-consumer-start:
	@echo "Building notifications-consumer..."
	@SQLX_OFFLINE=true cargo build -p notifications-consumer
	@if pgrep -f "target/.*notifications-consumer" > /dev/null; then \
		echo "notifications-consumer already running"; \
	else \
		nohup sh -c 'set -a && . ./.env && set +a && ./target/debug/notifications-consumer' > notifications.log 2>&1 & \
		echo "notifications-consumer started in background"; \
	fi

notifications-consumer-stop:
	@if pgrep -f "target/.*notifications-consumer" > /dev/null; then \
		pkill -f "target/.*notifications-consumer"; \
		echo "notifications-consumer stopped"; \
	else \
		echo "notifications-consumer is not running"; \
	fi

# Wallet indexer (separate binary consuming Yellowstone and producing wallet events)
wallet-indexer:
	@echo "Ensuring PostgreSQL, Redis, and Redpanda (wallet indexer) are running..."
	@$(MAKE) services-start-wallet-indexer
	@echo "Starting wallet-indexer in foreground..."
	RUST_LOG=info cargo run -p wallet-indexer

wallet-indexer-start:
	@echo "Ensuring PostgreSQL, Redis, and Redpanda (wallet indexer) are running..."
	@$(MAKE) services-start-wallet-indexer
	@echo "Building wallet-indexer binary..."
	@cargo build -p wallet-indexer
	@if pgrep -f "target/.*wallet-indexer" > /dev/null; then \
		echo "wallet-indexer is already running (PID: $$(pgrep -f 'target/.*wallet-indexer'))"; \
	else \
		nohup sh -c 'set -a && . ./.env && set +a && ./target/debug/wallet-indexer' > wallet-indexer.log 2>&1 & \
		echo "wallet-indexer started in background"; \
		sleep 2; \
		if pgrep -f "target/.*wallet-indexer" > /dev/null; then \
			echo "wallet-indexer is running"; \
		else \
			echo "wallet-indexer failed to start. Check wallet-indexer.log for errors"; \
		fi \
	fi

wallet-indexer-stop:
	@if pgrep -f "target/.*wallet-indexer" > /dev/null; then \
		pkill -f "target/.*wallet-indexer"; \
		echo "wallet-indexer stopped"; \
	else \
		echo "wallet-indexer is not running"; \
	fi
	@echo "Stopping PostgreSQL, Redis, and Redpanda (wallet indexer)..."
	@$(MAKE) services-stop-wallet-indexer

# Wallet indexer consumer (reads from Redpanda and writes to Postgres)
wallet-indexer-consumer:
	@echo "Ensuring PostgreSQL, Redis, and Redpanda (wallet indexer) are running..."
	@$(MAKE) services-start-wallet-indexer
	@echo "Starting wallet-indexer consumer in foreground..."
	RUST_LOG=info cargo run -p wallet-indexer --bin wallet_indexer_consumer

wallet-indexer-consumer-start:
	@echo "Ensuring PostgreSQL, Redis, and Redpanda (wallet indexer) are running..."
	@$(MAKE) services-start-wallet-indexer
	@echo "Building wallet-indexer consumer binary..."
	@cargo build -p wallet-indexer --bin wallet_indexer_consumer
	@if pgrep -f "target/.*wallet_indexer_consumer" > /dev/null; then \
		echo "wallet-indexer-consumer is already running (PID: $$(pgrep -f 'target/.*wallet_indexer_consumer'))"; \
	else \
		nohup sh -c 'set -a && . ./.env && set +a && ./target/debug/wallet_indexer_consumer' > wallet-indexer-consumer.log 2>&1 & \
		echo "wallet-indexer-consumer started in background"; \
		sleep 2; \
		if pgrep -f "target/.*wallet_indexer_consumer" > /dev/null; then \
			echo "wallet-indexer-consumer is running"; \
		else \
			echo "wallet-indexer-consumer failed to start. Check wallet-indexer-consumer.log for errors"; \
		fi \
	fi

wallet-indexer-consumer-stop:
	@if pgrep -f "target/.*wallet_indexer_consumer" > /dev/null; then \
		pkill -f "target/.*wallet_indexer_consumer"; \
		echo "wallet-indexer-consumer stopped"; \
	else \
		echo "wallet-indexer-consumer is not running"; \
	fi

# Transformer binary (consumes from Redpanda, writes to Redis/Postgres)
transformer:
	@echo "Starting transformer in foreground..."
	RUST_LOG=info cargo run -p trading-stream --bin transformer

transformer-start:
	@echo "Building transformer binary..."
	@SQLX_OFFLINE=true cargo build -p trading-stream --bin transformer
	@if pgrep -f "target/.*transformer" > /dev/null; then \
		echo "Transformer is already running (PID: $$(pgrep -f 'target/.*transformer'))"; \
	else \
		nohup sh -c 'set -a && . ./.env && set +a && if [ -f "$(LOCAL_BENCH_SIGNER_ENV)" ]; then set -a && . "$(LOCAL_BENCH_SIGNER_ENV)" && set +a; fi && export TRADING_REDIS_HOT_STORE=true && if [ "$$IS_DEVNET" = "true" ] && { [ -z "$$STREAM_FUN_CONFIG_ADDRESS_DEVNET" ] || [ "$$STREAM_FUN_CONFIG_ADDRESS_DEVNET" = "3p5tb5JozCZTF4Z9s9Q9LAbirG5Uy8NzkBtjrKYXT2JR" ]; }; then export STREAM_FUN_CONFIG_ADDRESS_DEVNET=$(LOCAL_DEVNET_STREAM_FUN_CONFIG); fi && ./target/debug/transformer' > transformer.log 2>&1 & \
		echo "Transformer started in background"; \
		sleep 2; \
		if pgrep -f "target/.*transformer" > /dev/null; then \
			echo "Transformer is running"; \
		else \
			echo "Transformer failed to start. Check transformer.log for errors"; \
		fi \
	fi

transformer-stop:
	@if pgrep -f "target/.*transformer" > /dev/null; then \
		pkill -f "target/.*transformer"; \
		echo "Transformer stopped"; \
	else \
		echo "Transformer is not running"; \
	fi

apps-start:
	@echo "Starting backend services..."
	@echo "Building binaries first to avoid Cargo lock conflicts..."
	@cargo build --bin trade_backend --bin indexer
	@set -a && [ -f .env ] && . ./.env && set +a; \
	PORT=$${PORT:-3000}; \
	if pgrep -f "target/.*trade_backend" > /dev/null; then \
		echo "API server is already running (PID: $$(pgrep -f 'target/.*trade_backend' | head -1))"; \
		if curl -sf "http://127.0.0.1:$$PORT/health" >/dev/null 2>&1; then \
			echo "API server is running at http://localhost:$$PORT"; \
			echo "Swagger UI: http://localhost:$$PORT/swagger-ui/"; \
		else \
			echo "API process is up but /health is not ready yet on port $$PORT (still starting?)"; \
		fi; \
	else \
		nohup sh -c 'set -a && . ./.env && set +a && if [ -f "$(LOCAL_BENCH_SIGNER_ENV)" ]; then set -a && . "$(LOCAL_BENCH_SIGNER_ENV)" && set +a; fi && export TRADING_REDIS_HOT_STORE=true && if [ "$$IS_DEVNET" = "true" ] && { [ -z "$$STREAM_FUN_CONFIG_ADDRESS_DEVNET" ] || [ "$$STREAM_FUN_CONFIG_ADDRESS_DEVNET" = "3p5tb5JozCZTF4Z9s9Q9LAbirG5Uy8NzkBtjrKYXT2JR" ]; }; then export STREAM_FUN_CONFIG_ADDRESS_DEVNET=$(LOCAL_DEVNET_STREAM_FUN_CONFIG); fi && ./target/debug/trade_backend' > server.log 2>&1 & \
		echo "API server started in background (first boot can take ~30-60s before HTTP is ready)"; \
		ready=0; \
		for i in $$(seq 1 60); do \
			if curl -sf "http://127.0.0.1:$$PORT/health" >/dev/null 2>&1; then ready=1; break; fi; \
			if ! pgrep -f "target/.*trade_backend" > /dev/null; then \
				echo "API server exited during startup. Check server.log"; \
				exit 1; \
			fi; \
			sleep 1; \
		done; \
		if [ "$$ready" = "1" ]; then \
			echo "API server is running at http://localhost:$$PORT"; \
			echo "Swagger UI: http://localhost:$$PORT/swagger-ui/"; \
		else \
			echo "API is still starting after 60s (process alive). Check server.log for 'Server running'"; \
			echo "Try: curl http://127.0.0.1:$$PORT/health"; \
		fi; \
	fi
	@if pgrep -f "target/.*indexer" > /dev/null; then \
		echo "Indexer is already running (PID: $$(pgrep -f 'target/.*indexer'))"; \
	else \
		nohup sh -c 'set -a && . ./.env && set +a && if [ -f "$(LOCAL_BENCH_SIGNER_ENV)" ]; then set -a && . "$(LOCAL_BENCH_SIGNER_ENV)" && set +a; fi && export TRADING_REDIS_HOT_STORE=true && if [ "$$IS_DEVNET" = "true" ] && { [ -z "$$STREAM_FUN_CONFIG_ADDRESS_DEVNET" ] || [ "$$STREAM_FUN_CONFIG_ADDRESS_DEVNET" = "3p5tb5JozCZTF4Z9s9Q9LAbirG5Uy8NzkBtjrKYXT2JR" ]; }; then export STREAM_FUN_CONFIG_ADDRESS_DEVNET=$(LOCAL_DEVNET_STREAM_FUN_CONFIG); fi && ./target/debug/indexer' > indexer.log 2>&1 & \
		echo "Indexer started in background"; \
		sleep 2; \
		if pgrep -f "target/.*indexer" > /dev/null; then \
			echo "Indexer is running"; \
		else \
			echo "Indexer failed to start. Check indexer.log for errors"; \
		fi \
	fi
	@echo "Logs: server.log, indexer.log"

apps-stop:
	@echo "Stopping backend services..."
	@if pgrep -f "target/.*trade_backend" > /dev/null; then \
		pkill -f "target/debug/trade_backend"; \
		echo "API server stopped"; \
	else \
		echo "API server is not running"; \
	fi
	@if pgrep -f "target/.*indexer" > /dev/null; then \
		pkill -f "target/.*indexer"; \
		echo "Indexer stopped"; \
	else \
		echo "Indexer is not running"; \
	fi

seed-dev-users:
	@set -a && [ -f .env ] && . ./.env && set +a && \
		./deploy/scripts/seed-dev-users.sh

start: services-start seed-dev-users apps-start

stop: apps-stop

start-trading: services-start-trading seed-dev-users apps-start transformer-start
	@echo "Trading system is running"
	@echo "Logs: server.log, indexer.log, transformer.log"

stop-trading: transformer-stop apps-stop services-stop-trading

restart-trading: stop-trading start-trading

restart: stop start

dev: services-start seed-dev-users
	@echo "Starting backend in development mode..."
	# Run API and Indexer in parallel, terminate both cleanly on Ctrl+C/exit
	@set -e; \
	  set -a; . ./.env; set +a; if [ -f "$(LOCAL_BENCH_SIGNER_ENV)" ]; then set -a; . "$(LOCAL_BENCH_SIGNER_ENV)"; set +a; fi; export TRADING_REDIS_HOT_STORE=true; \
	  if [ "$$IS_DEVNET" = "true" ] && { [ -z "$$STREAM_FUN_CONFIG_ADDRESS_DEVNET" ] || [ "$$STREAM_FUN_CONFIG_ADDRESS_DEVNET" = "3p5tb5JozCZTF4Z9s9Q9LAbirG5Uy8NzkBtjrKYXT2JR" ]; }; then export STREAM_FUN_CONFIG_ADDRESS_DEVNET=$(LOCAL_DEVNET_STREAM_FUN_CONFIG); fi; \
	  RUST_LOG=info cargo run -p api --bin trade_backend & \
	  API_PID=$$!; \
	  echo "API (trade_backend) started with PID $$API_PID"; \
	  RUST_LOG=info cargo run -p indexer --bin indexer & \
	  INDEXER_PID=$$!; \
	  echo "Indexer started with PID $$INDEXER_PID"; \
	  trap 'echo; echo "Stopping dev processes..."; kill $$API_PID $$INDEXER_PID 2>/dev/null || true' INT TERM EXIT; \
	  echo "Both services running. Press Ctrl+C to stop."; \
	  wait $$API_PID $$INDEXER_PID

dev-stop: stop services-stop

dev-restart: dev-stop dev

migrate:
	@set -a && [ -f .env ] && . ./.env && set +a && \
		./deploy/scripts/bootstrap-schema-if-empty.sh && \
		sqlx migrate run && \
		./deploy/scripts/seed-dev-users.sh

migrate-revert:
	@echo "Reverting last migration..."
	@sqlx migrate revert

migrate-info:
	@echo "Checking migration status..."
	@sqlx migrate info

migrate-new:
	@echo "Creating new migration..."
	@echo ""
	@echo "Usage: make migrate-new NAME='description_of_change'"
	@echo ""
	@if [ -z "$(NAME)" ]; then \
		echo "ERROR: NAME is required"; \
		echo "Example: make migrate-new NAME='add_user_preferences'"; \
		exit 1; \
	fi
	@sqlx migrate add $(NAME)
	@echo ""
	@echo "Migration created! Next steps:"
	@echo "  1. Edit the new migration file in migrations/"
	@echo "  2. Run 'make migrate' to apply it locally"
	@echo "  3. Test thoroughly before committing"
	@echo ""
	@echo "IMPORTANT: Never modify migrations after committing them!"

setup-hooks:
	@echo "Installing git hooks..."
	@bash scripts/setup-git-hooks.sh

setup: services-start
	@echo "Running initial setup..."
	@echo "Step 1/4: Checking for .env file..."
	@if [ ! -f .env ]; then \
		cp .env.example .env; \
		echo "Created .env from .env.example"; \
		echo "IMPORTANT: Update .env with your configuration"; \
	else \
		echo ".env already exists"; \
	fi
	@echo "Step 2/4: Installing git hooks..."
	@$(MAKE) setup-hooks
	@echo "Step 3/4: Running migrations..."
	@$(MAKE) migrate
	@echo "Step 4/4: Building project..."
	@cargo build
	@echo ""
	@echo "Setup complete! Run 'make dev' to start the server"

logs:
	@echo "Tailing logs (Ctrl+C to stop)..."
	@tail -f server.log indexer.log transformer.log wallet-indexer.log 2>/dev/null || tail -f server.log indexer.log

status:
	@echo "=== Service Status ==="
	@echo ""
	@echo "PostgreSQL & Redis:"
	@docker-compose ps postgres redis
	@echo ""
	@echo "Redpanda (if running):"
	@docker-compose ps redpanda 2>/dev/null || echo "Not configured"
	@echo ""
	@echo "API Server:"
	@if pgrep -f "target/.*trade_backend" > /dev/null; then \
		echo "Running (PID: $$(pgrep -f 'target/.*trade_backend'))"; \
	else \
		echo "Not running"; \
	fi
	@echo ""
	@echo "Indexer:"
	@if pgrep -f "target/.*indexer" > /dev/null; then \
		echo "Running (PID: $$(pgrep -f 'target/.*indexer'))"; \
	else \
		echo "Not running"; \
	fi
	@echo ""
	@echo "Transformer:"
	@if pgrep -f "target/.*transformer" > /dev/null; then \
		echo "Running (PID: $$(pgrep -f 'target/.*transformer'))"; \
	else \
		echo "Not running"; \
	fi
	@echo ""
	@echo "Wallet indexer:"
	@if pgrep -f "target/.*wallet-indexer" > /dev/null; then \
		echo "Running (PID: $$(pgrep -f 'target/.*wallet-indexer'))"; \
	else \
		echo "Not running"; \
	fi
