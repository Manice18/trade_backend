# trade_backend

A Rust monorepo for a **Solana-native trading platform**: token launch and swap execution, real-time market data, user accounts, wallets, charts, and notifications.

## Overview

trade_backend provides:

- **REST API** (`/api/v1`, `/api/v2`) for auth, users, tokens, trading, browse, charts, wallets, and admin
- **WebSockets** (`/ws/v1`, `/ws/trader/v1`, `/ws/notifications`) for OHLC, trades, balances, and push-style updates
- **Background jobs** (Redis-backed queues) for async trade submit, notifications, vanity keypairs, and maintenance
- **Event-driven trading pipeline** (Redpanda/Kafka) for durable order flow, projections, and read models
- **On-chain indexers** for launchpad activity, wallet balances, and market reads
- **Analytics** (ClickHouse) for portfolio OHLC and heavy chart queries

The on-chain **stream.fun launchpad program** (token creation and bonding-curve trading) is still used for native tokens; that name refers to the Solana program, not live video streaming.

---

## Architecture

### High-level system diagram

```mermaid
flowchart TB
  subgraph clients [Clients]
    Web[Web / Mobile]
  end

  subgraph api_layer [API layer]
    API[trade_backend API<br/>Axum HTTP + WS]
    Jobs[Job workers<br/>Redis queues]
  end

  subgraph data [Data stores]
    PG[(PostgreSQL)]
    Redis[(Redis)]
    CH[(ClickHouse)]
    S3[(S3 / CloudFront<br/>profile assets)]
  end

  subgraph messaging [Event bus]
    RP[Redpanda / Kafka]
  end

  subgraph workers [Background processes]
    TS[trading-stream transformer]
    IDX[indexer]
    WI[wallet-indexer]
    NC[notifications-consumer]
    LC[launchpad-cron]
  end

  subgraph chain [Solana]
    RPC[RPC / Yellowstone gRPC]
    SF[stream.fun program<br/>+ Jupiter / external DEX]
  end

  Web --> API
  API --> PG
  API --> Redis
  API --> CH
  API --> S3
  API --> RP
  API --> RPC
  Jobs --> Redis
  Jobs --> PG
  RP --> TS
  RP --> NC
  TS --> Redis
  TS --> CH
  IDX --> PG
  IDX --> RP
  WI --> PG
  WI --> RP
  LC --> PG
  API --> SF
```

### Trading data flow (simplified)

1. Client requests a **quote** or **swap** via REST or WebSocket (`/api/v2` trading routes, unified WS).
2. Orders are persisted in **PostgreSQL** and optionally enqueued to **Redpanda** (`streamfun.orders.*` topics).
3. **Submit workers** sign and broadcast transactions (Privy server wallets, hot/cold lanes).
4. **Confirmation workers** observe chain finality (Yellowstone gRPC / RPC fallback).
5. **trading-stream** consumers build OHLC, aggregations, and market snapshots into Redis and ClickHouse.
6. **WebSocket** and **chart APIs** serve live candles, trades, and token details to clients.

### API runtime roles

The same binary (`trade_backend`) can run in split roles for production (set `API_RUNTIME_ROLE`):

| Role                          | Purpose                                  |
| ----------------------------- | ---------------------------------------- |
| `all` (default)               | HTTP + all background loops (local dev)  |
| `trade-api`                   | HTTP API only                            |
| `submit-signer-gateway`       | Trade submit consumers (Redpanda)        |
| `confirmation-worker`         | Confirmation polling + general job pools |
| `realtime-gateway`            | Trade realtime fanout + HTTP if needed   |
| `market-snapshot-worker`      | Market snapshot aggregation              |
| `market-read-indexer`         | External market read indexing            |
| `launchpad-indexer`           | Launchpad / pool indexing                |
| `read-model-transformer`      | Redpanda → Redis/ClickHouse transforms   |
| `external-market-feed-worker` | External OHLC / Jupiter-backed feeds     |

---

## Technology stack

### Core

| Layer            | Technology                              |
| ---------------- | --------------------------------------- |
| Language         | Rust (2021 edition)                     |
| Async runtime    | Tokio                                   |
| HTTP / WebSocket | Axum 0.8, tower, tower-http             |
| API docs         | utoipa + Swagger UI (`/swagger-ui`)     |
| Config           | figment, dotenvy, environment variables |

### Data & caching

| Component                     | Technology                                   |
| ----------------------------- | -------------------------------------------- |
| Primary database              | PostgreSQL 16+                               |
| ORM / queries                 | SQLx 0.7 (offline `SQLX_OFFLINE` for CI)     |
| Migrations                    | `migrations/` (squashed) + `migrator` crate  |
| Cache / sessions / job queues | Redis 7+                                     |
| L1 cache                      | moka (in-process)                            |
| Analytics OLAP                | ClickHouse (charts v2, portfolio OHLC)       |
| Object storage                | AWS S3 + CloudFront (avatars, static assets) |

### Messaging & streaming (events, not video)

| Component              | Technology                                               |
| ---------------------- | -------------------------------------------------------- |
| Event broker           | Redpanda (Kafka-compatible)                              |
| Trading pipeline crate | `trading-stream` (producers/consumers, OHLC transformer) |
| Notification events    | `notifications-consumer` → Redis job queues              |

Typical Redpanda topic families (prefix `streamfun.`):

- `raw.trades`, `raw.tokens` — chain-indexed events
- `derived.ohlc`, `derived.aggregations`, `derived.market_snapshots` — read models
- `orders.pending`, `orders.execution`, `orders.completed` — trade lifecycle
- `trade.confirmations` — confirmation plane
- `notifications.wallet_events`, `notifications.token_events`, `notifications.user_events` — push/in-app notifications

### Blockchain & trading

| Component       | Technology                                           |
| --------------- | ---------------------------------------------------- |
| Chain           | Solana                                               |
| SDKs            | solana-sdk, solana-client, yellowstone-grpc (Geyser) |
| Launchpad / STM | stream.fun on-chain program (`token-trading` crate)  |
| External swaps  | Jupiter (and configured external majors)             |
| Wallet auth     | Privy (embedded + server wallets)                    |
| Metadata        | Irys (Arweave uploads for token metadata)            |
| Fiat on-ramp    | MoonPay (signed widget URLs + webhooks)              |

### Auth & security

| Feature        | Implementation                                        |
| -------------- | ----------------------------------------------------- |
| Sessions / JWT | jsonwebtoken, tower-sessions (Redis store)            |
| Mobile PIN     | Device PIN store (hashed)                             |
| Rate limiting  | Redis-backed middleware                               |
| Secrets        | Env-based keys (JWT, vanity keypair encryption, etc.) |

### Observability

| Tool                 | Use                                                |
| -------------------- | -------------------------------------------------- |
| tracing              | Structured logs                                    |
| metrics + Prometheus | HTTP `/metrics`, job and trading lifecycle metrics |
| Sentry               | Error tracking (staging/production)                |
| OpenTelemetry        | Optional OTLP export                               |

---

## Workspace crates

| Crate                      | Role                                                                          |
| -------------------------- | ----------------------------------------------------------------------------- |
| **api**                    | Main HTTP/WebSocket server, handlers, jobs, services (`trade_backend` binary) |
| **db**                     | PostgreSQL access (users, tokens, trades v2, browse, notifications, …)        |
| **cache**                  | Redis abstractions (sessions, trading cache, OHLC, rate limits)               |
| **shared**                 | Common types, errors, pagination, middleware helpers                          |
| **user**                   | User service orchestration                                                    |
| **wallet**                 | Wallet challenges / signing helpers                                           |
| **token-trading**          | Solana instructions, quotes, swaps, launchpad integration                     |
| **trading-stream**         | Redpanda producers/consumers, OHLC transformer binary                         |
| **indexer**                | On-chain trade/token indexing into Postgres + Redpanda                        |
| **wallet-indexer**         | Wallet balance / activity indexing                                            |
| **notifications-consumer** | Consumes notification topics → enqueues API jobs                              |
| **storage**                | S3 uploads (profile images)                                                   |
| **privy**                  | Privy API client                                                              |
| **vanity-keypair**         | Pool of pre-generated vanity addresses                                        |
| **launchpad-cron**         | Scheduled launchpad maintenance                                               |
| **migrator**               | Standalone migration runner                                                   |

---

## API surface (summary)

| Area             | Base path                 | Notes                                                                     |
| ---------------- | ------------------------- | ------------------------------------------------------------------------- |
| Health / metrics | `/health`, `/metrics`     | Unversioned                                                               |
| REST v1          | `/api/v1/*`               | Auth, users, token, chart, browse, wallets, MoonPay, notifications, admin |
| REST v2          | `/api/v2/*`               | Chart v2, canonical trading                                               |
| WebSocket        | `/ws/v1`, `/ws/trader/v1` | Unified channels: `ohlc:`, `trades:`, `token:`, balances, portfolio       |
| Notifications WS | `/ws/notifications`       | Per-user notification stream                                              |
| OpenAPI          | `/swagger-ui`             | Interactive docs                                                          |

---

## Local development

### Prerequisites

- Rust stable (see `rust-toolchain.toml` if present)
- Docker (for Postgres, Redis, Redpanda, ClickHouse)
- `sqlx-cli` optional; migrations run via `make migrate`

### Quick start

```bash
# One-time: DB + Redis + migrations + build
make setup

# API + dependencies (Postgres, Redis, Redpanda, ClickHouse)
make services-start-trading
make dev

# Or run API only after services are up (`make start` also seeds dev users)
make start
```

`make start` and `make dev` run `seed-dev-users` against your local `streamfun` database: `streamer_dev`, `viewer_dev1`, `viewer_dev2` (IDs in `init-db/02-seed_dev_users.sql`). Use dev login with `DEV_AUTH_TOKEN` from `.env` (default `secret123`).

### Common commands

```bash
make services-start          # Postgres + Redis + Redpanda (+ Kafka topics)
make start                   # Services + seed dev users + API/indexer in background
make seed-dev-users          # Re-apply local dev users only (streamer_dev, viewer_dev1/2)
make services-start-trading  # + Redpanda + ClickHouse (+ topic bootstrap)
make services-stop-trading

make migrate                 # Bootstrap empty DB + apply SQL migrations
make migrate-info
make migrate-new NAME=...    # New incremental migration

make dev                     # Run API with logs (foreground)
make stop / make restart

# Trading transformer (separate process)
make transformer

# Wallet indexer
make wallet-indexer

# Notifications consumer
cargo run -p notifications-consumer
```

### Build checks

```bash
# Offline SQLx (no live DB required)
SQLX_OFFLINE=true cargo check --workspace

SQLX_OFFLINE=true cargo build -p api --bin trade_backend
```

Copy `.env.example` to `.env` and set at minimum:

- `DATABASE_URL`, `REDIS_URL`
- `JWT_SECRET` (use `openssl rand -base64 32`)
- `ENVIRONMENT=local`
- Trading flags as needed: `TRADING_REDPANDA_ENABLED`, `REDPANDA_BROKERS`, etc.

---

## Security notes

- HTTPS in production; never commit `.env` or keys
- Parameterized SQL via SQLx
- Rate limiting on API routes
- CORS configured per `ENVIRONMENT`
- `JWT_SECRET` and `VANITY_KEYPAIR_ENCRYPTION_KEY` required outside local
- `DEV_AUTH_TOKEN` and `ADMIN_PUBLIC_IN_STAGING` are local/staging only

---

## License

Proprietary — internal use unless otherwise specified.
