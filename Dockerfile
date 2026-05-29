# Stage 1: Chef - Prepare recipe for dependency caching
FROM rust:1.88-slim AS chef
RUN cargo install cargo-chef
WORKDIR /app

# Stage 2: Planner - Generate dependency recipe
FROM chef AS planner
COPY Cargo.toml Cargo.lock ./
COPY crates/ ./crates/
RUN cargo chef prepare --recipe-path recipe.json

# Stage 3: Builder - Build dependencies (cached) then app
FROM chef AS builder

# Install build dependencies
RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    libsasl2-dev \
    cmake \
    g++ \
    curl \
    protobuf-compiler \
    libprotobuf-dev \
    zlib1g-dev \
    && rm -rf /var/lib/apt/lists/*

# Copy and build dependencies (cached layer)
COPY --from=planner /app/recipe.json recipe.json
RUN cargo chef cook --release --recipe-path recipe.json

# Copy source code and build app (only this rebuilds on code changes)
COPY Cargo.toml Cargo.lock ./
COPY crates/ ./crates/
COPY migrations/ ./migrations/
COPY .sqlx/ ./.sqlx/

ENV SQLX_OFFLINE=true
RUN cargo build --release --bin trade_backend

# Stage 4: Runtime
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    curl \
    ffmpeg \
    nodejs \
    npm \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy and install Node.js dependencies for Irys upload
COPY package.json package-lock.json* ./
RUN npm ci --only=production || npm install --only=production

# Copy scripts
COPY scripts/ /app/scripts/

# Copy the binary
COPY --from=builder /app/target/release/trade_backend /usr/local/bin/trade_backend

# Copy migration files
COPY --from=builder /app/migrations /migrations

EXPOSE 3000

CMD ["trade_backend"]
