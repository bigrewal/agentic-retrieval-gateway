# Stage 1: Builder
FROM rust:1.88 AS builder

RUN apt-get update && apt-get install -y protobuf-compiler && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy workspace manifests for dependency caching
COPY Cargo.toml Cargo.lock ./
COPY common/Cargo.toml common/Cargo.toml
COPY gateway/Cargo.toml gateway/Cargo.toml
COPY ingester/Cargo.toml ingester/Cargo.toml
COPY llm_orchestrator/Cargo.toml llm_orchestrator/Cargo.toml
COPY protos/Cargo.toml protos/Cargo.toml
COPY retriever/Cargo.toml retriever/Cargo.toml

# Create dummy source files so cargo can resolve the workspace and cache dependencies
RUN mkdir -p common/src gateway/src ingester/src llm_orchestrator/src protos/src retriever/src && \
    echo "fn main() {}" > gateway/src/main.rs && \
    touch common/src/lib.rs ingester/src/lib.rs llm_orchestrator/src/lib.rs protos/src/lib.rs retriever/src/lib.rs

# Copy protos build.rs and proto files (needed for tonic-build during dependency resolution)
COPY protos/build.rs protos/build.rs
COPY protos/proto protos/proto

# Build dependencies only (this layer gets cached)
RUN cargo build --release -p gateway 2>/dev/null || true

# Copy real source code
COPY . .

# Touch all source files so cargo knows they changed
RUN find . -name "*.rs" -exec touch {} + && \
    cargo build --release -p gateway

# Stage 2: Runtime
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y libssl3 ca-certificates && rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/target/release/gateway /usr/local/bin/gateway

# Copy migrations so sqlx::migrate! can find them at build time (they're embedded in the binary)
# but we also keep them available in case of runtime needs
COPY --from=builder /app/common/migrations /app/common/migrations

EXPOSE 50051

CMD ["gateway"]
