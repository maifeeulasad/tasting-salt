# syntax=docker/dockerfile:1.7
#
# Multi-stage distroless build for `salt-server` with cargo-chef layer caching.
#
# Pass `--build-arg FEATURES=postgres` to compile with the PostgresStorage
# backend. The default build stays FS-only so the image works without a
# Postgres connection.

ARG RUST_VERSION=1.90
ARG DEBIAN_RELEASE=bookworm
ARG FEATURES=""

FROM rust:${RUST_VERSION}-slim-${DEBIAN_RELEASE} AS chef
WORKDIR /app
RUN cargo install cargo-chef --locked --version 0.1.68

# ---- stage 1: plan dependencies ----
FROM chef AS planner
COPY Cargo.toml rustfmt.toml ./
COPY crates ./crates
RUN cargo chef prepare --recipe-path recipe.json

# ---- stage 2: build (dep layer is cached independently of source edits) ----
FROM chef AS builder
ARG FEATURES
# Install the handful of system libs sqlx/rustls transitively need. Kept out
# of the chef base so the planner stage stays tiny.
RUN apt-get update \
 && apt-get install -y --no-install-recommends pkg-config libssl-dev ca-certificates \
 && rm -rf /var/lib/apt/lists/*

COPY --from=planner /app/recipe.json recipe.json
RUN if [ -n "${FEATURES}" ]; then \
      cargo chef cook --release --recipe-path recipe.json --package salt-server --features "${FEATURES}"; \
    else \
      cargo chef cook --release --recipe-path recipe.json --package salt-server; \
    fi

COPY Cargo.toml rustfmt.toml ./
COPY crates ./crates
RUN if [ -n "${FEATURES}" ]; then \
      cargo build --release -p salt-server --features "${FEATURES}"; \
    else \
      cargo build --release -p salt-server; \
    fi \
 && strip target/release/salt-server

# ---- stage 3: runtime ----
FROM gcr.io/distroless/cc-debian12:nonroot
USER nonroot:nonroot
WORKDIR /work

COPY --from=builder /app/target/release/salt-server /usr/local/bin/salt-server

EXPOSE 8080
ENV PORT=8080 \
    RUST_LOG=info

# OCI labels — picked up by registries and GitHub's package UI.
LABEL org.opencontainers.image.title="tasting-salt server" \
      org.opencontainers.image.description="Axum HTTP + SSE cloud server for Tasting Salt" \
      org.opencontainers.image.source="https://github.com/maifeeulasad/tasting-salt" \
      org.opencontainers.image.licenses="MIT"

ENTRYPOINT ["/usr/local/bin/salt-server"]
