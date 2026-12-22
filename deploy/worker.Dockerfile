# syntax=docker/dockerfile:1.7
#
# Multi-stage distroless build for `salt-worker` with cargo-chef layer caching.

ARG RUST_VERSION=1.90
ARG DEBIAN_RELEASE=bookworm

FROM rust:${RUST_VERSION}-slim-${DEBIAN_RELEASE} AS chef
WORKDIR /app
RUN cargo install cargo-chef --locked --version 0.1.68

FROM chef AS planner
COPY Cargo.toml rustfmt.toml ./
COPY crates ./crates
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS builder
RUN apt-get update \
 && apt-get install -y --no-install-recommends pkg-config libssl-dev ca-certificates \
 && rm -rf /var/lib/apt/lists/*

COPY --from=planner /app/recipe.json recipe.json
RUN cargo chef cook --release --recipe-path recipe.json --package salt-worker

COPY Cargo.toml rustfmt.toml ./
COPY crates ./crates
RUN cargo build --release -p salt-worker \
 && strip target/release/salt-worker

FROM gcr.io/distroless/cc-debian12:nonroot
USER nonroot:nonroot
WORKDIR /work

COPY --from=builder /app/target/release/salt-worker /usr/local/bin/salt-worker

ENV RUST_LOG=info \
    SALT_WORKER_POLL_MS=500

ENTRYPOINT ["/usr/local/bin/salt-worker"]
