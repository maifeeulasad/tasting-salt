# syntax=docker/dockerfile:1.7
#
# Multi-stage distroless build for the `salt` CLI with cargo-chef layer caching.
#
# Produces `/usr/local/bin/salt` in a distroless-cc image. The default working
# directory is `/work` — mount a volume there and invoke the CLI like:
#
#     docker run --rm -v "$PWD:/work" ghcr.io/maifeeulasad/salt:latest \
#         run examples/hello.api.yaml --json

ARG RUST_VERSION=1.90
ARG DEBIAN_RELEASE=bookworm

FROM rust:${RUST_VERSION}-slim-${DEBIAN_RELEASE} AS chef
WORKDIR /app
RUN cargo install cargo-chef --locked --version 0.1.68

# ---- stage 1: plan dependencies ----
FROM chef AS planner
COPY Cargo.toml rustfmt.toml ./
COPY crates ./crates
RUN cargo chef prepare --recipe-path recipe.json

# ---- stage 2: build ----
FROM chef AS builder
RUN apt-get update \
 && apt-get install -y --no-install-recommends pkg-config libssl-dev ca-certificates \
 && rm -rf /var/lib/apt/lists/*

COPY --from=planner /app/recipe.json recipe.json
RUN cargo chef cook --release --recipe-path recipe.json --package salt-cli

COPY Cargo.toml rustfmt.toml ./
COPY crates ./crates
RUN cargo build --release -p salt-cli \
 && strip target/release/salt

# ---- stage 3: runtime ----
FROM gcr.io/distroless/cc-debian12:nonroot
USER nonroot:nonroot
WORKDIR /work

COPY --from=builder /app/target/release/salt /usr/local/bin/salt

ENV RUST_LOG=warn

LABEL org.opencontainers.image.title="tasting-salt CLI" \
      org.opencontainers.image.description="salt CLI for Tasting Salt API testing and workflow orchestration" \
      org.opencontainers.image.source="https://github.com/maifeeulasad/tasting-salt" \
      org.opencontainers.image.licenses="MIT"

ENTRYPOINT ["/usr/local/bin/salt"]
CMD ["--help"]
