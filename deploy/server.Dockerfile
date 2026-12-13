# Multi-stage distroless build for `salt-server`.
FROM rust:1.83-slim-bookworm AS builder
WORKDIR /app

COPY Cargo.toml rustfmt.toml ./
COPY crates ./crates

RUN cargo build --release -p salt-server

FROM gcr.io/distroless/cc-debian12
USER nonroot:nonroot
WORKDIR /work

COPY --from=builder /app/target/release/salt-server /usr/local/bin/salt-server

EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/salt-server"]
