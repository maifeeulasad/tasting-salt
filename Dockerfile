# Multi-stage distroless build for the `salt` CLI binary.
FROM rust:1.83-slim-bookworm AS builder
WORKDIR /app

COPY Cargo.toml rustfmt.toml ./
COPY crates ./crates

RUN cargo build --release -p salt-cli

FROM gcr.io/distroless/cc-debian12
USER nonroot:nonroot
WORKDIR /work

COPY --from=builder /app/target/release/salt /usr/local/bin/salt

ENTRYPOINT ["/usr/local/bin/salt"]
CMD ["--help"]
