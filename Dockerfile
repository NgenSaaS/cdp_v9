# syntax=docker/dockerfile:1
FROM rust:1.100.1-bookworm AS build
WORKDIR /workspace
COPY Cargo.toml Cargo.lock ./
COPY apps ./apps
COPY crates ./crates
COPY extensions ./extensions
RUN cargo build --release --locked -p pipeline-cli

FROM debian:bookworm-slim AS runtime
RUN useradd --system --create-home --uid 10001 platform
COPY --from=build /workspace/target/release/pipeline-cli /usr/local/bin/pipeline
USER platform
WORKDIR /work
ENTRYPOINT ["/usr/local/bin/pipeline"]
