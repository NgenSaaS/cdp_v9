# syntax=docker/dockerfile:1
FROM rust:1.100.1-bookworm AS build
WORKDIR /workspace
COPY Cargo.toml Cargo.lock ./
COPY apps ./apps
COPY crates ./crates
# Solution templates are compiled into the binary (pipeline init).
COPY templates ./templates
# ODBC (Oracle, Db2, SAP HANA) links unixODBC, and DataFusion runs joins,
# lookups, aggregates and windows, and object-store reads and writes S3, Azure
# and GCS; build with FEATURES="" for a Lean binary.
ARG FEATURES="odbc datafusion object-store"
RUN apt-get update && apt-get install -y --no-install-recommends unixodbc-dev && rm -rf /var/lib/apt/lists/*
RUN cargo build --release --locked -p pipeline-cli --features "${FEATURES}"

FROM debian:bookworm-slim AS runtime
# The driver manager only: add the vendor's ODBC driver (Oracle Instant Client,
# IBM Data Server Driver, SAP HANA client) in an image built from this one.
RUN apt-get update && apt-get install -y --no-install-recommends unixodbc ca-certificates && rm -rf /var/lib/apt/lists/*
RUN useradd --system --create-home --uid 10001 platform \
    && mkdir -p /work && chown platform:platform /work
COPY --from=build /workspace/target/release/pipeline-cli /usr/local/bin/pipeline
USER platform
WORKDIR /work
ENTRYPOINT ["/usr/local/bin/pipeline"]
