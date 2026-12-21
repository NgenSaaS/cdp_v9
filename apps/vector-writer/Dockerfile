# syntax=docker/dockerfile:1
# The vector writer (E29): its own image, so it can be deployed, scaled and updated apart from
# the platform. Build from the repository root:
#   docker build -f apps/vector-writer/Dockerfile -t vector-writer .
FROM rust:1.100.1-bookworm AS build
WORKDIR /workspace
COPY Cargo.toml Cargo.lock ./
COPY apps ./apps
COPY crates ./crates
COPY templates ./templates
RUN cargo build --release --locked -p vector-writer --features mongodb

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
RUN useradd --system --create-home --uid 10002 vectorwriter
COPY --from=build /workspace/target/release/vector-writer /usr/local/bin/vector-writer
USER vectorwriter
EXPOSE 9120
ENV VECTOR_WRITER_CONFIG=/etc/vector-writer/config.yaml
ENTRYPOINT ["/usr/local/bin/vector-writer"]
CMD ["run"]
