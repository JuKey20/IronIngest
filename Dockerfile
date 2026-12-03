# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS builder

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    cmake \
    pkg-config \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock build.rs ./
COPY src ./src
COPY database ./database

RUN cargo build --release --bin IronIngest

FROM gcr.io/distroless/cc-debian12:nonroot AS runtime

WORKDIR /app

COPY --from=builder /app/target/release/IronIngest /usr/local/bin/IronIngest

ENV APP_ENV=production \
    LOG_LEVEL=info \
    HTTP_METRICS_PORT=9100

EXPOSE 9100

USER nonroot:nonroot

ENTRYPOINT ["/usr/local/bin/IronIngest"]
CMD ["ingest:work"]
