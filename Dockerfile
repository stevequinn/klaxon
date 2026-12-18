# Multi-stage build for minimal Klaxon container footprint
FROM rust:1.85-slim-bookworm AS builder

WORKDIR /usr/src/klaxon

RUN apt-get update \
    && apt-get install -y --no-install-recommends pkg-config ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Cache dependency compilation
COPY Cargo.toml Cargo.lock ./
COPY migrations ./migrations
RUN mkdir -p src \
    && echo "fn main() {}" > src/main.rs \
    && touch src/lib.rs \
    && cargo build --release \
    && rm -rf src

# Build actual Klaxon binary
COPY src ./src
RUN touch src/lib.rs src/main.rs \
    && cargo build --release --bin klaxon \
    && strip /usr/src/klaxon/target/release/klaxon

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home --home-dir /var/lib/klaxon klaxon \
    && mkdir -p /data /etc/klaxon \
    && chown -R klaxon:klaxon /data /etc/klaxon

COPY --from=builder /usr/src/klaxon/target/release/klaxon /usr/local/bin/klaxon
COPY config.example.toml /etc/klaxon/config.toml

USER klaxon
WORKDIR /data

EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/klaxon"]
CMD ["run", "--config", "/etc/klaxon/config.toml"]
