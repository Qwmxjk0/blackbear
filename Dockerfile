FROM rust:1.85-bookworm@sha256:e51d0265072d2d9d5d320f6a44dde6b9ef13653b035098febd68cce8fa7c0bc4 AS builder
RUN apt-get update \
    && apt-get install -y --no-install-recommends pkg-config libssl-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --locked --release -p blackbear-node

FROM debian:bookworm-slim@sha256:88200866dfff7ea7f5cbcb6ec7c8a701889efe6fe859fe64d6990e4b07ea4171 AS runtime
LABEL org.opencontainers.image.source="https://github.com/Qwmxjk0/blackbear" \
      org.opencontainers.image.licenses="AGPL-3.0-only"
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libssl3 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home blackbear
COPY --from=builder /src/target/release/blackbear-node /usr/local/bin/blackbear-node
COPY LICENSE /usr/share/licenses/blackbear/LICENSE
RUN mkdir -p /var/lib/blackbear/control /var/lib/blackbear/outbox /var/lib/blackbear/exports /etc/blackbear \
    && chown -R blackbear:blackbear /var/lib/blackbear /etc/blackbear
USER blackbear
EXPOSE 3000
STOPSIGNAL SIGTERM
ENTRYPOINT ["blackbear-node"]
