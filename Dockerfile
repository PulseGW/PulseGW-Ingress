# syntax=docker/dockerfile:1
ARG RUST_VERSION=1.100
ARG DEBIAN_VERSION=bookworm

FROM rust:${RUST_VERSION}-${DEBIAN_VERSION} AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock* ./
COPY src ./src
RUN cargo build --release && strip target/release/pulsegw-ingress

FROM debian:${DEBIAN_VERSION}-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --shell /usr/sbin/nologin pulsegw
COPY --from=builder /src/target/release/pulsegw-ingress /usr/local/bin/pulsegw-ingress
USER pulsegw
ENTRYPOINT ["/usr/local/bin/pulsegw-ingress"]
