# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS builder
WORKDIR /src
COPY . .
RUN cargo build --release --manifest-path app/Cargo.toml --bin koma-server

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 999 koma \
    && useradd --system --uid 999 --gid 999 --home-dir /data --create-home --shell /usr/sbin/nologin koma

COPY --from=builder /src/target/release/koma-server /usr/local/bin/koma-server

VOLUME ["/data"]
EXPOSE 4567
USER koma

ENTRYPOINT ["/usr/local/bin/koma-server", "-Dsuwayomi.tachidesk.config.server.rootDir=/data", "-Dsuwayomi.tachidesk.config.server.initialOpenInBrowserEnabled=false"]
