# syntax=docker/dockerfile:1

FROM node:22-bookworm-slim AS ui
WORKDIR /build/tracelake-ui
COPY tracelake-ui/package.json tracelake-ui/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY tracelake-ui/ ./
RUN npm run build

FROM rust:1.96-bookworm AS build
WORKDIR /build
COPY . .
RUN cargo build --release --locked -p tracelake-server

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --home-dir /data --shell /usr/sbin/nologin tracelake \
    && install -d -o tracelake -g tracelake /data /app
COPY --from=build --chown=10001:10001 /build/target/release/tracelake-server /usr/local/bin/tracelake-server
COPY --from=ui --chown=10001:10001 /build/tracelake-ui/dist /app/ui
ENV TRACELAKE_ADDR=0.0.0.0:8080 \
    TRACELAKE_DATA_DIR=/data \
    TRACELAKE_UI_DIR=/app/ui
VOLUME ["/data"]
EXPOSE 8080
USER 10001
HEALTHCHECK --interval=30s --timeout=3s --start-period=30s --retries=3 \
    CMD curl --fail --silent --show-error http://127.0.0.1:8080/health || exit 1
ENTRYPOINT ["tracelake-server"]
