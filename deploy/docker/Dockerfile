# syntax=docker/dockerfile:1.7
# Multi-stage source build for MountainSea (Binance USD-M Testnet / Demo + Control Plane).
#
# Build context MUST be the parent directory containing BOTH `mountainsea/` and sibling
# `nautilus_trader/` (default `../../..` from `deploy/docker/docker-compose.yml`), because
# `mountainsea/Cargo.toml` references `../nautilus_trader/crates/*`.
#
# Security guarantees:
# - `trading-worker-testnet` is compiled strictly with `--no-default-features --features binance-usdm-exec`
#   (Mainnet `binance-usdm-live-exec` is NEVER compiled into this image).
# - `control-api` contains zero Nautilus runtime dependencies and never receives exchange API keys.
# - Both runtime images run as dedicated non-root users on minimal `debian:bookworm-slim`.

ARG RUST_IMAGE=rust:1.100.1-bookworm
ARG RUNTIME_IMAGE=debian:bookworm-slim

FROM ${RUST_IMAGE} AS builder

ARG CARGO_BUILD_JOBS=2
ARG HTTP_PROXY
ARG HTTPS_PROXY
ARG NO_PROXY

ENV CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS} \
    CARGO_TERM_COLOR=never

RUN if [ -z "${HTTP_PROXY:-}" ]; then unset HTTP_PROXY; fi; \
    if [ -z "${HTTPS_PROXY:-}" ]; then unset HTTPS_PROXY; fi; \
    if [ -z "${NO_PROXY:-}" ]; then unset NO_PROXY; fi; \
    apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
        ca-certificates \
        clang \
        cmake \
        libclang-dev \
        libssl-dev \
        pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src

# Copy sibling nautilus_trader and mountainsea sources (filtered by Dockerfile.dockerignore).
COPY nautilus_trader /src/nautilus_trader
COPY mountainsea /src/mountainsea

WORKDIR /src/mountainsea

RUN --mount=type=cache,id=mountainsea-cargo-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=mountainsea-cargo-git,target=/usr/local/cargo/git \
    --mount=type=cache,id=mountainsea-cargo-target,target=/src/mountainsea/target,sharing=locked \
    set -eux; \
    if [ -z "${HTTP_PROXY:-}" ]; then unset HTTP_PROXY; fi; \
    if [ -z "${HTTPS_PROXY:-}" ]; then unset HTTPS_PROXY; fi; \
    if [ -z "${NO_PROXY:-}" ]; then unset NO_PROXY; fi; \
    mkdir -p /out/bin; \
    cargo build --release \
        -p mountainsea-control \
        --features sqlite \
        --bin mountainsea-control-api; \
    cargo build --release \
        -p mountainsea-cli \
        --features binance-usdm-exec \
        --bin mountainsea-cli; \
    cargo build --release \
        -p mountainsea-worker \
        --no-default-features \
        --features binance-usdm-exec \
        --bin mountainsea-trading-worker; \
    cp target/release/mountainsea-control-api /out/bin/; \
    cp target/release/mountainsea-cli /out/bin/; \
    cp target/release/mountainsea-trading-worker /out/bin/; \
    (strip /out/bin/mountainsea-control-api /out/bin/mountainsea-cli /out/bin/mountainsea-trading-worker || true); \
    test -x /out/bin/mountainsea-control-api; \
    test -x /out/bin/mountainsea-cli; \
    test -x /out/bin/mountainsea-trading-worker

# ------------------------------------------------------------------------------
# Runtime target 1: Control Plane HTTP API + CLI (zero Nautilus, zero exchange secrets)
# ------------------------------------------------------------------------------
FROM ${RUNTIME_IMAGE} AS control-api

RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 mountainsea \
    && useradd --system --uid 10001 --gid mountainsea --home-dir /var/lib/mountainsea --shell /usr/sbin/nologin mountainsea \
    && install -d -o mountainsea -g mountainsea -m 0750 /var/lib/mountainsea/control /var/log/mountainsea /opt/mountainsea/bin /opt/mountainsea/examples /opt/mountainsea/scripts

COPY --from=builder /out/bin/mountainsea-control-api /opt/mountainsea/bin/mountainsea-control-api
COPY --from=builder /out/bin/mountainsea-cli /opt/mountainsea/bin/mountainsea-cli
COPY mountainsea/examples/binance-usdm-btc-testnet-demo.toml /opt/mountainsea/examples/
COPY mountainsea/examples/binance-usdm-btc-testnet-ewo-lambo-s1.toml /opt/mountainsea/examples/
COPY mountainsea/examples/binance-usdm-btc-testnet-ewo-lambo-s2.toml /opt/mountainsea/examples/
COPY mountainsea/deploy/docker/scripts/render-run-spec.sh /opt/mountainsea/scripts/render-run-spec.sh

RUN chmod 0755 \
        /opt/mountainsea/bin/mountainsea-control-api \
        /opt/mountainsea/bin/mountainsea-cli \
        /opt/mountainsea/scripts/render-run-spec.sh

ENV PATH="/opt/mountainsea/bin:${PATH}" \
    MOUNTAINSEA_CONTROL_STORAGE="sqlite"

USER mountainsea:mountainsea
WORKDIR /var/lib/mountainsea

EXPOSE 8080

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=5 \
    CMD curl -fsS http://127.0.0.1:8080/healthz >/dev/null || exit 1

ENTRYPOINT ["/bin/sh", "-c", "exec /opt/mountainsea/bin/mountainsea-control-api --state-dir /var/lib/mountainsea/control --storage \"${MOUNTAINSEA_CONTROL_STORAGE:-sqlite}\" --bind 0.0.0.0:8080"]

# ------------------------------------------------------------------------------
# Runtime target 2: Isolated Binance USD-M Testnet / Demo Trading Worker
# ------------------------------------------------------------------------------
FROM ${RUNTIME_IMAGE} AS trading-worker-testnet

RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10002 mountainsea-testnet \
    && useradd --system --uid 10002 --gid mountainsea-testnet --home-dir /var/lib/mountainsea-testnet --shell /usr/sbin/nologin mountainsea-testnet \
    && install -d -o mountainsea-testnet -g mountainsea-testnet -m 0750 /var/lib/mountainsea-testnet /var/log/mountainsea /opt/mountainsea-testnet/bin /opt/mountainsea-testnet/examples /opt/mountainsea-testnet/scripts

COPY --from=builder /out/bin/mountainsea-trading-worker /opt/mountainsea-testnet/bin/mountainsea-trading-worker
COPY mountainsea/examples/binance-usdm-btc-testnet-demo.toml /opt/mountainsea-testnet/examples/
COPY mountainsea/examples/binance-usdm-btc-testnet-ewo-lambo-s1.toml /opt/mountainsea-testnet/examples/
COPY mountainsea/examples/binance-usdm-btc-testnet-ewo-lambo-s2.toml /opt/mountainsea-testnet/examples/
COPY mountainsea/deploy/docker/scripts/render-run-spec.sh /opt/mountainsea-testnet/scripts/render-run-spec.sh
COPY mountainsea/deploy/docker/scripts/entrypoint-testnet-worker.sh /opt/mountainsea-testnet/scripts/entrypoint-testnet-worker.sh

RUN chmod 0755 \
        /opt/mountainsea-testnet/bin/mountainsea-trading-worker \
        /opt/mountainsea-testnet/scripts/render-run-spec.sh \
        /opt/mountainsea-testnet/scripts/entrypoint-testnet-worker.sh

ENV PATH="/opt/mountainsea-testnet/bin:${PATH}" \
    RUST_LOG="info" \
    MOUNTAINSEA_LIVE_EXECUTION_ARMED="false"

USER mountainsea-testnet:mountainsea-testnet
WORKDIR /var/lib/mountainsea-testnet

STOPSIGNAL SIGINT

ENTRYPOINT ["/opt/mountainsea-testnet/scripts/entrypoint-testnet-worker.sh"]
