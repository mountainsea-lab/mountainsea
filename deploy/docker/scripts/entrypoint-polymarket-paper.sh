#!/bin/sh
# Container entrypoint for `mountainsea-trading-worker-polymarket-paper`.
#
# Security design:
# 1. Hard-enforces `MOUNTAINSEA_LIVE_EXECUTION_ARMED=false`.
# 2. Runs strictly on a binary compiled with `--no-default-features --features "paper-live-node,polymarket-data"`
#    (Mainnet `polymarket-live-exec` is NEVER compiled in).
# 3. Scrubs any accidental Polymarket/Binance credential environment variables before `exec`.
# 4. Never echoes control tokens or proxy credentials to stdout/stderr.
set -eu

export MOUNTAINSEA_LIVE_EXECUTION_ARMED="false"

# Defense in depth: ensure no wallet or exchange secrets exist in process environment.
unset POLYMARKET_PRIVATE_KEY POLYMARKET_API_KEY POLYMARKET_API_SECRET POLYMARKET_PASSPHRASE POLYMARKET_FUNDER
unset POLYMARKET_LIVE_PRIVATE_KEY POLYMARKET_LIVE_API_KEY POLYMARKET_LIVE_API_SECRET POLYMARKET_LIVE_PASSPHRASE POLYMARKET_LIVE_FUNDER
unset BINANCE_API_KEY BINANCE_API_SECRET BINANCE_SIM_API_KEY BINANCE_SIM_API_SECRET

if [ -z "${MOUNTAINSEA_DATA_PROXY_URL:-}" ]; then
    unset MOUNTAINSEA_DATA_PROXY_URL
fi

WORKER_BIN="/opt/mountainsea-pm-paper/bin/mountainsea-trading-worker"
WORKER_MODE="${MOUNTAINSEA_WORKER_MODE:-control-run}"

case "$WORKER_MODE" in
    control-run)
        API_URL="${MOUNTAINSEA_CONTROL_API_URL:-http://control-api-polymarket:8080}"
        RUN_ID="${MOUNTAINSEA_RUN_ID:?MOUNTAINSEA_RUN_ID must be set}"
        WORKER_ID="${MOUNTAINSEA_WORKER_ID:-docker-pm-paper-worker}"
        POLL_MS="${MOUNTAINSEA_WORKER_POLL_MS:-250}"
        LEASE_TTL_MS="${MOUNTAINSEA_WORKER_LEASE_TTL_MS:-15000}"

        echo "mountainsea-docker: starting polymarket-paper worker (mode=control-run run_id=${RUN_ID} worker_id=${WORKER_ID})"
        exec "$WORKER_BIN" \
            control-run \
            --api-url "$API_URL" \
            --run-id "$RUN_ID" \
            --poll-ms "$POLL_MS" \
            --worker-id "$WORKER_ID" \
            --lease-ttl-ms "$LEASE_TTL_MS"
        ;;
    paper-run)
        PRESET="${POLYMARKET_STRATEGY_PRESET:-quote-mm}"
        SPEC_FILE="/run/mountainsea/polymarket-paper-spec.toml"
        umask 077
        /opt/mountainsea-pm-paper/scripts/render-polymarket-spec.sh "$PRESET" "$SPEC_FILE"
        chmod 0600 "$SPEC_FILE"

        echo "mountainsea-docker: starting polymarket-paper worker (mode=paper-run preset=${PRESET})"
        exec "$WORKER_BIN" \
            paper-run \
            "$SPEC_FILE"
        ;;
    *)
        echo "fatal: unsupported MOUNTAINSEA_WORKER_MODE='${WORKER_MODE}' (expected control-run or paper-run)." >&2
        exit 2
        ;;
esac
