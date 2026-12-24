#!/usr/bin/env bash
# Build from source (optional) and launch the MountainSea Polymarket Paper/Sandbox Docker stack.
# Requires ZERO wallet private keys or CLOB API secrets.
#
# Usage (from `deploy/docker/`):
#   ./scripts/up-polymarket-paper.sh                             # build + control-api + submit quote-mm gen=1 + paper worker
#   ./scripts/up-polymarket-paper.sh --preset smoke --no-build   # zero-order connectivity smoke
#   ./scripts/up-polymarket-paper.sh --generation 2 --no-build   # restart after graceful stop
#   ./scripts/up-polymarket-paper.sh --direct --preset smoke     # standalone paper-run without control-api
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
DOCKER_DIR="$(cd -- "${SCRIPT_DIR}/.." && pwd)"
ENV_FILE="${DOCKER_DIR}/.env.polymarket"
COMPOSE_FILE="${DOCKER_DIR}/docker-compose.polymarket.yml"

PRESET_OVERRIDE=""
GENERATION="1"
IDEMPOTENCY_KEY=""
DO_BUILD="true"
DIRECT_MODE="false"

while [ "$#" -gt 0 ]; do
    case "$1" in
        --preset)
            PRESET_OVERRIDE="${2:?missing value after --preset}"
            shift 2
            ;;
        --generation)
            GENERATION="${2:?missing value after --generation}"
            shift 2
            ;;
        --idempotency-key)
            IDEMPOTENCY_KEY="${2:?missing value after --idempotency-key}"
            shift 2
            ;;
        --no-build)
            DO_BUILD="false"
            shift
            ;;
        --direct)
            DIRECT_MODE="true"
            shift
            ;;
        -h|--help)
            sed -n '2,9p' "$0"
            exit 0
            ;;
        *)
            echo "error: unknown option '$1'" >&2
            exit 2
            ;;
    esac
done

if [ ! -f "$ENV_FILE" ]; then
    echo "error: ${ENV_FILE} not found." >&2
    echo "Run: cp '${DOCKER_DIR}/.env.polymarket.example' '${ENV_FILE}' && chmod 0600 '${ENV_FILE}'" >&2
    exit 1
fi

set -a
# shellcheck source=/dev/null
. "$ENV_FILE"
set +a

PRESET="${PRESET_OVERRIDE:-${POLYMARKET_PAPER_PRESET:-quote-mm}}"
if [ "$PRESET" = "live-stage1" ]; then
    echo "error: refuse to launch a Live preset via up-polymarket-paper.sh; use up-polymarket-live.sh." >&2
    exit 2
fi

RUN_ID="${POLYMARKET_PAPER_RUN_ID:-example-polymarket-paper-quote-mm}"
BUILD_CTX="${MOUNTAINSEA_BUILD_CONTEXT:-../../..}"
RAW_HOST_LOG_DIR="${POLYMARKET_HOST_LOG_DIR:-./logs-polymarket}"
case "$RAW_HOST_LOG_DIR" in
    /*) HOST_LOG_DIR="$RAW_HOST_LOG_DIR" ;;
    *)  HOST_LOG_DIR="${DOCKER_DIR}/${RAW_HOST_LOG_DIR#./}" ;;
esac

mkdir -p "${HOST_LOG_DIR}/control-api" "${HOST_LOG_DIR}/paper-worker"
if [ "$(id -u)" -eq 0 ]; then
    chown -R 10001:10001 "${HOST_LOG_DIR}/control-api"
    chown -R 10003:10003 "${HOST_LOG_DIR}/paper-worker"
    chmod 0750 "${HOST_LOG_DIR}/control-api" "${HOST_LOG_DIR}/paper-worker"
else
    chmod 0777 "${HOST_LOG_DIR}/control-api" "${HOST_LOG_DIR}/paper-worker" 2>/dev/null || true
fi

if [ "$DO_BUILD" = "true" ]; then
    ABS_CTX="$(cd -- "${DOCKER_DIR}/${BUILD_CTX}" 2>/dev/null && pwd || true)"
    if [ -z "$ABS_CTX" ] || [ ! -d "${ABS_CTX}/mountainsea" ] || [ ! -d "${ABS_CTX}/nautilus_trader" ]; then
        echo "error: source build context '${DOCKER_DIR}/${BUILD_CTX}' must contain both 'mountainsea/' and 'nautilus_trader/'." >&2
        echo "Check MOUNTAINSEA_BUILD_CONTEXT in ${ENV_FILE}." >&2
        exit 1
    fi
fi

compose() {
    docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" "$@"
}

if [ "$DIRECT_MODE" = "true" ]; then
    if [ "$DO_BUILD" = "true" ]; then
        echo "[1/2] Building trading-worker-polymarket-paper image from source..."
        compose --profile paper-direct build trading-worker-polymarket-paper-direct
    fi
    echo "[2/2] Starting standalone Polymarket Paper worker (preset=${PRESET} run_id=${RUN_ID})..."
    POLYMARKET_PAPER_PRESET="$PRESET" compose --profile paper-direct up -d --force-recreate trading-worker-polymarket-paper-direct
    echo "Started trading-worker-polymarket-paper-direct. Inspect logs with:"
    echo "  ${SCRIPT_DIR}/ctl-polymarket.sh logs trading-worker-polymarket-paper-direct"
    echo "  ${SCRIPT_DIR}/ctl-polymarket.sh tail paper"
    echo "  Log dir: ${HOST_LOG_DIR}/paper-worker"
    exit 0
fi

if [ -z "${MOUNTAINSEA_CONTROL_API_TOKEN:-}" ] || [[ "${MOUNTAINSEA_CONTROL_API_TOKEN}" == *REPLACE_WITH_* ]]; then
    echo "error: set MOUNTAINSEA_CONTROL_API_TOKEN in ${ENV_FILE} (e.g. openssl rand -hex 32)." >&2
    exit 1
fi

if [ -z "$IDEMPOTENCY_KEY" ]; then
    IDEMPOTENCY_KEY="docker-pm-paper-${RUN_ID}-gen${GENERATION}"
fi

if [ "$DO_BUILD" = "true" ]; then
    echo "[1/4] Building control-api-polymarket and trading-worker-polymarket-paper images from source..."
    compose --profile paper build control-api-polymarket trading-worker-polymarket-paper
else
    echo "[1/4] Skipping image build (--no-build)."
fi

echo "[2/4] Starting control-api-polymarket and waiting for /healthz..."
compose up -d --wait control-api-polymarket

echo "[3/4] Rendering, validating, and submitting Polymarket Paper run (preset=${PRESET} run_id=${RUN_ID} gen=${GENERATION})..."
compose exec -T \
    -e POLYMARKET_RUN_ID="$RUN_ID" \
    -e POLYMARKET_INSTRUMENTS="${POLYMARKET_INSTRUMENTS:-}" \
    -e POLYMARKET_EVENT_SLUGS="${POLYMARKET_EVENT_SLUGS:-}" \
    -e POLYMARKET_MARKET_SLUGS="${POLYMARKET_MARKET_SLUGS:-}" \
    -e POLYMARKET_UPDOWN_ASSETS="${POLYMARKET_UPDOWN_ASSETS:-}" \
    -e POLYMARKET_UPDOWN_INTERVAL_MINS="${POLYMARKET_UPDOWN_INTERVAL_MINS:-5}" \
    -e POLYMARKET_UPDOWN_PERIODS="${POLYMARKET_UPDOWN_PERIODS:-3}" \
    -e POLYMARKET_UPDOWN_START_OFFSET="${POLYMARKET_UPDOWN_START_OFFSET:-0}" \
    -e MOUNTAINSEA_CONTROL_API_TOKEN="$MOUNTAINSEA_CONTROL_API_TOKEN" \
    control-api-polymarket /bin/sh -eu -c '
        TMP_SPEC="/tmp/pm-paper-spec.toml"
        trap "rm -f \"$TMP_SPEC\"" EXIT
        /opt/mountainsea/scripts/render-polymarket-spec.sh "$1" "$TMP_SPEC"
        /opt/mountainsea/bin/mountainsea-cli validate "$TMP_SPEC"
        /opt/mountainsea/bin/mountainsea-cli control submit-paper "$TMP_SPEC" \
            --generation "$2" \
            --idempotency-key "$3" \
            --api-url http://127.0.0.1:8080
    ' _ "$PRESET" "$GENERATION" "$IDEMPOTENCY_KEY"

echo "[4/4] Starting trading-worker-polymarket-paper..."
compose --profile paper up -d --no-deps --force-recreate trading-worker-polymarket-paper

echo ""
echo "MountainSea Polymarket Paper/Sandbox stack is up:"
echo "  Run ID   : ${RUN_ID} (generation=${GENERATION}, preset=${PRESET}, Cash pUSD Sandbox)"
echo "  Logs     : ${SCRIPT_DIR}/ctl-polymarket.sh logs"
echo "  Log files: ${HOST_LOG_DIR}/{paper-worker,control-api} (${SCRIPT_DIR}/ctl-polymarket.sh tail paper)"
echo "  Status   : ${SCRIPT_DIR}/ctl-polymarket.sh status"
echo "  Telemetry: ${SCRIPT_DIR}/ctl-polymarket.sh telemetry"
echo "  Stop     : ${SCRIPT_DIR}/ctl-polymarket.sh stop ${GENERATION}"
