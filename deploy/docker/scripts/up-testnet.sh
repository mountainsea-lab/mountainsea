#!/usr/bin/env bash
# Build from source (optional) and launch the MountainSea Testnet/Demo Docker Compose stack.
#
# Usage (from `deploy/docker/`):
#   ./scripts/up-testnet.sh                             # build + start control-api + submit gen=1 + start worker
#   ./scripts/up-testnet.sh --preset s1 --generation 2  # switch strategy or advance generation
#   ./scripts/up-testnet.sh --no-build                  # reuse already-built local images
#   ./scripts/up-testnet.sh --direct                    # standalone venue-paper-run without control-api
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
DOCKER_DIR="$(cd -- "${SCRIPT_DIR}/.." && pwd)"
ENV_FILE="${DOCKER_DIR}/.env"
COMPOSE_FILE="${DOCKER_DIR}/docker-compose.yml"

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
            sed -n '2,8p' "$0"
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
    echo "Run: cp '${DOCKER_DIR}/.env.example' '${ENV_FILE}' && chmod 0600 '${ENV_FILE}'" >&2
    exit 1
fi

# Safely load .env without printing secrets.
set -a
# shellcheck source=/dev/null
. "$ENV_FILE"
set +a

SIM_ENV="${BINANCE_SIM_ENV:-testnet}"
if [ "$SIM_ENV" != "testnet" ] && [ "$SIM_ENV" != "demo" ]; then
    echo "error: BINANCE_SIM_ENV must be 'testnet' or 'demo' (got '${SIM_ENV}')." >&2
    exit 1
fi

if [ -z "${BINANCE_SIM_API_KEY:-}" ] || [[ "${BINANCE_SIM_API_KEY}" == *REPLACE_WITH_* ]]; then
    echo "error: set a real simulated BINANCE_SIM_API_KEY in ${ENV_FILE}." >&2
    exit 1
fi
if [ -z "${BINANCE_SIM_API_SECRET:-}" ] || [[ "${BINANCE_SIM_API_SECRET}" == *REPLACE_WITH_* ]]; then
    echo "error: set a real simulated BINANCE_SIM_API_SECRET in ${ENV_FILE}." >&2
    exit 1
fi

PRESET="${PRESET_OVERRIDE:-${MOUNTAINSEA_STRATEGY_PRESET:-s2}}"
RUN_ID="${MOUNTAINSEA_RUN_ID:-example-btc-testnet-ewo-lambo-s2}"
INSTRUMENTS_OVERRIDE="${MOUNTAINSEA_INSTRUMENTS:-}"
SHORT_ENABLED="${MOUNTAINSEA_SHORT_ENABLED:-true}"
BUILD_CTX="${MOUNTAINSEA_BUILD_CONTEXT:-../../..}"
RAW_HOST_LOG_DIR="${MOUNTAINSEA_HOST_LOG_DIR:-./logs}"
case "$RAW_HOST_LOG_DIR" in
    /*) HOST_LOG_DIR="$RAW_HOST_LOG_DIR" ;;
    *)  HOST_LOG_DIR="${DOCKER_DIR}/${RAW_HOST_LOG_DIR#./}" ;;
esac

# Prepare host-mounted persistent log directories with non-root container UID ownership.
mkdir -p "${HOST_LOG_DIR}/control-api" "${HOST_LOG_DIR}/trading-worker"
if [ "$(id -u)" -eq 0 ]; then
    chown -R 10001:10001 "${HOST_LOG_DIR}/control-api"
    chown -R 10002:10002 "${HOST_LOG_DIR}/trading-worker"
    chmod 0750 "${HOST_LOG_DIR}/control-api" "${HOST_LOG_DIR}/trading-worker"
else
    chmod 0777 "${HOST_LOG_DIR}/control-api" "${HOST_LOG_DIR}/trading-worker" 2>/dev/null || true
fi

# Verify sibling nautilus_trader exists in build context when building from source.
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
        echo "[1/2] Building trading-worker-testnet image from source..."
        compose --profile direct build trading-worker-direct
    fi
    echo "[2/2] Starting standalone direct worker (env=${SIM_ENV} preset=${PRESET} run_id=${RUN_ID})..."
    MOUNTAINSEA_STRATEGY_PRESET="$PRESET" compose --profile direct up -d --force-recreate trading-worker-direct
    echo "Started trading-worker-direct. Inspect logs with:"
    echo "  ${SCRIPT_DIR}/ctl.sh logs trading-worker-direct"
    echo "  ${SCRIPT_DIR}/ctl.sh tail worker"
    echo "  Log dir: ${HOST_LOG_DIR}/trading-worker"
    exit 0
fi

if [ -z "${MOUNTAINSEA_CONTROL_API_TOKEN:-}" ] || [[ "${MOUNTAINSEA_CONTROL_API_TOKEN}" == *REPLACE_WITH_* ]]; then
    echo "error: set MOUNTAINSEA_CONTROL_API_TOKEN in ${ENV_FILE} (e.g. openssl rand -hex 32)." >&2
    exit 1
fi

if [ -z "$IDEMPOTENCY_KEY" ]; then
    IDEMPOTENCY_KEY="docker-${RUN_ID}-gen${GENERATION}"
fi

if [ "$DO_BUILD" = "true" ]; then
    echo "[1/4] Building control-api and trading-worker-testnet images from source..."
    compose build control-api trading-worker-testnet
else
    echo "[1/4] Skipping image build (--no-build)."
fi

echo "[2/4] Starting control-api and waiting for /healthz..."
compose up -d --wait control-api

echo "[3/4] Rendering, validating, and submitting strategy run (preset=${PRESET} env=${SIM_ENV} run_id=${RUN_ID} gen=${GENERATION})..."
compose exec -T \
    -e BINANCE_SIM_ENV="$SIM_ENV" \
    -e BINANCE_SIM_ACCOUNT_BINDING="${BINANCE_SIM_ACCOUNT_BINDING:-}" \
    -e BINANCE_SIM_CREDENTIAL_REF="${BINANCE_SIM_CREDENTIAL_REF:-}" \
    -e MOUNTAINSEA_RUN_ID="$RUN_ID" \
    -e MOUNTAINSEA_INSTRUMENTS="$INSTRUMENTS_OVERRIDE" \
    -e MOUNTAINSEA_SHORT_ENABLED="$SHORT_ENABLED" \
    -e MOUNTAINSEA_CONTROL_API_TOKEN="$MOUNTAINSEA_CONTROL_API_TOKEN" \
    control-api /bin/sh -eu -c '
        TMP_SPEC="/tmp/submit-run-spec.toml"
        trap "rm -f \"$TMP_SPEC\"" EXIT
        /opt/mountainsea/scripts/render-run-spec.sh "$1" "$TMP_SPEC"
        /opt/mountainsea/bin/mountainsea-cli validate "$TMP_SPEC"
        /opt/mountainsea/bin/mountainsea-cli control submit-paper "$TMP_SPEC" \
            --generation "$2" \
            --idempotency-key "$3" \
            --api-url http://127.0.0.1:8080
    ' _ "$PRESET" "$GENERATION" "$IDEMPOTENCY_KEY"

echo "[4/4] Starting trading-worker-testnet..."
compose up -d --no-deps --force-recreate trading-worker-testnet

echo ""
echo "MountainSea Testnet/Demo stack is up:"
echo "  Run ID   : ${RUN_ID} (generation=${GENERATION}, env=${SIM_ENV}, preset=${PRESET})"
echo "  Logs     : ${SCRIPT_DIR}/ctl.sh logs"
echo "  Log files: ${HOST_LOG_DIR}/{trading-worker,control-api} (${SCRIPT_DIR}/ctl.sh tail)"
echo "  Status   : ${SCRIPT_DIR}/ctl.sh status"
echo "  Telemetry: ${SCRIPT_DIR}/ctl.sh telemetry"
echo "  Stop     : ${SCRIPT_DIR}/ctl.sh stop ${GENERATION}"
