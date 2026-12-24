#!/usr/bin/env bash
# Operator-gated launcher for the MountainSea Polymarket MAINNET LIVE Docker stack.
#
# SAFETY NOTICE:
# - Targets REAL Polygon USDC/pUSD funds on Polymarket Mainnet CLOB.
# - Fails closed unless ALL of the following hold:
#     1. `MOUNTAINSEA_LIVE_EXECUTION_ARMED=true` in `.env.polymarket`
#     2. `--approved-by <operator>` and `--reason <reason>` are supplied explicitly
#     3. Wallet credentials and explicit `POLYMARKET_LIVE_ALLOWED_INSTRUMENTS` are set
#     4. Static validation, control-plane approval (`spec_hash` bound), and all 4 runtime gates pass
#
# Usage (from `deploy/docker/`):
#   ./scripts/up-polymarket-live.sh \
#     --approved-by "alice" \
#     --reason "Stage-1 order-free Polymarket Mainnet connectivity check" \
#     [--preset live-stage1 | --spec /abs/path/to/live-spec.toml] \
#     [--generation 1] [--ttl-ms 900000] [--no-build]
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
DOCKER_DIR="$(cd -- "${SCRIPT_DIR}/.." && pwd)"
ENV_FILE="${DOCKER_DIR}/.env.polymarket"
COMPOSE_FILE="${DOCKER_DIR}/docker-compose.polymarket.yml"

PRESET_OVERRIDE=""
CUSTOM_SPEC=""
APPROVED_BY=""
REASON=""
GENERATION="1"
TTL_MS="900000"
IDEMPOTENCY_KEY=""
DO_BUILD="true"

while [ "$#" -gt 0 ]; do
    case "$1" in
        --preset)
            PRESET_OVERRIDE="${2:?missing value after --preset}"
            shift 2
            ;;
        --spec)
            CUSTOM_SPEC="${2:?missing path after --spec}"
            shift 2
            ;;
        --approved-by)
            APPROVED_BY="${2:?missing operator name after --approved-by}"
            shift 2
            ;;
        --reason)
            REASON="${2:?missing reason after --reason}"
            shift 2
            ;;
        --generation)
            GENERATION="${2:?missing value after --generation}"
            shift 2
            ;;
        --ttl-ms)
            TTL_MS="${2:?missing value after --ttl-ms}"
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
        -h|--help)
            sed -n '2,18p' "$0"
            exit 0
            ;;
        *)
            echo "error: unknown option '$1'" >&2
            exit 2
            ;;
    esac
done

if [ -z "$APPROVED_BY" ] || [ -z "$REASON" ]; then
    echo "error: --approved-by <operator> and --reason <reason> are required for Mainnet Live launch." >&2
    exit 2
fi

if [ ! -f "$ENV_FILE" ]; then
    echo "error: ${ENV_FILE} not found. Copy .env.polymarket.example to .env.polymarket (0600) first." >&2
    exit 1
fi

set -a
# shellcheck source=/dev/null
. "$ENV_FILE"
set +a

if [ "${MOUNTAINSEA_LIVE_EXECUTION_ARMED:-false}" != "true" ]; then
    echo "error: MOUNTAINSEA_LIVE_EXECUTION_ARMED must be 'true' in ${ENV_FILE} after completing docs/polymarket-deployment-runbook.md." >&2
    exit 1
fi

if [ -z "${MOUNTAINSEA_CONTROL_API_TOKEN:-}" ] || [[ "${MOUNTAINSEA_CONTROL_API_TOKEN}" == *REPLACE_WITH_* ]]; then
    echo "error: set MOUNTAINSEA_CONTROL_API_TOKEN in ${ENV_FILE}." >&2
    exit 1
fi

for key in POLYMARKET_LIVE_PRIVATE_KEY POLYMARKET_LIVE_API_KEY POLYMARKET_LIVE_API_SECRET POLYMARKET_LIVE_PASSPHRASE POLYMARKET_LIVE_ALLOWED_INSTRUMENTS; do
    val="${!key:-}"
    if [ -z "$val" ] || [[ "$val" == *REPLACE_WITH_* ]]; then
        echo "error: set ${key} in ${ENV_FILE} before launching Polymarket Mainnet Live." >&2
        exit 1
    fi
done

RUN_ID="${POLYMARKET_LIVE_RUN_ID:-example-polymarket-live-stage1}"
PRESET="${PRESET_OVERRIDE:-${POLYMARKET_LIVE_PRESET:-live-stage1}}"
APPROVAL_REF="${POLYMARKET_LIVE_APPROVAL_REF:-apr-${RUN_ID}-gen${GENERATION}}"
BUILD_CTX="${MOUNTAINSEA_BUILD_CONTEXT:-../../..}"
RAW_HOST_LOG_DIR="${POLYMARKET_HOST_LOG_DIR:-./logs-polymarket}"
case "$RAW_HOST_LOG_DIR" in
    /*) HOST_LOG_DIR="$RAW_HOST_LOG_DIR" ;;
    *)  HOST_LOG_DIR="${DOCKER_DIR}/${RAW_HOST_LOG_DIR#./}" ;;
esac

mkdir -p "${HOST_LOG_DIR}/control-api" "${HOST_LOG_DIR}/live-worker"
if [ "$(id -u)" -eq 0 ]; then
    chown -R 10001:10001 "${HOST_LOG_DIR}/control-api"
    chown -R 10004:10004 "${HOST_LOG_DIR}/live-worker"
    chmod 0750 "${HOST_LOG_DIR}/control-api" "${HOST_LOG_DIR}/live-worker"
else
    chmod 0777 "${HOST_LOG_DIR}/control-api" "${HOST_LOG_DIR}/live-worker" 2>/dev/null || true
fi

if [ "$DO_BUILD" = "true" ]; then
    ABS_CTX="$(cd -- "${DOCKER_DIR}/${BUILD_CTX}" 2>/dev/null && pwd || true)"
    if [ -z "$ABS_CTX" ] || [ ! -d "${ABS_CTX}/mountainsea" ] || [ ! -d "${ABS_CTX}/nautilus_trader" ]; then
        echo "error: source build context '${DOCKER_DIR}/${BUILD_CTX}' must contain both 'mountainsea/' and 'nautilus_trader/'." >&2
        exit 1
    fi
fi

if [ -z "$IDEMPOTENCY_KEY" ]; then
    IDEMPOTENCY_KEY="docker-pm-live-${RUN_ID}-gen${GENERATION}"
fi

compose() {
    docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" "$@"
}

if [ "$DO_BUILD" = "true" ]; then
    echo "[1/5] Building control-api-polymarket and trading-worker-polymarket-live images from source..."
    compose --profile live build control-api-polymarket trading-worker-polymarket-live
else
    echo "[1/5] Skipping image build (--no-build)."
fi

echo "[2/5] Starting control-api-polymarket and waiting for /healthz..."
compose up -d --wait control-api-polymarket

echo "[3/5] Validating, approving (TTL=${TTL_MS}ms), and submitting Polymarket Mainnet Live run (run_id=${RUN_ID} gen=${GENERATION})..."
if [ -n "$CUSTOM_SPEC" ]; then
    if [ ! -f "$CUSTOM_SPEC" ]; then
        echo "error: custom spec file not found: ${CUSTOM_SPEC}" >&2
        exit 1
    fi
    compose exec -T \
        -e POLYMARKET_RUN_ID="$RUN_ID" \
        -e POLYMARKET_INSTRUMENTS="${POLYMARKET_LIVE_ALLOWED_INSTRUMENTS}" \
        -e POLYMARKET_LIVE_ACCOUNT_BINDING="${POLYMARKET_LIVE_ACCOUNT_BINDING:-live:polymarket-main}" \
        -e POLYMARKET_LIVE_CREDENTIAL_REF="${POLYMARKET_LIVE_CREDENTIAL_REF:-secret:polymarket:live:main}" \
        -e POLYMARKET_LIVE_APPROVAL_REF="$APPROVAL_REF" \
        -e MOUNTAINSEA_CONTROL_API_TOKEN="$MOUNTAINSEA_CONTROL_API_TOKEN" \
        control-api-polymarket /bin/sh -eu -c '
            RAW_SPEC="/tmp/pm-live-raw.toml"
            TMP_SPEC="/tmp/pm-live-spec.toml"
            trap "rm -f \"$RAW_SPEC\" \"$TMP_SPEC\"" EXIT
            cat > "$RAW_SPEC"
            /opt/mountainsea/scripts/render-polymarket-spec.sh "$RAW_SPEC" "$TMP_SPEC"
            /opt/mountainsea/bin/mountainsea-cli validate "$TMP_SPEC"
            /opt/mountainsea/bin/mountainsea-cli control approve "$TMP_SPEC" \
                --generation "$1" \
                --approved-by "$2" \
                --reason "$3" \
                --ttl-ms "$4" \
                --api-url http://127.0.0.1:8080
            /opt/mountainsea/bin/mountainsea-cli control submit-live "$TMP_SPEC" \
                --generation "$1" \
                --idempotency-key "$5" \
                --api-url http://127.0.0.1:8080
        ' _ "$GENERATION" "$APPROVED_BY" "$REASON" "$TTL_MS" "$IDEMPOTENCY_KEY" < "$CUSTOM_SPEC"
else
    compose exec -T \
        -e POLYMARKET_RUN_ID="$RUN_ID" \
        -e POLYMARKET_INSTRUMENTS="${POLYMARKET_LIVE_ALLOWED_INSTRUMENTS}" \
        -e POLYMARKET_LIVE_ACCOUNT_BINDING="${POLYMARKET_LIVE_ACCOUNT_BINDING:-live:polymarket-main}" \
        -e POLYMARKET_LIVE_CREDENTIAL_REF="${POLYMARKET_LIVE_CREDENTIAL_REF:-secret:polymarket:live:main}" \
        -e POLYMARKET_LIVE_APPROVAL_REF="$APPROVAL_REF" \
        -e MOUNTAINSEA_CONTROL_API_TOKEN="$MOUNTAINSEA_CONTROL_API_TOKEN" \
        control-api-polymarket /bin/sh -eu -c '
            TMP_SPEC="/tmp/pm-live-spec.toml"
            trap "rm -f \"$TMP_SPEC\"" EXIT
            /opt/mountainsea/scripts/render-polymarket-spec.sh "$1" "$TMP_SPEC"
            /opt/mountainsea/bin/mountainsea-cli validate "$TMP_SPEC"
            /opt/mountainsea/bin/mountainsea-cli control approve "$TMP_SPEC" \
                --generation "$2" \
                --approved-by "$3" \
                --reason "$4" \
                --ttl-ms "$5" \
                --api-url http://127.0.0.1:8080
            /opt/mountainsea/bin/mountainsea-cli control submit-live "$TMP_SPEC" \
                --generation "$2" \
                --idempotency-key "$6" \
                --api-url http://127.0.0.1:8080
        ' _ "$PRESET" "$GENERATION" "$APPROVED_BY" "$REASON" "$TTL_MS" "$IDEMPOTENCY_KEY"
fi

echo "[4/5] Starting isolated trading-worker-polymarket-live..."
compose --profile live up -d --no-deps --force-recreate trading-worker-polymarket-live

echo "[5/5] Active approval records:"
compose exec -T \
    -e MOUNTAINSEA_CONTROL_API_TOKEN="$MOUNTAINSEA_CONTROL_API_TOKEN" \
    control-api-polymarket /opt/mountainsea/bin/mountainsea-cli control approvals --api-url http://127.0.0.1:8080

echo ""
echo "MountainSea Polymarket MAINNET LIVE stack started:"
echo "  Run ID   : ${RUN_ID} (generation=${GENERATION}, approved_by=${APPROVED_BY})"
echo "  Logs     : ${SCRIPT_DIR}/ctl-polymarket.sh --live logs"
echo "  Log files: ${HOST_LOG_DIR}/{live-worker,control-api} (${SCRIPT_DIR}/ctl-polymarket.sh tail live)"
echo "  Status   : ${SCRIPT_DIR}/ctl-polymarket.sh --live status"
echo "  Telemetry: ${SCRIPT_DIR}/ctl-polymarket.sh --live telemetry"
echo "  Emergency: ${SCRIPT_DIR}/ctl-polymarket.sh --live pause | cancel-orders | flatten | stop ${GENERATION}"
