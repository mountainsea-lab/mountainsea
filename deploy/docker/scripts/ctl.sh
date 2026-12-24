#!/usr/bin/env bash
# Operational CLI wrapper for the MountainSea Docker Compose Testnet/Demo stack.
#
# Usage (from `deploy/docker/`):
#   ./scripts/ctl.sh status | telemetry | list
#   ./scripts/ctl.sh orders [limit] | fills [limit] | audit [limit]
#   ./scripts/ctl.sh pause [generation] [reason]
#   ./scripts/ctl.sh resume [generation] [reason]
#   ./scripts/ctl.sh cancel-orders [generation] [reason]
#   ./scripts/ctl.sh flatten [generation] [reason]
#   ./scripts/ctl.sh stop [generation] [graceful|immediate] [reason]
#   ./scripts/ctl.sh logs [trading-worker-testnet|control-api|trading-worker-direct]
#   ./scripts/ctl.sh log-files
#   ./scripts/ctl.sh tail [worker|control]
#   ./scripts/ctl.sh build | down
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
DOCKER_DIR="$(cd -- "${SCRIPT_DIR}/.." && pwd)"
ENV_FILE="${DOCKER_DIR}/.env"
COMPOSE_FILE="${DOCKER_DIR}/docker-compose.yml"

if [ "$#" -lt 1 ]; then
    sed -n '2,15p' "$0"
    exit 2
fi

if [ ! -f "$ENV_FILE" ]; then
    echo "error: ${ENV_FILE} not found. Copy .env.example to .env first." >&2
    exit 1
fi

set -a
# shellcheck source=/dev/null
. "$ENV_FILE"
set +a

RUN_ID="${MOUNTAINSEA_RUN_ID:-example-btc-testnet-ewo-lambo-s2}"
RAW_HOST_LOG_DIR="${MOUNTAINSEA_HOST_LOG_DIR:-./logs}"
case "$RAW_HOST_LOG_DIR" in
    /*) HOST_LOG_DIR="$RAW_HOST_LOG_DIR" ;;
    *)  HOST_LOG_DIR="${DOCKER_DIR}/${RAW_HOST_LOG_DIR#./}" ;;
esac
CMD="$1"
shift

compose() {
    docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" "$@"
}

cli_exec() {
    compose exec -T \
        -e MOUNTAINSEA_CONTROL_API_TOKEN="${MOUNTAINSEA_CONTROL_API_TOKEN:-}" \
        control-api /opt/mountainsea/bin/mountainsea-cli "$@" --api-url http://127.0.0.1:8080
}

detect_generation() {
    local gen
    gen="$(cli_exec control status "$RUN_ID" --json 2>/dev/null | sed -n 's/^[[:space:]]*"generation":[[:space:]]*\([0-9][0-9]*\).*/\1/p' | head -n 1 || true)"
    if [ -n "$gen" ]; then
        echo "$gen"
    else
        echo "1"
    fi
}

case "$CMD" in
    build)
        compose build control-api trading-worker-testnet
        ;;
    status)
        cli_exec control status "$RUN_ID"
        ;;
    telemetry)
        cli_exec control telemetry "$RUN_ID"
        ;;
    list)
        cli_exec control list
        ;;
    orders)
        LIMIT="${1:-50}"
        cli_exec control orders "$RUN_ID" --limit "$LIMIT"
        ;;
    fills)
        LIMIT="${1:-50}"
        cli_exec control fills "$RUN_ID" --limit "$LIMIT"
        ;;
    audit)
        LIMIT="${1:-50}"
        cli_exec control audit --run-id "$RUN_ID" --limit "$LIMIT"
        ;;
    pause|resume|cancel-orders|flatten)
        GEN="${1:-$(detect_generation)}"
        REASON="${2:-docker-ctl ${CMD}}"
        IDEMP="docker-${CMD}-${RUN_ID}-gen${GEN}-$(date +%s)"
        cli_exec control "$CMD" "$RUN_ID" --generation "$GEN" --idempotency-key "$IDEMP" --reason "$REASON"
        ;;
    stop)
        GEN="${1:-$(detect_generation)}"
        POLICY="${2:-graceful}"
        REASON="${3:-docker-ctl stop}"
        IDEMP="docker-stop-${RUN_ID}-gen${GEN}-$(date +%s)"
        cli_exec control stop "$RUN_ID" --generation "$GEN" --idempotency-key "$IDEMP" --policy "$POLICY" --reason "$REASON"
        ;;
    logs)
        SERVICE="${1:-trading-worker-testnet}"
        compose logs -f --tail 200 "$SERVICE"
        ;;
    log-files)
        if [ ! -d "$HOST_LOG_DIR" ]; then
            echo "No persisted log directory found at ${HOST_LOG_DIR}."
            exit 0
        fi
        echo "Persisted log directory: ${HOST_LOG_DIR}"
        find "$HOST_LOG_DIR" -maxdepth 2 -type f \( -name '*.log' -o -name '*.jsonl' \) -exec ls -lh --time-style=long-iso {} + 2>/dev/null \
            || find "$HOST_LOG_DIR" -maxdepth 2 -type f \( -name '*.log' -o -name '*.jsonl' \) -exec ls -lh {} +
        ;;
    tail)
        TARGET="${1:-worker}"
        case "$TARGET" in
            worker|trading-worker|trading-worker-testnet|trading-worker-direct)
                TARGET_DIR="${HOST_LOG_DIR}/trading-worker"
                ;;
            control|control-api)
                TARGET_DIR="${HOST_LOG_DIR}/control-api"
                ;;
            *)
                echo "error: unknown tail target '${TARGET}' (expected worker or control)" >&2
                exit 2
                ;;
        esac
        LATEST="$(ls -1t "${TARGET_DIR}"/*.log "${TARGET_DIR}"/*.jsonl 2>/dev/null | head -n 1 || true)"
        if [ -z "$LATEST" ]; then
            echo "No log files yet under ${TARGET_DIR}." >&2
            exit 1
        fi
        echo "Tailing ${LATEST} ..."
        tail -n 200 -F "$LATEST"
        ;;
    down)
        compose --profile direct down
        ;;
    -h|--help|help)
        sed -n '2,15p' "$0"
        ;;
    *)
        echo "error: unknown command '$CMD'" >&2
        sed -n '2,15p' "$0" >&2
        exit 2
        ;;
esac
