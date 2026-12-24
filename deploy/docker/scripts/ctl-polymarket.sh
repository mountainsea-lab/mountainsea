#!/usr/bin/env bash
# Operational CLI wrapper for the MountainSea Polymarket Docker Compose stack (Paper & Live).
#
# Usage (from `deploy/docker/`):
#   ./scripts/ctl-polymarket.sh [--live] status | telemetry | list | approvals
#   ./scripts/ctl-polymarket.sh [--live] orders [limit] | fills [limit] | audit [limit]
#   ./scripts/ctl-polymarket.sh [--live] pause [generation] [reason]
#   ./scripts/ctl-polymarket.sh [--live] resume [generation] [reason]
#   ./scripts/ctl-polymarket.sh [--live] cancel-orders [generation] [reason]
#   ./scripts/ctl-polymarket.sh [--live] flatten [generation] [reason]
#   ./scripts/ctl-polymarket.sh [--live] stop [generation] [graceful|immediate] [reason]
#   ./scripts/ctl-polymarket.sh [--live] logs [service]
#   ./scripts/ctl-polymarket.sh log-files
#   ./scripts/ctl-polymarket.sh tail [paper|live|control]
#   ./scripts/ctl-polymarket.sh build-paper | build-live | down
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
DOCKER_DIR="$(cd -- "${SCRIPT_DIR}/.." && pwd)"
ENV_FILE="${DOCKER_DIR}/.env.polymarket"
COMPOSE_FILE="${DOCKER_DIR}/docker-compose.polymarket.yml"

TARGET="${POLYMARKET_CTL_TARGET:-paper}"
if [ "${1:-}" = "--live" ]; then
    TARGET="live"
    shift
elif [ "${1:-}" = "--paper" ]; then
    TARGET="paper"
    shift
fi

if [ "$#" -lt 1 ]; then
    sed -n '2,15p' "$0"
    exit 2
fi

if [ ! -f "$ENV_FILE" ]; then
    echo "error: ${ENV_FILE} not found. Copy .env.polymarket.example to .env.polymarket first." >&2
    exit 1
fi

set -a
# shellcheck source=/dev/null
. "$ENV_FILE"
set +a

if [ "$TARGET" = "live" ]; then
    RUN_ID="${POLYMARKET_LIVE_RUN_ID:-example-polymarket-live-stage1}"
    DEFAULT_LOG_SERVICE="trading-worker-polymarket-live"
else
    RUN_ID="${POLYMARKET_PAPER_RUN_ID:-example-polymarket-paper-quote-mm}"
    DEFAULT_LOG_SERVICE="trading-worker-polymarket-paper"
fi

RAW_HOST_LOG_DIR="${POLYMARKET_HOST_LOG_DIR:-./logs-polymarket}"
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
        control-api-polymarket /opt/mountainsea/bin/mountainsea-cli "$@" --api-url http://127.0.0.1:8080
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
    build-paper)
        compose --profile paper build control-api-polymarket trading-worker-polymarket-paper
        ;;
    build-live)
        compose --profile live build control-api-polymarket trading-worker-polymarket-live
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
    approvals)
        cli_exec control approvals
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
        REASON="${2:-docker-pm-ctl ${CMD}}"
        IDEMP="docker-pm-${CMD}-${RUN_ID}-gen${GEN}-$(date +%s)"
        cli_exec control "$CMD" "$RUN_ID" --generation "$GEN" --idempotency-key "$IDEMP" --reason "$REASON"
        ;;
    stop)
        GEN="${1:-$(detect_generation)}"
        POLICY="${2:-graceful}"
        REASON="${3:-docker-pm-ctl stop}"
        IDEMP="docker-pm-stop-${RUN_ID}-gen${GEN}-$(date +%s)"
        cli_exec control stop "$RUN_ID" --generation "$GEN" --idempotency-key "$IDEMP" --policy "$POLICY" --reason "$REASON"
        ;;
    logs)
        SERVICE="${1:-$DEFAULT_LOG_SERVICE}"
        compose --profile paper --profile paper-direct --profile live logs -f --tail 200 "$SERVICE"
        ;;
    log-files)
        if [ ! -d "$HOST_LOG_DIR" ]; then
            echo "No persisted log directory found at ${HOST_LOG_DIR}."
            exit 0
        fi
        echo "Persisted Polymarket log directory: ${HOST_LOG_DIR}"
        find "$HOST_LOG_DIR" -maxdepth 2 -type f \( -name '*.log' -o -name '*.jsonl' \) -exec ls -lh --time-style=long-iso {} + 2>/dev/null \
            || find "$HOST_LOG_DIR" -maxdepth 2 -type f \( -name '*.log' -o -name '*.jsonl' \) -exec ls -lh {} +
        ;;
    tail)
        TAIL_TARGET="${1:-$TARGET}"
        case "$TAIL_TARGET" in
            paper|paper-worker|trading-worker-polymarket-paper)
                TARGET_DIR="${HOST_LOG_DIR}/paper-worker"
                ;;
            live|live-worker|trading-worker-polymarket-live)
                TARGET_DIR="${HOST_LOG_DIR}/live-worker"
                ;;
            control|control-api|control-api-polymarket)
                TARGET_DIR="${HOST_LOG_DIR}/control-api"
                ;;
            *)
                echo "error: unknown tail target '${TAIL_TARGET}' (expected paper, live, or control)" >&2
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
        compose --profile paper --profile paper-direct --profile live down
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
