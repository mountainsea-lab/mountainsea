#!/bin/sh
# Container entrypoint for `mountainsea-trading-worker-testnet`.
#
# Security design:
# 1. Hard-enforces `MOUNTAINSEA_LIVE_EXECUTION_ARMED=false` and `BINANCE_SIM_ENV` in {testnet, demo}.
# 2. Materializes `ScopedFileSecretProvider` TOML exclusively inside RAM-backed tmpfs
#    (`/run/mountainsea/testnet-secrets.toml`) with `umask 077` and `chmod 0600`.
# 3. Unsets ALL Binance secret environment variables BEFORE `exec`ing the Rust worker so raw
#    credentials never linger in `/proc/self/environ` and never trigger accidental env fallback.
# 4. Never echoes API key, API secret, control token, or proxy credentials to stdout/stderr.
set -eu

export MOUNTAINSEA_LIVE_EXECUTION_ARMED="false"

SIM_ENV="${BINANCE_SIM_ENV:-testnet}"
case "$SIM_ENV" in
    testnet|demo) ;;
    *)
        echo "fatal: BINANCE_SIM_ENV must be 'testnet' or 'demo' (Mainnet 'live' is blocked)." >&2
        exit 2
        ;;
esac

if [ -z "${BINANCE_SIM_API_KEY:-}" ] || [ -z "${BINANCE_SIM_API_SECRET:-}" ]; then
    echo "fatal: BINANCE_SIM_API_KEY and BINANCE_SIM_API_SECRET must be set via .env." >&2
    exit 2
fi

case "${BINANCE_SIM_API_KEY}" in
    REPLACE_WITH_*|*REPLACE_WITH_*)
        echo "fatal: BINANCE_SIM_API_KEY still contains a placeholder value; edit deploy/docker/.env." >&2
        exit 2
        ;;
esac
case "${BINANCE_SIM_API_SECRET}" in
    REPLACE_WITH_*|*REPLACE_WITH_*)
        echo "fatal: BINANCE_SIM_API_SECRET still contains a placeholder value; edit deploy/docker/.env." >&2
        exit 2
        ;;
esac

ACCOUNT_BINDING="${BINANCE_SIM_ACCOUNT_BINDING:-${SIM_ENV}:btc-sim}"
CREDENTIAL_REF="${BINANCE_SIM_CREDENTIAL_REF:-secret:binance:${SIM_ENV}:btc-sim}"
SECRETS_DIR="/run/mountainsea"
SECRETS_FILE="${SECRETS_DIR}/testnet-secrets.toml"

if [ ! -d "$SECRETS_DIR" ]; then
    echo "fatal: expected tmpfs directory ${SECRETS_DIR} is missing." >&2
    exit 2
fi

# Render scoped secret file strictly in RAM tmpfs with 0600 permissions.
umask 077
awk \
    -v cred_ref="$CREDENTIAL_REF" \
    -v sim_env="$SIM_ENV" \
    -v account_binding="$ACCOUNT_BINDING" \
    '
    function toml_escape(s) {
        gsub(/\\/, "\\\\", s);
        gsub(/"/, "\\\"", s);
        return s;
    }
    BEGIN {
        api_key = ENVIRON["BINANCE_SIM_API_KEY"];
        api_secret = ENVIRON["BINANCE_SIM_API_SECRET"];
        print "schema_version = 1";
        print "";
        print "[secrets.\"" toml_escape(cred_ref) "\"]";
        print "api_key = \"" toml_escape(api_key) "\"";
        if (index(api_secret, "-----BEGIN") == 1) {
            gsub(/\\n/, "\n", api_secret);
            print "api_secret = \"\"\"\n" api_secret "\n\"\"\"";
        } else {
            print "api_secret = \"" toml_escape(api_secret) "\"";
        }
        print "allowed_profile = \"paper\"";
        print "allowed_environment = \"" toml_escape(sim_env) "\"";
        print "allowed_account_binding = \"" toml_escape(account_binding) "\"";
        print "allowed_venue = \"binance\"";
        print "allowed_product = \"usd_m\"";
        print "allowed_purpose = \"execution\"";
    }
    ' /dev/null > "$SECRETS_FILE"
chmod 0600 "$SECRETS_FILE"

# Scrub all exchange secret environment variables before handing off to the Rust process.
unset BINANCE_SIM_API_KEY BINANCE_SIM_API_SECRET
unset BINANCE_API_KEY BINANCE_API_SECRET
unset BINANCE_FUTURES_TESTNET_API_KEY BINANCE_FUTURES_TESTNET_API_SECRET
unset BINANCE_DEMO_API_KEY BINANCE_DEMO_API_SECRET

# If proxy is empty, unset it cleanly so worker does not see an empty env string.
if [ -z "${MOUNTAINSEA_DATA_PROXY_URL:-}" ]; then
    unset MOUNTAINSEA_DATA_PROXY_URL
fi

WORKER_BIN="/opt/mountainsea-testnet/bin/mountainsea-trading-worker"
WORKER_MODE="${MOUNTAINSEA_WORKER_MODE:-control-run}"

case "$WORKER_MODE" in
    control-run)
        API_URL="${MOUNTAINSEA_CONTROL_API_URL:-http://control-api:8080}"
        RUN_ID="${MOUNTAINSEA_RUN_ID:?MOUNTAINSEA_RUN_ID must be set}"
        WORKER_ID="${MOUNTAINSEA_WORKER_ID:-docker-testnet-worker}"
        POLL_MS="${MOUNTAINSEA_WORKER_POLL_MS:-250}"
        LEASE_TTL_MS="${MOUNTAINSEA_WORKER_LEASE_TTL_MS:-15000}"

        echo "mountainsea-docker: starting trading-worker (mode=control-run env=${SIM_ENV} run_id=${RUN_ID} worker_id=${WORKER_ID})"
        exec "$WORKER_BIN" \
            control-run \
            --api-url "$API_URL" \
            --run-id "$RUN_ID" \
            --poll-ms "$POLL_MS" \
            --worker-id "$WORKER_ID" \
            --lease-ttl-ms "$LEASE_TTL_MS" \
            --secrets-file "$SECRETS_FILE"
        ;;
    venue-paper-run)
        PRESET="${MOUNTAINSEA_STRATEGY_PRESET:-s2}"
        SPEC_FILE="${SECRETS_DIR}/run-spec.toml"
        /opt/mountainsea-testnet/scripts/render-run-spec.sh "$PRESET" "$SPEC_FILE"
        chmod 0600 "$SPEC_FILE"

        echo "mountainsea-docker: starting trading-worker (mode=venue-paper-run env=${SIM_ENV} preset=${PRESET})"
        exec "$WORKER_BIN" \
            venue-paper-run \
            "$SPEC_FILE" \
            --secrets-file "$SECRETS_FILE"
        ;;
    *)
        echo "fatal: unsupported MOUNTAINSEA_WORKER_MODE='${WORKER_MODE}' (expected control-run or venue-paper-run)." >&2
        exit 2
        ;;
esac
