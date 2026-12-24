#!/bin/sh
# Container entrypoint for `mountainsea-trading-worker-polymarket-live`.
#
# Security design:
# 1. Fail-closed unless `MOUNTAINSEA_LIVE_EXECUTION_ARMED=true` is explicitly set.
# 2. Validates required Polymarket wallet credential fields & signature/funder consistency without
#    ever echoing private keys, CLOB secrets, passphrases, or proxy credentials.
# 3. Materializes BOTH `ScopedFileSecretProvider` TOML (`0600`) and `LiveDeploymentPolicy` JSON
#    (`0440`) exclusively inside RAM-backed tmpfs (`/run/mountainsea`) via `ENVIRON[...]` so raw
#    secrets never touch persistent storage and never appear in `ps` argv.
# 4. Unsets ALL `POLYMARKET_*` / `BINANCE_*` credential environment variables BEFORE `exec`ing
#    `mountainsea-trading-worker live-control-run` so upstream env fallback is impossible.
set -eu

if [ "${MOUNTAINSEA_LIVE_EXECUTION_ARMED:-false}" != "true" ]; then
    echo "fatal: MOUNTAINSEA_LIVE_EXECUTION_ARMED must be explicitly 'true' to start Polymarket Mainnet Live worker." >&2
    exit 2
fi

require_secret() {
    var_name="$1"
    eval "var_val=\${${var_name}:-}"
    if [ -z "$var_val" ]; then
        echo "fatal: ${var_name} must be set in .env.polymarket for Mainnet Live." >&2
        exit 2
    fi
    case "$var_val" in
        REPLACE_WITH_*|*REPLACE_WITH_*|0x0000000000000000000000000000000000000000000000000000000000000000)
            echo "fatal: ${var_name} still contains a placeholder value; update .env.polymarket." >&2
            exit 2
            ;;
    esac
}

require_secret POLYMARKET_LIVE_PRIVATE_KEY
require_secret POLYMARKET_LIVE_API_KEY
require_secret POLYMARKET_LIVE_API_SECRET
require_secret POLYMARKET_LIVE_PASSPHRASE

SIG_TYPE="${POLYMARKET_LIVE_SIGNATURE_TYPE:-poly_1271}"
SIGNER_TYPE="${POLYMARKET_LIVE_SIGNER_TYPE:-owner}"
ACCOUNT_BINDING="${POLYMARKET_LIVE_ACCOUNT_BINDING:-live:polymarket-main}"
CREDENTIAL_REF="${POLYMARKET_LIVE_CREDENTIAL_REF:-secret:polymarket:live:main}"
ALLOWED_INSTRUMENTS="${POLYMARKET_LIVE_ALLOWED_INSTRUMENTS:-}"

case "$SIG_TYPE" in
    eoa|poly_proxy|poly_gnosis_safe|poly_1271) ;;
    *)
        echo "fatal: POLYMARKET_LIVE_SIGNATURE_TYPE must be one of eoa|poly_proxy|poly_gnosis_safe|poly_1271." >&2
        exit 2
        ;;
esac

case "$SIGNER_TYPE" in
    owner|session) ;;
    *)
        echo "fatal: POLYMARKET_LIVE_SIGNER_TYPE must be 'owner' or 'session'." >&2
        exit 2
        ;;
esac

if [ "$SIG_TYPE" != "eoa" ] && [ -z "${POLYMARKET_LIVE_FUNDER:-}" ]; then
    echo "fatal: POLYMARKET_LIVE_FUNDER is required for signature_type='${SIG_TYPE}'." >&2
    exit 2
fi

if [ "$SIGNER_TYPE" = "session" ] && [ "$SIG_TYPE" != "poly_1271" ]; then
    echo "fatal: POLYMARKET_LIVE_SIGNER_TYPE='session' requires POLYMARKET_LIVE_SIGNATURE_TYPE='poly_1271'." >&2
    exit 2
fi

if [ -z "$ALLOWED_INSTRUMENTS" ]; then
    echo "fatal: POLYMARKET_LIVE_ALLOWED_INSTRUMENTS must list explicit canonical Polymarket instrument IDs." >&2
    exit 2
fi

SECRETS_DIR="/run/mountainsea"
SECRETS_FILE="${SECRETS_DIR}/polymarket-live-secrets.toml"
POLICY_FILE="${SECRETS_DIR}/polymarket-live-policy.json"

if [ ! -d "$SECRETS_DIR" ]; then
    echo "fatal: expected tmpfs directory ${SECRETS_DIR} is missing." >&2
    exit 2
fi

# 1. Materialize ScopedFileSecretProvider TOML in RAM tmpfs (0600).
umask 077
awk \
    -v cred_ref="$CREDENTIAL_REF" \
    -v account_binding="$ACCOUNT_BINDING" \
    -v sig_type="$SIG_TYPE" \
    -v signer_type="$SIGNER_TYPE" \
    '
    function toml_escape(s) {
        gsub(/\\/, "\\\\", s);
        gsub(/"/, "\\\"", s);
        return s;
    }
    BEGIN {
        pk = ENVIRON["POLYMARKET_LIVE_PRIVATE_KEY"];
        api_key = ENVIRON["POLYMARKET_LIVE_API_KEY"];
        api_secret = ENVIRON["POLYMARKET_LIVE_API_SECRET"];
        passphrase = ENVIRON["POLYMARKET_LIVE_PASSPHRASE"];
        funder = ENVIRON["POLYMARKET_LIVE_FUNDER"];
        print "schema_version = 1";
        print "";
        print "[secrets.\"" toml_escape(cred_ref) "\"]";
        print "private_key = \"" toml_escape(pk) "\"";
        print "api_key = \"" toml_escape(api_key) "\"";
        print "api_secret = \"" toml_escape(api_secret) "\"";
        print "passphrase = \"" toml_escape(passphrase) "\"";
        if (funder != "") {
            print "funder = \"" toml_escape(funder) "\"";
        }
        print "signature_type = \"" toml_escape(sig_type) "\"";
        print "signer_type = \"" toml_escape(signer_type) "\"";
        print "allowed_profile = \"live\"";
        print "allowed_environment = \"live\"";
        print "allowed_account_binding = \"" toml_escape(account_binding) "\"";
        print "allowed_venue = \"polymarket\"";
        print "allowed_product = \"prediction\"";
        print "allowed_purpose = \"execution\"";
    }
    ' /dev/null > "$SECRETS_FILE"
chmod 0600 "$SECRETS_FILE"

# 2. Materialize Layer-3/Layer-4 LiveDeploymentPolicy JSON in RAM tmpfs (0440).
MAX_ORDER="${POLYMARKET_LIVE_CEILING_MAX_ORDER_USDT:-50.00}"
MAX_POS="${POLYMARKET_LIVE_CEILING_MAX_POSITION_USDT:-150.00}"
MAX_LOSS="${POLYMARKET_LIVE_CEILING_MAX_DAILY_LOSS_USDT:-25.00}"
MAX_OPM="${POLYMARKET_LIVE_CEILING_MAX_ORDERS_PER_MIN:-6}"

awk \
    -v account_binding="$ACCOUNT_BINDING" \
    -v instruments_csv="$ALLOWED_INSTRUMENTS" \
    -v max_order="$MAX_ORDER" \
    -v max_pos="$MAX_POS" \
    -v max_loss="$MAX_LOSS" \
    -v max_opm="$MAX_OPM" \
    '
    function json_escape(s) {
        gsub(/\\/, "\\\\", s);
        gsub(/"/, "\\\"", s);
        return s;
    }
    BEGIN {
        n = split(instruments_csv, parts, ",");
        inst_json = "";
        count = 0;
        for (i = 1; i <= n; i++) {
            gsub(/^[[:space:]]+|[[:space:]]+$/, "", parts[i]);
            if (parts[i] != "") {
                if (count > 0) inst_json = inst_json ", ";
                inst_json = inst_json "\"" json_escape(parts[i]) "\"";
                count++;
            }
        }
        if (count == 0) {
            exit 2;
        }
        print "{";
        print "  \"schema_version\": 1,";
        print "  \"allowed_account_bindings\": [\"" json_escape(account_binding) "\"],";
        print "  \"allowed_instruments\": [" inst_json "],";
        print "  \"hard_ceiling\": {";
        print "    \"max_order_notional_usdt\": \"" json_escape(max_order) "\",";
        print "    \"max_position_notional_usdt\": \"" json_escape(max_pos) "\",";
        print "    \"max_daily_loss_usdt\": \"" json_escape(max_loss) "\",";
        print "    \"max_orders_per_minute\": " max_opm;
        print "  }";
        print "}";
    }
    ' /dev/null > "$POLICY_FILE"
chmod 0440 "$POLICY_FILE"

# 3. Scrub ALL wallet and exchange secret environment variables before exec.
unset POLYMARKET_LIVE_PRIVATE_KEY POLYMARKET_LIVE_API_KEY POLYMARKET_LIVE_API_SECRET POLYMARKET_LIVE_PASSPHRASE POLYMARKET_LIVE_FUNDER
unset POLYMARKET_PRIVATE_KEY POLYMARKET_API_KEY POLYMARKET_API_SECRET POLYMARKET_PASSPHRASE POLYMARKET_FUNDER
unset BINANCE_API_KEY BINANCE_API_SECRET BINANCE_SIM_API_KEY BINANCE_SIM_API_SECRET

if [ -z "${MOUNTAINSEA_DATA_PROXY_URL:-}" ]; then
    unset MOUNTAINSEA_DATA_PROXY_URL
fi

WORKER_BIN="/opt/mountainsea-pm-live/bin/mountainsea-trading-worker"
API_URL="${MOUNTAINSEA_CONTROL_API_URL:-http://control-api-polymarket:8080}"
RUN_ID="${MOUNTAINSEA_RUN_ID:?MOUNTAINSEA_RUN_ID must be set}"
WORKER_ID="${MOUNTAINSEA_WORKER_ID:-docker-pm-live-worker}"
POLL_MS="${MOUNTAINSEA_WORKER_POLL_MS:-250}"
LEASE_TTL_MS="${MOUNTAINSEA_WORKER_LEASE_TTL_MS:-15000}"

echo "mountainsea-docker: starting polymarket-live worker (run_id=${RUN_ID} worker_id=${WORKER_ID} signature_type=${SIG_TYPE} signer_type=${SIGNER_TYPE})"
exec "$WORKER_BIN" \
    live-control-run \
    --api-url "$API_URL" \
    --live-policy-file "$POLICY_FILE" \
    --secrets-file "$SECRETS_FILE" \
    --run-id "$RUN_ID" \
    --poll-ms "$POLL_MS" \
    --worker-id "$WORKER_ID" \
    --lease-ttl-ms "$LEASE_TTL_MS"
