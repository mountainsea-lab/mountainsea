#!/bin/sh
# Renders a MountainSea Binance USD-M Testnet/Demo strategy RunSpec from built-in presets
# (`s1` | `s2` | `smoke`) or a custom TOML template, aligning `environment`, `account_binding`,
# `credential_ref`, `run_id`, optional `MOUNTAINSEA_INSTRUMENTS`, and bidirectional
# `MOUNTAINSEA_SHORT_ENABLED` (`true` -> `short.enabled=true` + `allowed_sides="both"`,
# `false` -> `short.enabled=false` + `allowed_sides="long_only"`).
#
# Usage: render-run-spec.sh <s1|s2|smoke|/path/to/spec.toml> <output-path>
set -eu

if [ "$#" -ne 2 ]; then
    echo "usage: $0 <s1|s2|smoke|/path/to/spec.toml> <output-path>" >&2
    exit 2
fi

PRESET_OR_PATH="$1"
OUT_PATH="$2"

SIM_ENV="${BINANCE_SIM_ENV:-testnet}"
case "$SIM_ENV" in
    testnet|demo) ;;
    *)
        echo "error: BINANCE_SIM_ENV must be 'testnet' or 'demo' (got '$SIM_ENV'); Mainnet 'live' is forbidden here." >&2
        exit 2
        ;;
esac

ACCOUNT_BINDING="${BINANCE_SIM_ACCOUNT_BINDING:-${SIM_ENV}:btc-sim}"
CREDENTIAL_REF="${BINANCE_SIM_CREDENTIAL_REF:-secret:binance:${SIM_ENV}:btc-sim}"
RUN_ID_OVERRIDE="${MOUNTAINSEA_RUN_ID:-}"
SHORT_ENABLED="${MOUNTAINSEA_SHORT_ENABLED:-true}"
INSTRUMENTS_OVERRIDE="${MOUNTAINSEA_INSTRUMENTS:-}"

case "$SHORT_ENABLED" in
    true|false) ;;
    *)
        echo "error: MOUNTAINSEA_SHORT_ENABLED must be 'true' or 'false' (got '$SHORT_ENABLED')." >&2
        exit 2
        ;;
esac

if [ -d "/opt/mountainsea/examples" ]; then
    EXAMPLES_DIR="/opt/mountainsea/examples"
elif [ -d "/opt/mountainsea-testnet/examples" ]; then
    EXAMPLES_DIR="/opt/mountainsea-testnet/examples"
else
    EXAMPLES_DIR="$(CDPATH= cd -- "$(dirname -- "$0")/../../../examples" && pwd)"
fi

IS_SMOKE="false"
case "$PRESET_OR_PATH" in
    s1)
        SRC_PATH="${EXAMPLES_DIR}/binance-usdm-btc-testnet-ewo-lambo-s1.toml"
        ;;
    s2)
        SRC_PATH="${EXAMPLES_DIR}/binance-usdm-btc-testnet-ewo-lambo-s2.toml"
        ;;
    smoke)
        SRC_PATH="${EXAMPLES_DIR}/binance-usdm-btc-testnet-demo.toml"
        IS_SMOKE="true"
        ;;
    *)
        SRC_PATH="$PRESET_OR_PATH"
        ;;
esac

if [ ! -f "$SRC_PATH" ]; then
    echo "error: strategy template not found: $SRC_PATH" >&2
    exit 2
fi

# Format optional comma-separated MOUNTAINSEA_INSTRUMENTS into a valid TOML string array.
INSTRUMENTS_TOML=""
if [ -n "$INSTRUMENTS_OVERRIDE" ]; then
    INSTRUMENTS_TOML="$(awk -v raw="$INSTRUMENTS_OVERRIDE" '
        BEGIN {
            n = split(raw, parts, ",");
            out = "";
            count = 0;
            for (i = 1; i <= n; i++) {
                gsub(/^[[:space:]]+|[[:space:]]+$/, "", parts[i]);
                if (parts[i] != "") {
                    if (count > 0) out = out ", ";
                    out = out "\"" parts[i] "\"";
                    count++;
                }
            }
            if (count > 0) print "[" out "]";
        }
    ')"
fi

awk \
    -v sim_env="$SIM_ENV" \
    -v account_binding="$ACCOUNT_BINDING" \
    -v credential_ref="$CREDENTIAL_REF" \
    -v run_id="$RUN_ID_OVERRIDE" \
    -v short_enabled="$SHORT_ENABLED" \
    -v is_smoke="$IS_SMOKE" \
    -v instruments_toml="$INSTRUMENTS_TOML" \
    '
    BEGIN { in_short = 0; in_risk_limits = 0; skip_instruments_array = 0; }
    skip_instruments_array {
        if ($0 ~ /\]/) {
            skip_instruments_array = 0;
        }
        next;
    }
    /^\[/ {
        in_short = ($0 ~ /^\[strategy\.parameters\.short\][[:space:]]*$/) ? 1 : 0;
        in_risk_limits = ($0 ~ /^\[risk\.limits\][[:space:]]*$/) ? 1 : 0;
    }
    run_id != "" && /^run_id[[:space:]]*=/ {
        print "run_id = \"" run_id "\"";
        next;
    }
    /^environment[[:space:]]*=[[:space:]]*"(testnet|demo)"/ {
        print "environment = \"" sim_env "\"";
        next;
    }
    /^account_binding[[:space:]]*=/ {
        print "account_binding = \"" account_binding "\"";
        next;
    }
    /^credential_ref[[:space:]]*=/ {
        print "credential_ref = \"" credential_ref "\"";
        next;
    }
    instruments_toml != "" && /^instruments[[:space:]]*=/ {
        print "instruments = " instruments_toml;
        if ($0 !~ /\]/) {
            skip_instruments_array = 1;
        }
        next;
    }
    in_short && is_smoke != "true" && /^enabled[[:space:]]*=[[:space:]]*(true|false)/ {
        print "enabled = " short_enabled;
        next;
    }
    in_risk_limits && is_smoke != "true" && /^allowed_sides[[:space:]]*=[[:space:]]*"(long_only|both)"/ {
        if (short_enabled == "true") {
            print "allowed_sides = \"both\"";
        } else {
            print "allowed_sides = \"long_only\"";
        }
        next;
    }
    { print; }
    ' "$SRC_PATH" > "$OUT_PATH"
