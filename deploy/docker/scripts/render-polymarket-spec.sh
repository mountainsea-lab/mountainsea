#!/bin/sh
# Renders a MountainSea Polymarket RunSpec from built-in presets
# (`quote-mm` | `smoke` | `live-stage1`) or a custom TOML template.
#
# Never accepts or embeds wallet secrets; only applies structural overrides:
#   - POLYMARKET_RUN_ID
#   - POLYMARKET_INSTRUMENTS (comma-separated canonical `<condition_id>-<token_id>.POLYMARKET`)
#   - Paper-only discovery overrides:
#       POLYMARKET_EVENT_SLUGS, POLYMARKET_MARKET_SLUGS,
#       POLYMARKET_UPDOWN_ASSETS, POLYMARKET_UPDOWN_INTERVAL_MINS,
#       POLYMARKET_UPDOWN_PERIODS, POLYMARKET_UPDOWN_START_OFFSET
#   - Live-only metadata overrides:
#       POLYMARKET_LIVE_ACCOUNT_BINDING, POLYMARKET_LIVE_CREDENTIAL_REF,
#       POLYMARKET_LIVE_APPROVAL_REF
#
# Usage: render-polymarket-spec.sh <quote-mm|smoke|live-stage1|/path/to/spec.toml> <output-path>
set -eu

if [ "$#" -ne 2 ]; then
    echo "usage: $0 <quote-mm|smoke|live-stage1|/path/to/spec.toml> <output-path>" >&2
    exit 2
fi

PRESET_OR_PATH="$1"
OUT_PATH="$2"

if [ -d "/opt/mountainsea/examples" ]; then
    EXAMPLES_DIR="/opt/mountainsea/examples"
elif [ -d "/opt/mountainsea-pm-paper/examples" ]; then
    EXAMPLES_DIR="/opt/mountainsea-pm-paper/examples"
else
    EXAMPLES_DIR="$(CDPATH= cd -- "$(dirname -- "$0")/../../../examples" && pwd)"
fi

IS_LIVE="false"
IS_QUOTE_MM="false"
case "$PRESET_OR_PATH" in
    quote-mm)
        SRC_PATH="${EXAMPLES_DIR}/polymarket-paper-quote-mm.toml"
        IS_QUOTE_MM="true"
        ;;
    smoke)
        SRC_PATH="${EXAMPLES_DIR}/polymarket-paper-smoke.toml"
        ;;
    live-stage1)
        SRC_PATH="${EXAMPLES_DIR}/polymarket-live.example.toml"
        IS_LIVE="true"
        ;;
    *)
        SRC_PATH="$PRESET_OR_PATH"
        if grep -Eq '^[[:space:]]*trading_profile[[:space:]]*=[[:space:]]*"live"' "$SRC_PATH" 2>/dev/null; then
            IS_LIVE="true"
        fi
        ;;
esac

if [ ! -f "$SRC_PATH" ]; then
    echo "error: Polymarket strategy template not found: $SRC_PATH" >&2
    exit 2
fi

RUN_ID_OVERRIDE="${POLYMARKET_RUN_ID:-}"
INSTRUMENTS_OVERRIDE="${POLYMARKET_INSTRUMENTS:-}"
EVENT_SLUGS_OVERRIDE="${POLYMARKET_EVENT_SLUGS:-}"
MARKET_SLUGS_OVERRIDE="${POLYMARKET_MARKET_SLUGS:-}"
UPDOWN_ASSETS="${POLYMARKET_UPDOWN_ASSETS:-}"
UPDOWN_INTERVAL_MINS="${POLYMARKET_UPDOWN_INTERVAL_MINS:-5}"
UPDOWN_PERIODS="${POLYMARKET_UPDOWN_PERIODS:-3}"
UPDOWN_START_OFFSET="${POLYMARKET_UPDOWN_START_OFFSET:-0}"
LIVE_ACCOUNT_BINDING="${POLYMARKET_LIVE_ACCOUNT_BINDING:-}"
LIVE_CREDENTIAL_REF="${POLYMARKET_LIVE_CREDENTIAL_REF:-}"
LIVE_APPROVAL_REF="${POLYMARKET_LIVE_APPROVAL_REF:-}"

if [ "$IS_LIVE" = "true" ]; then
    if [ -n "$EVENT_SLUGS_OVERRIDE" ] || [ -n "$MARKET_SLUGS_OVERRIDE" ] || [ -n "$UPDOWN_ASSETS" ]; then
        echo "error: dynamic polymarket_discovery overrides are forbidden for Live specs; use explicit POLYMARKET_INSTRUMENTS." >&2
        exit 2
    fi
fi

format_csv_toml_array() {
    awk -v raw="$1" '
        BEGIN {
            n = split(raw, parts, ",");
            out = "";
            count = 0;
            for (i = 1; i <= n; i++) {
                gsub(/^[[:space:]]+|[[:space:]]+$/, "", parts[i]);
                if (parts[i] != "") {
                    gsub(/\\/, "\\\\", parts[i]);
                    gsub(/"/, "\\\"", parts[i]);
                    if (count > 0) out = out ", ";
                    out = out "\"" parts[i] "\"";
                    count++;
                }
            }
            if (count > 0) print "[" out "]";
        }
    '
}

INSTRUMENTS_TOML=""
if [ -n "$INSTRUMENTS_OVERRIDE" ]; then
    INSTRUMENTS_TOML="$(format_csv_toml_array "$INSTRUMENTS_OVERRIDE")"
fi

EVENT_SLUGS_TOML=""
if [ -n "$EVENT_SLUGS_OVERRIDE" ]; then
    EVENT_SLUGS_TOML="$(format_csv_toml_array "$EVENT_SLUGS_OVERRIDE")"
fi

MARKET_SLUGS_TOML=""
if [ -n "$MARKET_SLUGS_OVERRIDE" ]; then
    MARKET_SLUGS_TOML="$(format_csv_toml_array "$MARKET_SLUGS_OVERRIDE")"
fi

UPDOWN_ASSETS_TOML=""
if [ -n "$UPDOWN_ASSETS" ]; then
    UPDOWN_ASSETS_TOML="$(format_csv_toml_array "$UPDOWN_ASSETS")"
    case "$UPDOWN_INTERVAL_MINS" in
        ''|*[!0-9]*)
            echo "error: POLYMARKET_UPDOWN_INTERVAL_MINS must be a positive integer" >&2
            exit 2
            ;;
    esac
    case "$UPDOWN_PERIODS" in
        ''|*[!0-9]*)
            echo "error: POLYMARKET_UPDOWN_PERIODS must be a positive integer" >&2
            exit 2
            ;;
    esac
    case "$UPDOWN_START_OFFSET" in
        ''|*[!0-9]*)
            echo "error: POLYMARKET_UPDOWN_START_OFFSET must be a non-negative integer" >&2
            exit 2
            ;;
    esac
fi

awk \
    -v is_live="$IS_LIVE" \
    -v is_quote_mm="$IS_QUOTE_MM" \
    -v run_id="$RUN_ID_OVERRIDE" \
    -v instruments_toml="$INSTRUMENTS_TOML" \
    -v event_slugs_toml="$EVENT_SLUGS_TOML" \
    -v market_slugs_toml="$MARKET_SLUGS_TOML" \
    -v updown_assets_toml="$UPDOWN_ASSETS_TOML" \
    -v updown_interval="$UPDOWN_INTERVAL_MINS" \
    -v updown_periods="$UPDOWN_PERIODS" \
    -v updown_offset="$UPDOWN_START_OFFSET" \
    -v live_binding="$LIVE_ACCOUNT_BINDING" \
    -v live_cred_ref="$LIVE_CREDENTIAL_REF" \
    -v live_approval_ref="$LIVE_APPROVAL_REF" \
    '
    BEGIN {
        in_discovery = 0;
        in_params = 0;
        skip_array = 0;
        saw_discovery = 0;
        emitted_updown = 0;
        replaced_event_slugs = 0;
        replaced_market_slugs = 0;
    }
    function flush_discovery_extras() {
        if (in_discovery) {
            if (event_slugs_toml != "" && !replaced_event_slugs) {
                print "event_slugs = " event_slugs_toml;
                replaced_event_slugs = 1;
            }
            if (market_slugs_toml != "" && !replaced_market_slugs) {
                print "market_slugs = " market_slugs_toml;
                replaced_market_slugs = 1;
            }
            if (updown_assets_toml != "" && !emitted_updown) {
                print "";
                print "[clients.data.polymarket_discovery.updown]";
                print "assets = " updown_assets_toml;
                print "interval_mins = " updown_interval;
                print "periods = " updown_periods;
                print "start_offset_periods = " updown_offset;
                emitted_updown = 1;
            }
        }
    }
    skip_array {
        if ($0 ~ /\]/) {
            skip_array = 0;
        }
        next;
    }
    /^\[/ {
        flush_discovery_extras();
        in_discovery = ($0 ~ /^\[clients\.data\.polymarket_discovery\][[:space:]]*$/) ? 1 : 0;
        if (in_discovery) {
            saw_discovery = 1;
        }
        in_params = ($0 ~ /^\[strategy\.parameters\][[:space:]]*$/) ? 1 : 0;
    }
    run_id != "" && /^run_id[[:space:]]*=/ {
        print "run_id = \"" run_id "\"";
        next;
    }
    instruments_toml != "" && /^instruments[[:space:]]*=/ {
        print "instruments = " instruments_toml;
        if ($0 !~ /\]/) {
            skip_array = 1;
        }
        next;
    }
    in_params && is_quote_mm == "true" && updown_assets_toml != "" && /^allow_dynamic_instruments[[:space:]]*=/ {
        print "allow_dynamic_instruments = true";
        next;
    }
    in_discovery && event_slugs_toml != "" && /^event_slugs[[:space:]]*=/ {
        print "event_slugs = " event_slugs_toml;
        replaced_event_slugs = 1;
        if ($0 !~ /\]/) {
            skip_array = 1;
        }
        next;
    }
    in_discovery && market_slugs_toml != "" && /^market_slugs[[:space:]]*=/ {
        print "market_slugs = " market_slugs_toml;
        replaced_market_slugs = 1;
        if ($0 !~ /\]/) {
            skip_array = 1;
        }
        next;
    }
    is_live == "true" && live_binding != "" && /^account_binding[[:space:]]*=/ {
        print "account_binding = \"" live_binding "\"";
        next;
    }
    is_live == "true" && live_cred_ref != "" && /^credential_ref[[:space:]]*=/ {
        print "credential_ref = \"" live_cred_ref "\"";
        next;
    }
    is_live == "true" && live_approval_ref != "" && /^live_approval_ref[[:space:]]*=/ {
        print "live_approval_ref = \"" live_approval_ref "\"";
        next;
    }
    { print; }
    END {
        flush_discovery_extras();
        if (is_live != "true" && !saw_discovery && (event_slugs_toml != "" || market_slugs_toml != "" || updown_assets_toml != "")) {
            print "";
            print "[clients.data.polymarket_discovery]";
            if (event_slugs_toml != "") print "event_slugs = " event_slugs_toml;
            if (market_slugs_toml != "") print "market_slugs = " market_slugs_toml;
            if (updown_assets_toml != "") {
                print "";
                print "[clients.data.polymarket_discovery.updown]";
                print "assets = " updown_assets_toml;
                print "interval_mins = " updown_interval;
                print "periods = " updown_periods;
                print "start_offset_periods = " updown_offset;
            }
        }
    }
    ' "$SRC_PATH" > "$OUT_PATH"
