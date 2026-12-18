#!/usr/bin/env bash
# Offline MVP v1 verification suite for Linux hosts (e.g., VM-0-14-ubuntu).
# Never accesses live exchange endpoints, never reads credentials, and never starts live execution.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${REPO_ROOT}"

echo "=== [1/6] Git revision and zero-upstream-patch check ==="
echo "mountainsea HEAD: $(git rev-parse HEAD)"
echo "mountainsea status:"
git status --short
echo "nautilus_trader HEAD: $(git -C ../nautilus_trader rev-parse HEAD)"
NAUTILUS_DIRTY="$(git -C ../nautilus_trader status --short)"
if [[ -n "${NAUTILUS_DIRTY}" ]]; then
  echo "ERROR: ../nautilus_trader must remain unmodified:" >&2
  echo "${NAUTILUS_DIRTY}" >&2
  exit 1
fi
rustc --version
cargo --version

echo "=== [2/6] Dependency isolation and zero-Python checks ==="
if cargo tree -p mountainsea-core -p mountainsea-control -p mountainsea-strategy -e features --offline \
  | grep -Eq 'nautilus-|pyo3|python'; then
  echo "ERROR: unexpected Nautilus or Python dependency in core/control/strategy" >&2
  exit 1
fi
if cargo tree -p mountainsea-control --features sqlite -e features --offline \
  | grep -Eq 'nautilus-|tokio|pyo3|python'; then
  echo "ERROR: unexpected Nautilus/Tokio/Python dependency in control (sqlite)" >&2
  exit 1
fi
if cargo tree --workspace --all-features -e features --offline \
  | grep -Eq 'pyo3|python'; then
  echo "ERROR: unexpected Python/pyo3 dependency in workspace" >&2
  exit 1
fi
if cargo tree -p mountainsea-worker --no-default-features --features backtest-engine -e features --offline \
  | grep -Eq 'pyo3|python|nautilus-live|nautilus-binance|mountainsea-trading|nautilus-persistence|datafusion'; then
  echo "ERROR: backtest-worker leaked trading/live/persistence/Python dependencies" >&2
  exit 1
fi
if cargo tree -p mountainsea-worker --no-default-features --features paper-live-node -e features --offline \
  | grep -Eq 'pyo3|python|nautilus-persistence|datafusion|parquet'; then
  echo "ERROR: trading-worker leaked persistence/datafusion/Python dependencies" >&2
  exit 1
fi
if cargo tree -p mountainsea-worker --no-default-features --features binance-usdm-exec -e features --offline \
  | grep -Eq 'pyo3|python|nautilus-persistence|datafusion|parquet'; then
  echo "ERROR: trading-worker (binance-usdm-exec) leaked persistence/datafusion/Python dependencies" >&2
  exit 1
fi
echo "DEPENDENCY_ISOLATION_OK"

echo "=== [3/6] Build all 4 MVP v1 binaries (offline) ==="
cargo build -p mountainsea-control --bin mountainsea-control-api --offline
cargo build -p mountainsea-cli --features "binance-usdm-data backtest-engine" --bin mountainsea-cli --offline
cargo build -p mountainsea-worker --features backtest-engine --bin mountainsea-backtest-worker --offline
cargo build -p mountainsea-worker --features paper-live-node --bin mountainsea-trading-worker --offline

echo "=== [4/6] Offline unit, parity, Sandbox acceptance, and HTTP API tests ==="
cargo test --workspace --offline
cargo test -p mountainsea-strategy --features nautilus --offline
cargo test -p mountainsea-cli --features "binance-usdm-data backtest-engine" --offline
cargo test -p mountainsea-nautilus --features "paper-live-node binance-usdm-data backtest-engine" --lib --tests --offline
cargo test -p mountainsea-worker --features "paper-live-node backtest-engine" --offline

echo "=== [5/6] Strict Clippy (-D warnings) ==="
cargo clippy --workspace --all-targets --offline -- -D warnings
cargo clippy -p mountainsea-strategy --features nautilus --all-targets --offline -- -D warnings
cargo clippy -p mountainsea-cli --features "binance-usdm-data backtest-engine" --all-targets --offline -- -D warnings
cargo clippy -p mountainsea-nautilus --features "paper-live-node binance-usdm-data backtest-engine" --lib --tests --offline -- -D warnings
cargo clippy -p mountainsea-backtest --features backtest-engine --all-targets --offline -- -D warnings
cargo clippy -p mountainsea-trading --features "paper-live-node binance-usdm-data" --all-targets --offline -- -D warnings
cargo clippy -p mountainsea-worker --features "paper-live-node backtest-engine" --all-targets --offline -- -D warnings

echo "=== [6/6] Offline end-to-end CLI + Backtest Worker control-job smoke ==="
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT
STATE_DIR="${TMP_DIR}/control-state"

./target/debug/mountainsea-cli validate examples/binance-usdm-btc-paper.toml
./target/debug/mountainsea-cli validate examples/binance-usdm-btc-paper-ema-cross.toml
./target/debug/mountainsea-cli validate examples/binance-usdm-multi-paper.toml
./target/debug/mountainsea-cli validate examples/binance-usdm-multi-paper-native.toml
./target/debug/mountainsea-cli validate-backtest examples/binance-usdm-btc-backtest.toml
./target/debug/mountainsea-cli validate-backtest examples/binance-usdm-btc-backtest-bars.toml
./target/debug/mountainsea-cli validate-backtest examples/binance-usdm-btc-backtest-native-bar.toml
./target/debug/mountainsea-cli control submit-backtest \
  examples/binance-usdm-btc-backtest.toml \
  --idempotency-key linux-verify-bt-1 \
  --state-dir "${STATE_DIR}"
./target/debug/mountainsea-backtest-worker run-control-job --state-dir "${STATE_DIR}"
./target/debug/mountainsea-cli control status example-btc-backtest --state-dir "${STATE_DIR}"
./target/debug/mountainsea-cli control audit --run-id example-btc-backtest --state-dir "${STATE_DIR}"
REPORT_JSON="${STATE_DIR}/artifacts/example-btc-backtest/gen-1/report.json"
REPORT_HTML="${STATE_DIR}/artifacts/example-btc-backtest/gen-1/report.html"
test -s "${REPORT_JSON}"
test -s "${REPORT_HTML}"
./target/debug/mountainsea-cli report-html "${REPORT_JSON}" --out "${TMP_DIR}/rendered.html"
grep -q '<svg' "${TMP_DIR}/rendered.html"
if grep -Eq 'https?://' "${TMP_DIR}/rendered.html"; then
  echo "ERROR: rendered HTML report must not reference external URLs" >&2
  exit 1
fi

echo "=== MVP_V1_LINUX_OFFLINE_VERIFICATION_OK ==="
