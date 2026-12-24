#!/usr/bin/env bash
# Offline MVP v1 + M4 + M5 verification suite for Linux hosts (e.g., VM-0-14-ubuntu).
# Never accesses live exchange endpoints, never reads real credentials, and never starts live execution.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${REPO_ROOT}"

echo "=== [1/7] Git revision, zero-upstream-patch, LF and zero-secret hygiene check ==="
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

# Ensure Linux deployment units, scripts, and zero-secret templates use LF line endings.
for f in deploy/systemd/*.service deploy/scripts/*.sh deploy/docker/scripts/*.sh deploy/docker/.env*.example deploy/docker/docker-compose*.yml ops/*.example ops/*.example.json examples/*.toml; do
  if grep -q $'\r' "${f}"; then
    echo "ERROR: CRLF detected in ${f} (must be LF for Linux deployment)" >&2
    exit 1
  fi
done
# Ensure no template or unit accidentally arms Mainnet Live or embeds private key blocks.
if grep -Eq 'BEGIN (RSA |EC |OPENSSH |ENCRYPTED )?PRIVATE KEY' deploy/systemd/*.service deploy/docker/.env*.example ops/*.example ops/*.example.json examples/*.toml; then
  echo "ERROR: private key material detected in deployment templates or examples" >&2
  exit 1
fi
if grep -Eq '^MOUNTAINSEA_LIVE_EXECUTION_ARMED=true$' deploy/systemd/*.service deploy/docker/.env*.example ops/*.example; then
  echo "ERROR: templates/systemd units must NEVER default MOUNTAINSEA_LIVE_EXECUTION_ARMED=true" >&2
  exit 1
fi
echo "TEMPLATE_HYGIENE_OK"

echo "=== [2/7] Dependency and feature isolation + zero-Python checks ==="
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
  | grep -Eq 'pyo3|python|nautilus-live|nautilus-binance|mountainsea-trading|nautilus-persistence|datafusion|rusqlite'; then
  echo "ERROR: backtest-worker (backtest-engine) leaked forbidden dependencies" >&2
  exit 1
fi
if cargo tree -p mountainsea-worker --no-default-features --features parquet-catalog -e features --offline \
  | grep -Eq 'pyo3|python|nautilus-live|nautilus-binance|mountainsea-trading|rusqlite'; then
  echo "ERROR: backtest-worker (parquet-catalog) leaked live/binance/trading/rusqlite dependencies" >&2
  exit 1
fi
if cargo tree -p mountainsea-worker --no-default-features --features paper-live-node -e features --offline \
  | grep -Eq 'pyo3|python|nautilus-persistence|datafusion|parquet|rusqlite|binance-usdm-exec|binance-usdm-live-exec'; then
  echo "ERROR: trading-worker (paper-live-node) leaked persistence/rusqlite/venue-exec dependencies" >&2
  exit 1
fi
if cargo tree -p mountainsea-worker --no-default-features --features binance-usdm-exec -e features --offline \
  | grep -Eq 'pyo3|python|nautilus-persistence|datafusion|parquet|rusqlite|binance-usdm-live-exec'; then
  echo "ERROR: trading-worker (binance-usdm-exec) leaked persistence/rusqlite/live-exec dependencies" >&2
  exit 1
fi
if cargo tree -p mountainsea-worker --no-default-features --features binance-usdm-live-exec -e features --offline \
  | grep -Eq 'pyo3|python|nautilus-persistence|datafusion|parquet|rusqlite|nautilus-polymarket|polymarket-live-exec'; then
  echo "ERROR: trading-worker (binance-usdm-live-exec) leaked persistence/datafusion/rusqlite/polymarket dependencies" >&2
  exit 1
fi
if cargo tree -p mountainsea-worker --no-default-features --features "paper-live-node,polymarket-data" -e features --offline \
  | grep -Eq 'pyo3|python|nautilus-persistence|datafusion|parquet|rusqlite|binance-usdm-exec|binance-usdm-live-exec|polymarket-live-exec'; then
  echo "ERROR: trading-worker (polymarket-data) leaked persistence/rusqlite/venue-exec/live-exec dependencies" >&2
  exit 1
fi
if cargo tree -p mountainsea-worker --no-default-features --features polymarket-live-exec -e features --offline \
  | grep -Eq 'pyo3|python|nautilus-persistence|datafusion|parquet|rusqlite|binance-usdm-exec|binance-usdm-live-exec'; then
  echo "ERROR: trading-worker (polymarket-live-exec) leaked persistence/rusqlite/binance-exec dependencies" >&2
  exit 1
fi
echo "DEPENDENCY_ISOLATION_OK"

echo "=== [3/7] Build isolated production binaries (offline, non-Live default first) ==="
cargo build -p mountainsea-control --features sqlite --bin mountainsea-control-api --offline
cargo build -p mountainsea-cli --features "binance-usdm-exec backtest-engine" --bin mountainsea-cli --offline
cargo build -p mountainsea-worker --no-default-features --features parquet-catalog --bin mountainsea-backtest-worker --offline
cargo build -p mountainsea-worker --no-default-features --features binance-usdm-exec --bin mountainsea-trading-worker --offline

echo "=== [4/7] Offline CLI + Backtest Worker + non-Live feature-gate smoke ==="
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT
STATE_DIR="${TMP_DIR}/control-state"

./target/debug/mountainsea-cli validate examples/binance-usdm-btc-paper.toml
./target/debug/mountainsea-cli validate examples/binance-usdm-btc-paper-ema-cross.toml
./target/debug/mountainsea-cli validate examples/binance-usdm-multi-paper.toml
./target/debug/mountainsea-cli validate examples/binance-usdm-multi-paper-native.toml
./target/debug/mountainsea-cli validate examples/binance-usdm-btc-testnet-demo.toml
./target/debug/mountainsea-cli validate-backtest examples/binance-usdm-btc-backtest.toml
./target/debug/mountainsea-cli validate-backtest examples/binance-usdm-btc-backtest-bars.toml
./target/debug/mountainsea-cli validate-backtest examples/binance-usdm-btc-backtest-native-bar.toml

# Non-Live CLI MUST reject Mainnet Live configs with exact missing feature notice.
if ./target/debug/mountainsea-cli validate examples/binance-usdm-btc-live.example.toml >"${TMP_DIR}/live-val.out" 2>&1; then
  echo "ERROR: non-Live CLI unexpectedly accepted Live example spec" >&2
  cat "${TMP_DIR}/live-val.out" >&2
  exit 1
fi
grep -q 'binance-usdm-live-exec' "${TMP_DIR}/live-val.out"

# Non-Live trading-worker MUST reject live-control-run immediately before claiming anything.
if ./target/debug/mountainsea-trading-worker live-control-run \
  --state-dir "${STATE_DIR}" \
  --live-policy-file ops/binance-live-policy.example.json \
  --secrets-file ops/binance-live-secrets.example >"${TMP_DIR}/live-worker.out" 2>&1; then
  echo "ERROR: non-Live trading-worker unexpectedly succeeded on live-control-run" >&2
  exit 1
fi
grep -q 'binance-usdm-live-exec' "${TMP_DIR}/live-worker.out"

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

echo "=== [5/7] Offline unit, SQLite, parity, fault-injection, and 4-layer Live gate tests ==="
cargo test --workspace --offline
cargo test -p mountainsea-control --features sqlite --offline
cargo test -p mountainsea-strategy --features nautilus --offline
cargo test -p mountainsea-nautilus --features "paper-live-node,binance-usdm-exec,backtest-engine" --lib --tests --offline
cargo test -p mountainsea-nautilus --features "paper-live-node,binance-usdm-live-exec,backtest-engine" --lib --tests --offline
cargo test -p mountainsea-trading --features binance-usdm-exec --offline
cargo test -p mountainsea-trading --features binance-usdm-live-exec --offline
cargo test -p mountainsea-worker --no-default-features --features binance-usdm-exec --offline
cargo test -p mountainsea-worker --no-default-features --features binance-usdm-live-exec --offline
cargo test -p mountainsea-worker --no-default-features --features parquet-catalog --offline
cargo test -p mountainsea-cli --features "binance-usdm-exec backtest-engine" --offline
cargo test -p mountainsea-cli --features "binance-usdm-live-exec backtest-engine" --offline

# Live-enabled CLI statically validates the Live Stage-1 example (zero network, zero secrets).
cargo build -p mountainsea-cli --features "binance-usdm-live-exec backtest-engine" --bin mountainsea-cli --offline
./target/debug/mountainsea-cli validate examples/binance-usdm-btc-live.example.toml

# Live-enabled worker MUST STILL fail fast when MOUNTAINSEA_LIVE_EXECUTION_ARMED is unset/false.
cargo build -p mountainsea-worker --no-default-features --features binance-usdm-live-exec --bin mountainsea-trading-worker --offline
if MOUNTAINSEA_LIVE_EXECUTION_ARMED=false ./target/debug/mountainsea-trading-worker live-control-run \
  --state-dir "${STATE_DIR}" \
  --live-policy-file ops/binance-live-policy.example.json \
  --secrets-file ops/binance-live-secrets.example >"${TMP_DIR}/live-disarmed.out" 2>&1; then
  echo "ERROR: disarmed Live trading-worker unexpectedly succeeded" >&2
  exit 1
fi
grep -q 'MOUNTAINSEA_LIVE_EXECUTION_ARMED' "${TMP_DIR}/live-disarmed.out"

echo "=== [6/7] Strict Clippy (-D warnings) across all feature combinations ==="
cargo clippy --workspace --all-targets --offline -- -D warnings
cargo clippy -p mountainsea-control --features sqlite --all-targets --offline -- -D warnings
cargo clippy -p mountainsea-strategy --features nautilus --all-targets --offline -- -D warnings
cargo clippy -p mountainsea-nautilus --features "paper-live-node,binance-usdm-exec,backtest-engine" --lib --tests --offline -- -D warnings
cargo clippy -p mountainsea-nautilus --features "paper-live-node,binance-usdm-live-exec,backtest-engine" --lib --tests --offline -- -D warnings
cargo clippy -p mountainsea-backtest --features backtest-engine --all-targets --offline -- -D warnings
cargo clippy -p mountainsea-trading --features binance-usdm-live-exec --all-targets --offline -- -D warnings
cargo clippy -p mountainsea-worker --no-default-features --features binance-usdm-exec --all-targets --offline -- -D warnings
cargo clippy -p mountainsea-worker --no-default-features --features binance-usdm-live-exec --all-targets --offline -- -D warnings
cargo clippy -p mountainsea-worker --no-default-features --features parquet-catalog --all-targets --offline -- -D warnings
cargo clippy -p mountainsea-cli --features "binance-usdm-live-exec backtest-engine" --all-targets --offline -- -D warnings

echo "=== [7/7] Re-verify non-Live default artifacts are restored cleanly ==="
cargo build -p mountainsea-cli --features "binance-usdm-exec backtest-engine" --bin mountainsea-cli --offline
cargo build -p mountainsea-worker --no-default-features --features binance-usdm-exec --bin mountainsea-trading-worker --offline

echo "=== M5_LINUX_OFFLINE_VERIFICATION_OK ==="
