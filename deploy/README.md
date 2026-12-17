# Deployment

Linux MVP v1 deployment templates for running MountainSea as isolated Rust services (Paper/Sandbox trading, offline deterministic backtesting, and local HTTP/1.1 control plane).

## Contents

- `systemd/mountainsea-control-api.service`: Pure-Rust HTTP/1.1 control plane (`127.0.0.1:8080`, persisted `control-state.json`, `audit.jsonl`, `orders.jsonl`, `fills.jsonl`).
- `systemd/mountainsea-trading-worker@.service`: Per-run Paper/Sandbox worker (`1 process = 1 LiveNode`, `Restart=no`, `KillSignal=SIGINT`, `TimeoutStopSec=30s`).
- `systemd/mountainsea-backtest-worker@.service`: Isolated oneshot offline backtest worker (`PrivateNetwork=true`, bounded CPU/memory, zero egress).
- `scripts/verify-mvp-linux.sh`: Offline-only Linux verification suite (dependency isolation, zero-Python, 4-binary build, full tests, strict Clippy, and CLI + Backtest Worker control-job smoke).
- Environment templates (no real secrets): [`../ops/control-api.env.example`](../ops/control-api.env.example) and [`../ops/trading-worker.env.example`](../ops/trading-worker.env.example).

## Runbooks

- MVP v1 Linux installation, operations, and `VM-0-14-ubuntu` sign-off: [`../docs/mvp-v1-linux-deployment-runbook.md`](../docs/mvp-v1-linux-deployment-runbook.md)
- Paper runtime step-by-step V1–V7 validation checklist: [`../docs/data-execution-clients/server-validation-runbook.md`](../docs/data-execution-clients/server-validation-runbook.md)

> Security boundary: MVP v1 supports anonymous Binance USDⓈ-M public market data with Nautilus Sandbox simulated execution and offline CSV backtests only. Live exchange execution (TASK8) is not enabled; never place live trading credentials in Paper worker environments or repository files.
