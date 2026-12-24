# Deployment

Linux production deployment templates for running MountainSea as isolated, least-privilege Rust services across Control Plane, Paper/Sandbox, Binance Testnet/Demo, Mainnet Live (behind 4-layer safety gates), and zero-egress Offline Backtest.

## Contents

- `systemd/mountainsea-control-api.service`: Pure-Rust HTTP/1.1 control plane (`127.0.0.1:8080`, zero Nautilus, configurable `--storage json|sqlite` via `MOUNTAINSEA_CONTROL_STORAGE`, Bearer auth via `MOUNTAINSEA_CONTROL_API_TOKEN`).
- `systemd/mountainsea-trading-worker@.service`: Per-run Paper/Sandbox worker (`1 process = 1 LiveNode`, anonymous public data only, `Restart=no`, `KillSignal=SIGINT`, `TimeoutStopSec=30s`).
- `systemd/mountainsea-trading-worker-testnet@.service`: Isolated Binance USDⓈ-M Testnet/Demo worker running as dedicated user `mountainsea-testnet`, using `/opt/mountainsea-testnet/bin/mountainsea-trading-worker` (compiled with `binance-usdm-exec` ONLY, never `binance-usdm-live-exec`), HTTP `--api-url` lease renewal, `MOUNTAINSEA_LIVE_EXECUTION_ARMED=false`, and `InaccessiblePaths=` blocking all Live directories.
- `systemd/mountainsea-trading-worker-live@.service`: Isolated Binance USDⓈ-M Mainnet Live worker running as dedicated user `mountainsea-live`, using `/opt/mountainsea-live/bin/mountainsea-trading-worker` (compiled explicitly with `binance-usdm-live-exec`), `live-control-run` with `--live-policy-file` + `--secrets-file`, default `MOUNTAINSEA_LIVE_EXECUTION_ARMED=false` (fail-closed until manual sign-off), and `InaccessiblePaths=` blocking Testnet, Backtest, and Control DB directories.
- `systemd/mountainsea-trading-worker-polymarket-paper@.service`: Isolated Polymarket Paper/Sandbox worker running as dedicated user `mountainsea-pm-paper`, using `/opt/mountainsea-pm-paper/bin/mountainsea-trading-worker` (compiled strictly with `paper-live-node,polymarket-data`, zero wallet secrets, `TimeoutStopSec=35s`), and `InaccessiblePaths=` blocking Live, Binance, Backtest, and Control DB directories.
- `systemd/mountainsea-trading-worker-polymarket-live@.service`: Isolated Polymarket Mainnet Live worker running as dedicated user `mountainsea-pm-live`, using `/opt/mountainsea-pm-live/bin/mountainsea-trading-worker` (compiled strictly with `polymarket-live-exec`), `live-control-run` with `--live-policy-file` + `--secrets-file`, default `MOUNTAINSEA_LIVE_EXECUTION_ARMED=false`, `TimeoutStopSec=60s` (exceeding Polymarket's 30s disconnection + 30s settlement window), and `InaccessiblePaths=` blocking Paper, Binance, Backtest, and Control DB directories.
- `systemd/mountainsea-backtest-worker@.service`: Isolated oneshot offline backtest worker (`PrivateNetwork=true`, bounded CPU/memory, zero egress, zero live/binance/trading dependencies).
- `scripts/verify-mvp-linux.sh`: Offline-only Linux verification suite (LF & zero-secret hygiene, 10 dependency/feature isolation gates covering Binance & Polymarket bidirectional isolation, zero-Python check, non-Live feature-gate rejection smoke, full offline unit/SQLite/parity/fault-injection/4-layer-Live-gate tests, strict Clippy `-D warnings`, and Backtest control-job + standalone HTML smoke).
- `docker/`: Source-built multi-stage Docker Compose deployments:
  - Binance USDⓈ-M Testnet/Demo (`Dockerfile`, `docker-compose.yml`, `.env.example`, `up-testnet.sh`, `ctl.sh`, [`docker/README.md`](docker/README.md))
  - Polymarket Paper/Sandbox & Mainnet Live (`Dockerfile.polymarket`, `docker-compose.polymarket.yml`, `.env.polymarket.example`, `up-polymarket-paper.sh`, `up-polymarket-live.sh`, `ctl-polymarket.sh`, [`../docs/polymarket-deployment-runbook.md`](../docs/polymarket-deployment-runbook.md))
- Zero-secret environment, policy, and secret-map templates:
  - [`../ops/control-api.env.example`](../ops/control-api.env.example)
  - [`../ops/trading-worker.env.example`](../ops/trading-worker.env.example)
  - [`../ops/trading-worker-testnet.env.example`](../ops/trading-worker-testnet.env.example)
  - [`../ops/trading-worker-live.env.example`](../ops/trading-worker-live.env.example)
  - [`../ops/trading-worker-polymarket-paper.env.example`](../ops/trading-worker-polymarket-paper.env.example)
  - [`../ops/trading-worker-polymarket-live.env.example`](../ops/trading-worker-polymarket-live.env.example)
  - [`../ops/binance-testnet-secrets.example`](../ops/binance-testnet-secrets.example)
  - [`../ops/binance-live-secrets.example`](../ops/binance-live-secrets.example)
  - [`../ops/binance-live-policy.example.json`](../ops/binance-live-policy.example.json)
  - [`../ops/polymarket-live-secrets.example`](../ops/polymarket-live-secrets.example)
  - [`../ops/polymarket-live-policy.example.json`](../ops/polymarket-live-policy.example.json)

## Runbooks

- Linux installation, multi-environment isolation, operations, and `VM-0-14-ubuntu` sign-off: [`../docs/mvp-v1-linux-deployment-runbook.md`](../docs/mvp-v1-linux-deployment-runbook.md)
- Paper runtime V1–V7 validation checklist: [`../docs/data-execution-clients/server-validation-runbook.md`](../docs/data-execution-clients/server-validation-runbook.md)
- Binance Testnet/Demo local-proxy validation runbook: [`../docs/data-execution-clients/binance-testnet-demo-validation-runbook.md`](../docs/data-execution-clients/binance-testnet-demo-validation-runbook.md)
- Binance Mainnet Live manual launch & emergency runbook: [`../docs/data-execution-clients/binance-live-launch-runbook.md`](../docs/data-execution-clients/binance-live-launch-runbook.md)
- Polymarket Paper/Live deployment, wallet setup, & emergency runbook: [`../docs/polymarket-deployment-runbook.md`](../docs/polymarket-deployment-runbook.md)

> Security boundary: Default binaries and templates NEVER enable or arm Mainnet Live execution. Keep `mountainsea`, `mountainsea-testnet`, `mountainsea-live`, `mountainsea-pm-paper`, and `mountainsea-pm-live` users, binary directories, secret files (`0600`), and deployment policies (`0440`) strictly isolated, and never commit real credentials to git.
