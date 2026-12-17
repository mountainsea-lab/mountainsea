# MountainSea

MountainSea is a Rust trading application platform built around Nautilus Trader. It provides a control plane, shared strategy contract, isolated backtest and trading workers, and versioned run artifacts.

## Workspace layout

- `crates/core` contains domain types and configuration concerns (`mountainsea-core`).
- `crates/control` contains API and orchestration application modules (`mountainsea-control`).
- `crates/strategy` defines the shared, runtime-independent strategy contract.
- `crates/nautilus` is the only platform integration boundary for Nautilus APIs.
- `crates/backtest` and `crates/trading` own separate runtime assembly.
- `crates/worker` exposes separate `mountainsea-backtest-worker` and `mountainsea-trading-worker` binaries. They must run as separate processes.
- `crates/cli` is the operator-facing command line entry point.

Logical modules such as secrets, persistence, artifacts, and reporting remain explicit boundaries, but are not forced into standalone Cargo packages before their dependencies and consumers justify that split.

## Development

The workspace pins Rust 1.100.1 to match the Nautilus development environment.

```sh
cargo metadata --format-version 1 --no-deps
cargo check --workspace
cargo test --workspace
cargo clippy --workspace --all-targets
```

Current status:
- **M1 (Paper vertical slice)**: `mountainsea-cli validate <path>` provides static Paper configuration validation, `mountainsea-control` provides validated v1 API/worker wire DTO to `RunSpec` mapping (including `strategy.parameters`), `mountainsea-trading` owns Paper profile validation and runtime orchestration, and `mountainsea-trading-worker` (built with `--features paper-live-node`) supports `validate-paper` and explicit `paper-run` against Binance USDⓈ-M public market data with Nautilus Sandbox simulated execution, lifecycle readiness tracking, bounded shutdown, and optional deployment proxy routing via `MOUNTAINSEA_DATA_PROXY_URL` (no live orders; Paper fills do not equal live exchange execution). Both order-free `smoke.exec-tester@1.0.0` (`examples/binance-usdm-btc-paper.toml`) and shared `trend.ema-cross@1.0.0` (`examples/binance-usdm-btc-paper-ema-cross.toml`) are supported in Sandbox Paper mode.
- **M2 (Offline Backtest + Shared Strategy vertical slice)**: `mountainsea-strategy` provides a runtime-independent `SignalStrategy` contract (`smoke.exec-tester@1.0.0` and `trend.ema-cross@1.0.0`) shared identically between Backtest and Paper Sandbox via `NautilusSharedStrategy`; `mountainsea-backtest` owns static backtest validation, execution orchestration, deterministic per-fill records (`BacktestFillRecord` / CSV export), versioned JSON/Markdown `BacktestReportV1` export with BLAKE3 canonical digests, and structured `diff_backtest_reports`; `mountainsea-backtest-worker` (built with `--features backtest-engine`) supports `validate-backtest` and `run-backtest <spec.toml> [--report <out.json>] [--fills-csv <fills.csv>]` (see `examples/binance-usdm-btc-backtest.toml`); `mountainsea-cli` supports `validate-backtest`, `report-summary`, and `diff-reports`.
- **M3 (Local Control Plane, HTTP API, Persistence, Runtime Telemetry, Worker Dispatch & Audit Log)**: `mountainsea-control` (zero Nautilus dependencies, pure Rust stdlib HTTP/1.1) provides the `RunStore` port + atomic `JsonFileRunStore`, the `AuditLog` port + append-only `JsonlAuditLog`, the `TelemetryStore` port + append-only `JsonlTelemetryStore` (`orders.jsonl` / `fills.jsonl` + `ControlTelemetrySummary` account equity/position/PnL snapshots), `LocalRunControl` implementing `RunControl` with idempotent Paper/Backtest submission, monotonic generation fencing, `spec_hash`-bound worker command outbox (`WorkerCommandEnvelopeV1` / `BacktestJobCommandV1`), expiration-checked worker command claiming (`claim_paper_start`, `claim_backtest_job`), fenced stop polling (`poll_stop_command`), worker state, Paper runtime telemetry & Paper/Backtest outcome projection, secret-free auditing, and the `mountainsea-control-api` HTTP/1.1 JSON server (`/healthz`, `/v1/runs`, `/v1/runs/backtest`, `/v1/runs/{id}`, `/v1/runs/{id}/telemetry`, `/v1/runs/{id}/orders`, `/v1/runs/{id}/fills`, `/v1/runs/{id}/stop`, `/v1/outbox`, `/v1/audit`, optional `MOUNTAINSEA_CONTROL_API_TOKEN` Bearer auth); `mountainsea-cli control` exposes the same local workflows (including `telemetry`, `orders`, and `fills`) against `--state-dir`; `mountainsea-backtest-worker run-control-job` and `mountainsea-trading-worker control-run` directly consume fenced outbox commands and project lifecycle states, runtime telemetry, artifacts, and outcomes back into `--state-dir` (with `mountainsea-trading-worker control-run` honoring both HTTP/CLI stop and OS `Ctrl-C`).
- **MVP v1 Linux deployment kit**: `deploy/systemd/` (isolated `mountainsea-control-api`, per-run `mountainsea-trading-worker@`, and zero-egress `mountainsea-backtest-worker@` units), `ops/*.env.example` (zero-secret env templates), `deploy/scripts/verify-mvp-linux.sh` (offline verification suite), and `docs/mvp-v1-linux-deployment-runbook.md` (Linux operations & `VM-0-14-ubuntu` sign-off checklist).
- **M4.1 (Multi-instrument & K-line Bar pipeline)**: `mountainsea-core` and `mountainsea-control` support `BarInterval` (`1m`..`1M`, rejecting unsupported Futures `1s`), `DataSubscription::Bars(BarInterval)`, canonical multi-instrument `<BASE>USDT-PERP.BINANCE` lists, and `bar_csv` backtest datasets; `mountainsea-strategy` extends `SignalStrategy::on_bar` / `BarSnapshot` and tracks per-instrument EMA state with `quote_mid` or `bar_close` price sources; `mountainsea-nautilus`, `mountainsea-backtest`, `mountainsea-worker`, and `mountainsea-cli` support multi-instrument subscriptions, bar replay/telemetry, bar-level Backtest/Paper parity tests, and examples (`examples/binance-usdm-btc-backtest-bars.toml`, `examples/binance-usdm-multi-paper.toml`).
- **Future milestones**: M4.2–M4.5 (order intent expansion & business strategies, platform Risk Guard & runtime pause/cancel/flatten commands, Parquet catalog `BacktestNode`, enhanced metrics & standalone HTML reports — see `docs/m4-strategy-data-risk-plan.md`), Linux target (`VM-0-14-ubuntu`) final sign-off, database-backed control storage / remote CLI / worker leases (M5), and Live execution (TASK8). No Python runtime or binding is part of this workspace.

Keep credentials in a secret provider. Do not commit credentials, run data, or local deployment configuration.
