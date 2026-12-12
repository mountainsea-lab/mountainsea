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

The initial worker binaries are scaffolds and do not start a trading runtime yet. Nautilus builders and strategy adapters are intentionally gated on a spike against the pinned Nautilus revision. No Python runtime or binding is part of this workspace.

Keep credentials in a secret provider. Do not commit credentials, run data, or local deployment configuration.
