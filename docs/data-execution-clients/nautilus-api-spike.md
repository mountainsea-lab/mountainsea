# Nautilus Rust API spike

**Status: TASK1 compile-only API matrix passed against the user's selected current sibling checkout.** Workspace integration/build is a separate follow-up; no production client or node assembly has been implemented.

This record verifies public Rust API compatibility only. It does not build/run a node, connect to a venue, submit orders, resolve credentials, or prove deployment network egress policy.

## Selected source evidence

| Item | Evidence |
| --- | --- |
| Source repository | Same project-sibling checkout used by `catalog_capture`: `../nautilus_trader` (also referenced there through the alias path `../nautilus_trader_quantity_commission`) |
| Selected full SHA | `c44835296360074146b048771897d9de09563926` (observed current checkout; both sibling path aliases resolve to this revision) |
| Candidate package version | `0.70.0` (`Cargo.toml` workspace package) |
| License declaration | Nautilus source uses LGPL-3.0; local workspace manifests observed with `LGPL-3.0-only`. Project notice/compliance review is still a release/legal follow-up. |
| CI comparison | `catalog_capture/.github/workflows/ci.yml` names repo `graceyangfan/nautilus_trader`, ref `995d80b95bdee8cc133647f8ded08a5ba9a36a72`; its current local sibling checkout is `c44835296360074146b048771897d9de09563926`. User confirmed current sibling revision is the intended working version, so CI SHA is retained only as comparison evidence. |
| Toolchain | Rust `1.100.1` (`catalog_capture/rust-toolchain.toml`) |

The spike uses the existing sibling checkout at
`/Volumes/wdata/trader/nautilus_trader` via its absolute local paths. No second
Nautilus source copy was created and no Nautilus checkout was changed. Both
`nautilus_trader` and `nautilus_trader_quantity_commission` currently report
`c44835296360074146b048771897d9de09563926`; the Cargo dependency uses the former
path. The immutable `catalog_capture` CI SHA differs, but the user explicitly
selected the current sibling checkout for this work.

## Compile-only Rust API spike

The isolated sample is `crates/nautilus/examples/client_build_spike.rs`; its
local-only manifest is `crates/nautilus/examples/client_build_spike/Cargo.toml`.
The manifest points at the existing sibling checkout by absolute path and is
not a portable dependency declaration. It constructs typed configs/factories
and inert builders only. It never calls `LiveNode::build/run`,
`BacktestNode::build/run`, or any network/client start method.

Verified public symbols and mapping facts:

- `nautilus_binance::config::BinanceDataClientConfig` accepts
  `BinanceProductType::UsdM`, `BinanceEnvironment::Live`, and absent
  `api_key`/`api_secret` fields.
- `BinanceDataClientFactory::new()` implements the public data factory API.
- `nautilus_sandbox::{SandboxExecutionClientConfig,
  SandboxExecutionClientFactory}` are public re-exports. Config requires an
  explicit account ID, venue, starting balance, account/OMS settings, and a
  deliberate fee model (including explicit zero fee if desired).
- `LiveNode::builder(TraderId, Environment::Live)` supports
  `add_data_client(Option<String>, Box<dyn DataClientFactory>,
  Box<dyn ClientConfig>)` and
  `add_simulated_exec_client(Option<String>,
  Box<dyn SimulatedExecutionClientFactory>, Box<dyn ClientConfig>)`.
- `BinanceExecutionClientConfig` accepts the USD-M product/environment and
  account ID; `BinanceExecutionClientFactory::new()` and
  `LiveNodeBuilder::add_exec_client` compile for the formal venue execution
  registration surface. The spike does not run this node or use credentials.
- `nautilus_backtest` exposes `BacktestRunConfig`, `BacktestDataConfig`,
  `BacktestVenueConfig`, and `BacktestNode::builder`. In the current revision,
  the `BacktestNode` module is gated behind the crate's `streaming` feature;
  the spike enables `streaming` without Python.
- Binance's canonical USD-M perpetual ID in the current checkout's Rust example is
  `BTCUSDT-PERP.BINANCE` (`crates/adapters/binance/examples/futures/node_data_tester.rs`).
- Public USD-M data can be anonymous: the current futures data client builds a
  separate public WebSocket client with `None` API key/secret, and its data config
  example sets both credentials to `None`.

Minimal compile command used (with the current sibling checkout available at the local paths in the isolated manifest):

```sh
cargo check --manifest-path crates/nautilus/examples/client_build_spike/Cargo.toml \
  --bin client-build-spike --offline
```

Result: passed with Nautilus package version `0.70.0`. The resolved feature
tree explicitly enables `nautilus-live/node` and
`nautilus-backtest/streaming`; no Python or `examples` feature appeared. The
Binance, Sandbox and Backtest dependencies use `default-features = false`.
Backtest streaming/catalog support brings in the required persistence and
native dependencies without enabling Python.

The Binance adapter crate contains both data and venue execution code and has no separate execution-disable feature. The spike type-checks execution config/factory and `add_exec_client` in a separate inert builder; it does not run/register that builder as a product profile or create credentials.

## API matrix evidence and limitations

- **Binance USD-M public data:** typed config/factory and `LiveNode` registration compile; anonymous market-data credentials confirmed by source.
- **Paper simulated execution:** Sandbox config/factory and `add_simulated_exec_client` compile; candidate/current source routes Sandbox submit to its local matching engine.
- **Live venue execution:** Binance execution config/factory and `add_exec_client` compile. This verifies the client-construction API only. The spike does not start a client or submit an order.
- **Backtest:** typed venue/data/run configs and `BacktestNode::builder` compile with `streaming`. Node is neither built nor run. Historical catalog path is only a placeholder string for type validation.

The Binance adapter includes both data and live execution code in one crate and has no execution-disable feature. Enabling it for data therefore also links the adapter execution implementation. Profile safety must be enforced by which factory is configured/registered, plus later binary/integration policy tests. No live credentials are created or read here.

## Paper order-path evidence and limitations

Source reviewed at the current checkout revision:

- `crates/adapters/sandbox/src/lib.rs` describes Sandbox as using
  `OrderMatchingEngine` to simulate execution without exchange order execution.
- `crates/adapters/sandbox/src/factory.rs` implements
  `SimulatedExecutionClientFactory` and creates `SandboxExecutionClient`.
- `crates/adapters/sandbox/src/execution.rs` implements `submit_order` by
  handing the command to local `SandboxInner::apply_submit_order`; the Sandbox
  initializes an `OrderMatchingEngine` per instrument and processes local
  quote/book/trade events through that engine.
- `crates/live/src/node/builder.rs` keeps adapter execution and simulated
  execution as separate factory-entry variants.

This is source/API evidence, not deployment security proof. Paper runtime
implementation must later test its actual registration profile, credential
non-access and live-order egress policy. No real or simulated order was
submitted in this spike.

## Decision and open items

- **Rust-only API compatibility for current sibling revision:** PASS for data,
  simulated execution, live execution registration surface and Backtest
  config/node-builder surface.
- **Anonymous public data config and canonical instrument ID:** PASS by source inspection of the current adapter example/client.
- **Python/examples features:** absent from the resolved spike feature tree.
- **MountainSea implementation status:** No Nautilus dependency was added to the main workspace and no production builder/runtime code was added. The spike manifest intentionally uses the local sibling checkout and is not portable.
- **Paper runtime egress/secret safety:** deferred to the Paper runtime implementation task; not proven by this typecheck.
- **Live execution activation:** API compatibility only. This does not authorize enabling live order submission in production.
- **License/source review:** LGPL-3.0 notices/metadata were identified; project release/license compatibility review remains a legal/compliance follow-up.
- **Workspace integration/build:** not run; reserved for later implementation work.

