# Paper Acceptance Record

## Current status

**Public Binance data acceptance: Partially observed on server (`VM-0-14-ubuntu`), not accepted as complete.** The captured `paper-run` output in [`test001.txt`](test001.txt) shows that a server run started on 2026-12-14 at 06:41:56 UTC (`nautilus 0.70.0`, `rustc 1.100.1`, `x86_64-unknown-linux-gnu`), registered `binance-usdm-md` and `binance-paper-sim`, connected both Binance Futures public WebSockets, connected the Sandbox execution client, completed startup reconciliation with 0 orders/fills/positions, started the order-free `SMOKE-001` strategy, and entered the event loop. The capture contains no first market-data event (current `NautilusSmokeStrategy` has an empty `on_start` and does not subscribe to quotes/trades yet), no explicit instrument-ready observation, and no stop request, completed shutdown, or exit code. Server offline tests for V2 (`validate-paper`), V3 (`paper_live_node` 5/5 and full worker 27/27), and V6 unit tests (`mountainsea-nautilus --lib` 22/22) passed and are recorded in [`server-validation-runbook.md`](server-validation-runbook.md).

The historical run used [`examples/binance-usdm-btc-paper.toml`](../../examples/binance-usdm-btc-paper.toml), whose data client is public Binance USD-M with `environment = "live"`, while execution is `mode = "sandbox"`. The checked-in spec has no credential reference. This establishes the configured boundary and the logged Sandbox identity; it does not independently prove that no credential was available in the process environment or that no unlogged endpoint was contacted.

The offline Sandbox integration test uses a test-only local Nautilus data client, a real Nautilus `LiveNode` Hosted event loop, and Nautilus Sandbox simulated execution. It proves that an instrument event was enqueued, the strategy's real `on_start` and quote callbacks ran, one test order was submitted and filled, and the Hosted run future completed after a stop request within the 2 second wait. Fixture sender/counters are now per-run, and `Notify` barriers replace the fixed startup/fill sleeps. The acceptance case runs two fixture instances sequentially in one process and both completed successfully. The test does not prove instrument readiness/registration before the quote, Binance endpoints, proxy routing, deployment egress, or the production Binance data client connection. See [`paper_sandbox_acceptance.rs`](../../crates/nautilus/tests/paper_sandbox_acceptance.rs).

The worker boundary test verifies anonymous public Paper/Sandbox preparation, client identities, credential-reference rejection, authenticated-profile rejection, and rejection of non-trading/non-Paper profiles. Preparation builds static Binance data factory/config values but does not create or start a client. See [`paper_live_node.rs`](../../crates/worker/tests/paper_live_node.rs).

The production strategy `smoke.exec-tester@1.0.0` remains order-free. The single order in the offline integration belongs to a strategy compiled only into that integration-test target and is routed to the Sandbox simulated execution client.

## Commands by verification scenario

Run these commands from the repository root. Automated commands below use Cargo offline mode and do not invoke `paper-run`.

### 1. Default workspace regression suite

```sh
cargo test --workspace --offline
```

Runs the default-feature workspace tests. The Paper worker integration target is feature-gated, so this command does not run it or start a LiveNode.

### 2. Real local Nautilus Sandbox order/fill integration

```sh
cargo test -p mountainsea-nautilus \
  --features 'paper-live-node binance-usdm-data' \
  --test paper_sandbox_acceptance --offline
```

`paper_sandbox_acceptance` serially runs the same local fixture twice in one test process. The fixture uses per-run sender/counters and callback barriers, so no fixed delay is used for startup or fill observation.

### 3. Worker Paper prepare and rejection boundary

```sh
cargo test -p mountainsea-worker \
  --features paper-live-node \
  --test paper_live_node --offline
```

Checks static public Paper/Sandbox preparation, returned client identities, and rejection of credential references, authenticated data profiles, and unsupported run profiles. It does not build or start the prepared Binance client.

### 4. All Nautilus and worker tests with Paper features

```sh
cargo test -p mountainsea-nautilus \
  --features 'paper-live-node binance-usdm-data' \
  --lib --tests --offline

cargo test -p mountainsea-worker \
  --features paper-live-node --offline
```

- The fixture's strategy start, quote, fill, and sequential same-process repeatability are covered by `paper_sandbox_acceptance` using per-run state and callback barriers.
- Production readiness wiring and bounded shutdown/timeout teardown are not implemented; see the boundaries section above.

### 5. Formatting, strict lint, and patch whitespace

```sh
cargo fmt --all -- --check

cargo clippy -p mountainsea-nautilus -p mountainsea-worker \
  --features 'paper-live-node binance-usdm-data' \
  --lib --tests -- -D warnings

git diff --check
```

The Clippy command checks the feature-on library and test targets. It excludes examples for the same example-only dependency reason described above.

### 6. Server manual public Binance data run (partial evidence)

The captured output records running on `VM-0-14-ubuntu`:

```text
./target/debug/mountainsea-trading-worker paper-run examples/binance-usdm-btc-paper.toml
```

Evidence file: [`test001.txt`](test001.txt), SHA-256 `d18531db974227ed5ed1ca2dc8e0335eaff4344ee1bcb6ba22b23117e2b64b2b` (superseding the earlier 2026-12-13 truncated capture). The run-spec SHA-256 measured on Linux (`VM-0-14-ubuntu`, LF line endings) is `9a5e74fe057183446035424f5fd27e7c532496ce8df50ede63a54bb880346ab2`.

Observed from the capture (`2026-12-14T06:41:56Z`–`06:41:58Z`):

- `DataClient-binance-usdm-md` and `ExecutionClient-binance-paper-sim` were registered.
- Binance Futures market and public WebSockets reported connected (`Connected: client_id=binance-usdm-md`).
- Sandbox execution reported connected for venue `BINANCE` and account `BINANCE-PAPER`.
- Reconciliation completed with zero orders, fills, and positions.
- The order-free `SMOKE-001` strategy and event loop started (with Nautilus warning that `on_start` was not overridden).

Not present in the capture: a received quote/trade (current `NautilusSmokeStrategy` does not subscribe to market data), explicit instrument readiness, a stop request, teardown logs, or an exit code. Therefore this run is not a completed public-data or shutdown acceptance.

### 7. Future manual public Binance data acceptance rerun

Only after local proxy routing works and the operator has confirmed the host egress policy, the separate manual command is:

```text
paper-run <run-spec.toml>
```

This command may connect to Binance public market-data endpoints and start the Paper runtime. It is not an automated test command. Follow the manual checklist below, keep execution set to Sandbox, and do not supply credentials. The repeat run is currently blocked by local proxy routing.

## Manual public-data acceptance checklist

Run this only when local proxy routing works and the operator has confirmed the host's egress policy. This command is intentionally not part of automated acceptance:

```text
paper-run <run-spec.toml>
```

Before running, verify the spec selects the Paper trading profile, Sandbox execution, the anonymous public market-data profile, and contains no credential reference. Do not provide live execution credentials. Do not change the execution mode to a venue/live client.

Observe startup logs for the configured public data client ID, simulated execution client ID, and the expected Binance public market-data destination. Confirm the execution registration is the Nautilus Sandbox client and that no Binance order endpoint is contacted. A successful node build alone is not readiness: record actual data connection, instrument availability, strategy startup, and first market-data observations separately.

Stop with `Ctrl-C` and wait for the node to report shutdown/disconnection completion. If it does not finish, record shutdown as incomplete and capture the final safe logs. Do not infer a clean stop from the signal alone.

| Field | Result |
|---|---|
| Run timestamp | 2026-12-14 06:41:56 UTC (`VM-0-14-ubuntu`, partial capture) |
| Spec identifier/hash | `examples/binance-usdm-btc-paper.toml`; Linux LF SHA-256 `9a5e74fe057183446035424f5fd27e7c532496ce8df50ede63a54bb880346ab2` |
| Host egress/proxy evidence | Server `VM-0-14-ubuntu` connected both Binance public WebSockets directly (`x86_64-unknown-linux-gnu`, `nautilus 0.70.0`). Local dev proxy diagnosis: Nautilus WebSocket does not inherit ambient `HTTP_PROXY`/`HTTPS_PROXY` when `BinanceDataClientConfig.proxy_url` is `None`. |
| Public data connected | Observed: client and both public WebSockets logged `connected` |
| Instrument ready | Not observed (no explicit log/callback wired yet) |
| First market data observed | Not observed (`SMOKE-001` does not subscribe to quotes/trades yet) |
| Sandbox execution identity confirmed | Observed: `binance-paper-sim`, `BINANCE-PAPER`, venue `BINANCE` |
| No order endpoint/credential observed | Spec has no credential reference and reconciliation reported zero orders/fills; absence of unlogged access is not independently proven |
| Shutdown result | Not observed; capture ends at `Event loop starting` without Ctrl-C teardown or exit code |
| Evidence/log reference | [`test001.txt`](test001.txt); SHA-256 `d18531db974227ed5ed1ca2dc8e0335eaff4344ee1bcb6ba22b23117e2b64b2b` |

## Boundaries and remaining work

- Offline Sandbox integration (V4 + V6 + V7): `paper_sandbox_acceptance` (5 tests) drives `PaperNodeCoordinator::build_hosted` over a real Hosted `LiveNode` with `ObservedDataClientFactory` (**zero upstream `nautilus_trader` modifications**), verifying real `DataConnectionObserver` connection outcomes, real `on_start`/`on_instrument`/`on_quote` callbacks reaching `PaperPhase::Ready`, one deterministic Sandbox order/fill callback, idempotent double stop reaching `PaperPhase::Stopped`, sequential repeatability, real connect failure/timeout/unconnected client -> `Failed(DataConnection)`, and real disconnect delay exceeding `stop_deadline` -> `StopIncomplete` with clean disposal.
- Readiness & bounded shutdown (V6 + V7): implemented entirely in MountainSea (`crates/nautilus/src/observed_client.rs`, `readiness.rs`, `smoke.rs`, `runtime.rs`). Unit and fault-injection suites pass locally (36 lib tests + 5 integration tests in `mountainsea-nautilus`, 29 tests in `mountainsea-worker`, strict Clippy `-D warnings`).
- Local proxy & full Stage A–I verification: `mountainsea-trading-worker paper-run` accepts explicit worker deployment env var `MOUNTAINSEA_DATA_PROXY_URL` (`http://`/`https://`, redacted, rejected on `socks*`, never in `RunSpec`). On 2026-12-16 (`07:43:15Z`–`07:43:27Z`), a local Windows ConPTY run via `http://127.0.0.1:7897` observed stages A–I end-to-end: Binance Futures market/public WebSockets connected, Sandbox reconciled (0/0/0), `BTCUSDT-PERP.BINANCE` cache-ready, first real trade (`price=44429.30 size=0.058`), `Paper runtime reached Ready`, real `Ctrl-C` (`0x03`) bounded shutdown (`delay_post_stop=2s`, `timeout_disconnection=5s`, `stop_deadline=15s`), `All engine clients disconnected`, `kernel: Disposed`, `Paper runtime stopped cleanly: phase=Stopped`, and exit code `0`.
- Remaining server validation: sync the committed `mountainsea` tree to `VM-0-14-ubuntu` and re-run V1–V7 on the Linux target (no `nautilus_trader` patch required).
- TASK8 Live execution: not started.
