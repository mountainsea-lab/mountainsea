# Paper Acceptance Record

## Current status

**Public Binance data acceptance: Partially observed in a historical run, not accepted as complete.** The captured `paper-run` output in [`test001.txt`](test001.txt) shows that a run started on 2026-12-13 at 12:54:27 UTC, connected both Binance Futures public WebSockets, connected the Sandbox execution client, completed startup reconciliation, started the order-free smoke strategy, and entered the event loop. The capture contains no first market-data event, explicit instrument-ready observation, process exit status, stop request, or completed shutdown. A later repeat remains blocked by local proxy routing. No new external network run was performed while preparing this record.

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

### 6. Historical manual public Binance data run (partial evidence)

The original captured output records Cargo launching:

```text
target/debug/mountainsea-trading-worker paper-run examples/binance-usdm-btc-paper.toml
```

Evidence file: [`test001.txt`](test001.txt), SHA-256 `ee6ccf98ff1b04bc0f444e3643d6c1f9d6444fd6bb0b262c35459a07b98837af`. The file repeats the beginning of the log after the first complete startup sequence and ends mid-line, so it is treated as a partial capture. The run-spec SHA-256 at review time is `9a5e74fe057183446035424f5fd27e7c532496ce8df50ede63a54bb880346ab2`.

Observed from the capture:

- `DataClient-binance-usdm-md` and `ExecutionClient-binance-paper-sim` were registered.
- Binance Futures market and public WebSockets reported connected.
- Sandbox execution reported connected for venue `BINANCE` and account `BINANCE-PAPER`.
- Reconciliation completed with zero orders, fills, and positions.
- The order-free `SMOKE-001` strategy and event loop started.

Not present in the capture: a received quote/trade, explicit instrument readiness, a stop request, teardown logs, or an exit code. Therefore this run is not a completed public-data or shutdown acceptance.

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
| Run timestamp | 2026-12-13 12:54:27 UTC (historical partial capture) |
| Spec identifier/hash | `examples/binance-usdm-btc-paper.toml`; SHA-256 `9a5e74fe057183446035424f5fd27e7c532496ce8df50ede63a54bb880346ab2` at review time |
| Host egress/proxy evidence | Historical log shows two Binance public WebSockets connected; route/proxy mechanism not captured. A repeat is blocked by current local proxy routing. |
| Public data connected | Observed: client and both public WebSockets logged `connected` |
| Instrument ready | Not observed |
| First market data observed | Not observed |
| Sandbox execution identity confirmed | Observed: `binance-paper-sim`, `BINANCE-PAPER`, venue `BINANCE` |
| No order endpoint/credential observed | Spec has no credential reference and reconciliation reported zero orders/fills; absence of unlogged access is not independently proven |
| Shutdown result | Not observed; capture ends after event-loop startup and then repeats/truncates |
| Evidence/log reference | [`test001.txt`](test001.txt); SHA-256 `ee6ccf98ff1b04bc0f444e3643d6c1f9d6444fd6bb0b262c35459a07b98837af` |

## Boundaries and remaining work

- Offline Sandbox integration: test-only order/fill, observed strategy start callback, deterministic barriers, and sequential same-process repeatability passed. The test explicitly requests stop and waits for the Hosted run future; it does not inject a stop timeout or prove cleanup after an early failure while the run future remains pending.
- Readiness model: ordered transition unit tests pass, but the production Paper runner does not publish a readiness state. The current public Nautilus APIs expose a run loop and strategy callbacks, but no downstream hook for all required client-connected/instrument-ready lifecycle observations. Do not claim production `Ready` or bind the model to synthetic events.
- Bounded shutdown: not implemented for the production worker. Nautilus `run_with_mode` owns the event loop and performs `finalize_stop()` only as that loop exits. Timing out and dropping its future would cancel that teardown, so a timeout wrapper is not a safe substitute. A supported API/coordinator must request stop and keep servicing/awaiting finalization before it can report `Stopped`; deadline expiry must remain `StopIncomplete`.
- Worker static prepare/rejection boundary: passed offline. It does not start the production Binance data client.
- Public Binance data acceptance and deployment egress inspection: a historical partial run proved public WebSocket and Sandbox client connectivity, but did not capture market data, instrument readiness, routing details, or shutdown. Completion remains blocked pending a controlled rerun with working local proxy routing.
- TASK8 Live execution: not started.
