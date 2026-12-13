# Paper Acceptance Record

## Current status

**Public Binance data acceptance: Not run / blocked: local proxy routing not working.** No `paper-run` command has been executed for this record. No real credentials were read and no external network acceptance was attempted.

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

### 6. Manual public Binance data acceptance (not run)

Only after local proxy routing works and the operator has confirmed the host egress policy, the separate manual command is:

```text
paper-run <run-spec.toml>
```

This command may connect to Binance public market-data endpoints and start the Paper runtime. It is not an automated test command. Follow the manual checklist below, keep execution set to Sandbox, and do not supply credentials. Current status remains `Not run / blocked: local proxy routing not working`.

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
| Run timestamp | Not run |
| Spec identifier/hash | Not run |
| Host egress/proxy evidence | Blocked: local proxy routing not working |
| Public data connected | Not run |
| Instrument ready | Not run |
| First market data observed | Not run |
| Sandbox execution identity confirmed | Not run |
| No order endpoint/credential observed | Not run |
| Shutdown result | Not run |
| Evidence/log reference | None |

## Boundaries and remaining work

- Offline Sandbox integration: test-only order/fill, observed strategy start callback, deterministic barriers, and sequential same-process repeatability passed. The test explicitly requests stop and waits for the Hosted run future; it does not inject a stop timeout or prove cleanup after an early failure while the run future remains pending.
- Readiness model: ordered transition unit tests pass, but the production Paper runner does not publish a readiness state. The current public Nautilus APIs expose a run loop and strategy callbacks, but no downstream hook for all required client-connected/instrument-ready lifecycle observations. Do not claim production `Ready` or bind the model to synthetic events.
- Bounded shutdown: not implemented for the production worker. Nautilus `run_with_mode` owns the event loop and performs `finalize_stop()` only as that loop exits. Timing out and dropping its future would cancel that teardown, so a timeout wrapper is not a safe substitute. A supported API/coordinator must request stop and keep servicing/awaiting finalization before it can report `Stopped`; deadline expiry must remain `StopIncomplete`.
- Worker static prepare/rejection boundary: passed offline. It does not start the production Binance data client.
- Public Binance data acceptance and deployment egress inspection: not run, blocked as stated above.
- TASK8 Live execution: not started.
