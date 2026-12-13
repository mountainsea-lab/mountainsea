# TASK7 Offline Paper Acceptance Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Complete TASK7's offline Paper lifecycle acceptance with observable readiness, bounded node stop, and one deterministic order/fill confined to Nautilus Sandbox, while documenting that public Binance data acceptance remains unrun.

**Architecture:** Keep production `smoke.exec-tester@1.0.0` order-free. Add a test-only local data source/harness around MountainSea's Paper registrations and Nautilus public `LiveNode` APIs, with a separately scoped test strategy and simulated execution factory. Add a small explicit lifecycle/readiness model that advances only on observed events and a bounded coordinator around Nautilus `start`/`stop`; do not claim Binance wire-protocol acceptance from injected data. If a full buildable client integration cannot be created using public APIs, stop at the narrowest verified boundary and record the blocker rather than substituting a mock lifecycle for Nautilus integration.

**Tech Stack:** Rust 2024, Tokio, MountainSea workspace crates, fixed sibling Nautilus Rust checkout (`nautilus-live`, `nautilus-sandbox`, `nautilus-model`). No Python, secrets, or external network.

---

## File map

- Modify `crates/nautilus/src/node/mod.rs`: add a test-only builder/client seam only if required to assemble deterministic clients around the actual Paper node; preserve production builder registrations.
- Modify `crates/nautilus/src/runtime.rs`: factor explicit node construction/start/stop lifecycle so tests can drive it without entering an unbounded `run()` loop. Keep CLI runtime behavior explicit.
- Create `crates/nautilus/src/readiness.rs`: define phase/event and transition validation; keep types independent of Binance adapter specifics.
- Modify `crates/nautilus/src/lib.rs`: export the readiness and controlled runner API under `paper-live-node` only.
- Create `crates/nautilus/tests/paper_sandbox_acceptance.rs`: feature-gated real Nautilus local-node integration, test-only data injection/strategy, Sandbox matching/fill and shutdown assertions. It must not instantiate Binance data or execution factories.
- Modify `crates/worker/src/bootstrap.rs` and `crates/worker/src/lib.rs` only if a worker-level admission test or reusable bootstrap accessor is required; keep credential/profile rejection before any node build.
- Create `crates/worker/tests/paper_live_node.rs`: feature-gated worker boundary acceptance, asserting local prepare identity and lifecycle entry constraints; no CLI `paper-run` invocation.
- Modify `crates/worker/Cargo.toml`: add only narrowly scoped dev dependencies/features if integration tests require them; do not enable Paper node by default.
- Create `docs/data-execution-clients/paper-acceptance.md`: manual public-data checklist, initially not run and network blocked per user-provided context.
- Update `docs/data-execution-clients/config-driven-client-builders-implementation-plan.md` and the approved spec only to mark accurate TASK7 evidence/status after tests exist.

## API facts and constraints verified before planning

- Fixed Nautilus `LiveNode` has public `start().await`, `stop().await`, `handle()`, `state()`, and `run().await`. `start()` connects clients/starts the trader while retaining the runner for later stop; `stop()` stops trader, drains residual events, finalizes clients, and can return an error. `run()` is unbounded until stop is requested through the public handle.
- Fixed Nautilus `LiveNodeBuilder::add_simulated_exec_client` explicitly registers simulated clients distinct from venue execution clients; the Sandbox factory owns local simulated matching.
- Nautilus `DataClientFactory`/`DataClient` are public, but `DataClient` has a substantial surface. Before implementing a custom fake client, inspect its full trait and the test helpers in the fixed checkout. Prefer an existing public test client if available. Do not add a fake client to production dependencies or expose it in the worker binary.
- MountainSea's production Paper registration currently uses the Binance USD-M live data factory. It cannot safely be re-aimed at an arbitrary local HTTP/WebSocket server. Thus the offline acceptance must inject canonical instrument and market data locally using a test-only Nautilus client/actor or public test hook, and label this as kernel/client lifecycle acceptance, not Binance protocol acceptance.

### Task 1: Prove the public offline test seam and constrain the harness

**Files:**
- Inspect: `crates/nautilus/src/node/mod.rs`
- Inspect: `crates/nautilus/Cargo.toml`
- Inspect fixed Nautilus `crates/common/src/clients/data.rs`, `crates/common/src/factories/client.rs`, Sandbox factory/config, and existing public test helpers.
- Create: `crates/nautilus/tests/paper_sandbox_acceptance.rs` (initial compile-time/RED skeleton only)

- [ ] **Step 1: Add a failing compile-time acceptance skeleton**

Create a feature-gated integration test with a test name describing the required observable path. It must import only public Nautilus APIs and fail initially because the local deterministic client/test strategy seam has not been assembled. Do not use the Binance factory or create network clients.

- [ ] **Step 2: Inspect the complete client traits and upstream Rust test fixtures**

Read the full `DataClient` trait from the fixed checkout and identify all methods required to start/connect/stop, publish an instrument, and dispatch deterministic quote data. Check whether public `TestDataClient`, a test actor, or test helper is exported to downstream crates. Record the specific API names and limitations in this plan's implementation notes before proceeding.

- [ ] **Step 3: Run the narrow test to confirm RED**

Run: `cargo test -p mountainsea-nautilus --features paper-live-node --test paper_sandbox_acceptance --no-run --offline`
Expected: FAIL at the missing test harness/API, before any node starts and without network activity.

- [ ] **Step 4: Choose the smallest public seam**

Use this order: (1) exported public Nautilus test fixture; (2) a compact `#[cfg(test)]` module/unit integration inside the MountainSea crate that has access to public builder APIs; (3) a test-only fake `DataClientFactory` and `DataClient` in the integration test if the entire required trait can be implemented without accessing Nautilus private internals. If none works without private upstream APIs, mark the full path blocked and implement only the independently testable readiness/stop contracts plus honest evidence. Never patch sibling Nautilus or weaken the spec to make the test appear integrated.

- [ ] **Step 5: Commit seam decision and skeleton**

```bash
git add crates/nautilus/tests/paper_sandbox_acceptance.rs docs/superpowers/plans/2026-12-13-task7-offline-paper-acceptance.md
git commit -m "test: define offline Paper acceptance seam"
```

### Task 2: Add and test the readiness state machine

**Files:**
- Create: `crates/nautilus/src/readiness.rs`
- Modify: `crates/nautilus/src/lib.rs`
- Test: unit tests in `readiness.rs`

- [ ] **Step 1: Write failing transition tests**

Cover accepted monotone sequence `Prepared -> NodeConstructed -> DataConnected -> InstrumentReady -> StrategyStarted -> FirstMarketData -> Ready`; reject skipping/reordering and repeated terminal transitions. Cover `Failed { phase, safe_reason }`, `Stopping -> Stopped`, and `Stopping -> StopIncomplete`. Assert debug/display errors do not contain injected secret-like strings.

- [ ] **Step 2: Run RED**

Run: `cargo test -p mountainsea-nautilus --features paper-live-node readiness --offline`
Expected: compile/test failure because the model is not implemented.

- [ ] **Step 3: Implement a minimal phase/event model**

Implement finite enums and a transition method that requires a typed observed event for each phase. Do not infer `DataConnected` from successful builder build or `InstrumentReady` from a configured instrument list. If a phase has no real event source in the chosen harness, expose it as unavailable/blocked rather than allowing a synthetic event from production code to satisfy it. Bound the error reason to non-sensitive stable categories.

- [ ] **Step 4: Run GREEN and transition edge tests**

Run: `cargo test -p mountainsea-nautilus --features paper-live-node readiness --offline`
Expected: all readiness tests pass; invalid progression remains rejected.

- [ ] **Step 5: Commit**

```bash
git add crates/nautilus/src/readiness.rs crates/nautilus/src/lib.rs
git commit -m "feat: model Paper runtime readiness phases"
```

### Task 3: Make node lifecycle explicitly stoppable and bounded

**Files:**
- Modify: `crates/nautilus/src/runtime.rs`
- Modify: `crates/nautilus/src/lib.rs`
- Test: `crates/nautilus/src/runtime.rs`

- [ ] **Step 1: Write failing runner contract tests**

Test that node construction failure never starts/stops a node; start success followed by stop success reaches `Stopped`; start/stop error remains a phase-specific failure; a stop deadline returns `StopIncomplete`, never `Stopped`. Use an injected lifecycle trait/closure only for deterministic timeout tests, while at least one feature-on test drives Nautilus's real public `LiveNode::start` and `stop` methods.

- [ ] **Step 2: Run RED**

Run: `cargo test -p mountainsea-nautilus --features paper-live-node runtime --offline`
Expected: fail because the stoppable/bounded lifecycle API and state assertions do not yet exist.

- [ ] **Step 3: Implement the smallest lifecycle coordinator**

Factor construction from running, use `LiveNode::start()` for an embedding/testable runner, and provide an explicit bounded-stop method. Request shutdown through Nautilus's public handle/state mechanism and await its public `stop()` lifecycle within a deadline. Make deadline expiration observable as `StopIncomplete`; do not report success merely because a timeout future elapsed. Ensure the CLI's explicitly requested long-running path still uses `run()` or equivalent servicing loop and cannot accidentally treat `start()` as an unattended runner.

- [ ] **Step 4: Run GREEN, including teardown behavior**

Run: `cargo test -p mountainsea-nautilus --features paper-live-node runtime --offline`
Expected: lifecycle contract tests pass; no node is left running after successful cases. Timeout case proves the coordinator reports incomplete and drops/tears down test resources according to actual Nautilus behavior.

- [ ] **Step 5: Commit**

```bash
git add crates/nautilus/src/runtime.rs crates/nautilus/src/lib.rs
git commit -m "feat: add bounded Paper node shutdown"
```

### Task 4: Exercise a deterministic Sandbox order/fill in a real Nautilus node

**Files:**
- Create/modify: `crates/nautilus/tests/paper_sandbox_acceptance.rs`
- Modify: `crates/nautilus/Cargo.toml` only if the test target needs a test-only dependency.

- [ ] **Step 1: Write the failing end-to-end assertions**

Assert the test harness uses a fixed synthetic instrument, emits a fixed quote/tick, test strategy observes the event and submits exactly one uniquely identified marketable order, local Sandbox produces a fill event, the callback returns to that same test strategy, and no venue execution factory/client is registered. Production smoke strategy remains unchanged and order-free.

- [ ] **Step 2: Run RED without network access**

Run: `cargo test -p mountainsea-nautilus --features paper-live-node --test paper_sandbox_acceptance --offline`
Expected: test compiles and fails at missing deterministic data/order/fill behavior, or compilation reports the precise missing public API seam. It must not attempt a socket connection.

- [ ] **Step 3: Implement test-only harness and strategy**

Use only Nautilus public Rust builder/client interfaces and Sandbox simulated execution factory. Gate all harness strategy/factory code behind the integration-test target (or `#[cfg(test)]` module); do not export it from production library. Avoid adding Binance execution adapters. Feed canonical instrument/quote/tick through the verified local test seam. Configure Sandbox with explicit runtime-only deterministic fill/fee models where required by the fixed API. Prove networking is structurally absent by asserting the only data client is the local test client and the only execution client is the simulated Sandbox ID.

- [ ] **Step 4: Run GREEN and negative guard assertions**

Run: `cargo test -p mountainsea-nautilus --features paper-live-node --test paper_sandbox_acceptance --offline`
Expected: one deterministic order, one local fill, callback observed, no venue execution route, successful node stop. Also assert configured Paper production bootstrap rejects credential references and authenticated profile before any node/client start.

- [ ] **Step 5: Commit**

```bash
git add crates/nautilus/tests/paper_sandbox_acceptance.rs crates/nautilus/Cargo.toml
git commit -m "test: verify offline Sandbox order and fill"
```

### Task 5: Add worker boundary integration acceptance

**Files:**
- Create: `crates/worker/tests/paper_live_node.rs`
- Modify: `crates/worker/Cargo.toml` only for required dev dependencies/test target features.
- Modify: `crates/worker/src/bootstrap.rs` only if a narrow testable boundary needs to be exposed.

- [ ] **Step 1: Write failing worker boundary assertions**

Cover anonymous public Paper/Sandbox prepare succeeds and exposes the expected data and simulated execution identities; credential reference, authenticated profile, non-Paper profile, and non-Sandbox mode are rejected before node start. Ensure errors omit credential reference contents. Assert test acceptance does not invoke the `paper-run` command or create a Binance client.

- [ ] **Step 2: Run RED**

Run: `cargo test -p mountainsea-worker --features paper-live-node --test paper_live_node --offline`
Expected: fail on any missing boundary contract; no external connections are attempted.

- [ ] **Step 3: Add minimal worker integration seam**

Reuse `prepare_local_public_paper` and the test-only Nautilus runner hook. Avoid widening production visibility solely for tests unless needed for a stable API. Keep default features empty and test target explicitly gated so ordinary worker builds do not link/start Nautilus live node.

- [ ] **Step 4: Run GREEN**

Run: `cargo test -p mountainsea-worker --features paper-live-node --test paper_live_node --offline`
Expected: all accepted/rejected profiles behave as specified and no node run is triggered by prepare-only tests.

- [ ] **Step 5: Commit**

```bash
git add crates/worker/tests/paper_live_node.rs crates/worker/Cargo.toml crates/worker/src/bootstrap.rs
git commit -m "test: cover worker Paper acceptance boundary"
```

### Task 6: Publish honest manual acceptance record

**Files:**
- Create: `docs/data-execution-clients/paper-acceptance.md`
- Modify: `docs/data-execution-clients/config-driven-client-builders-implementation-plan.md`
- Modify: `docs/superpowers/specs/2026-12-13-task7-offline-paper-acceptance-design.md`

- [ ] **Step 1: Draft status and checklist**

Record public Binance data acceptance as `Not run / blocked: local proxy routing not working`, based on user-provided context. Include exact explicit `paper-run <run-spec.toml>` invocation, the Paper/Sandbox and no-credential safeguards, how to inspect readiness/logged destinations, how to stop the process, and blank timestamp/result/evidence fields. State that the offline Sandbox test exercises Nautilus kernel and local simulated execution, not Binance wire protocol or public connectivity.

- [ ] **Step 2: Review claims against test artifacts**

For each acceptance checklist item, link the exact offline test or mark it as manual/unrun. Do not state `Ready` or `passed` based only on builder construction. Do not run `paper-run` as part of authoring this record.

- [ ] **Step 3: Update formal plan status**

Mark only demonstrated TASK7 subitems complete. Keep public endpoint acceptance pending/blocked and TASK8 unstarted. Preserve user's uncommitted `README.md` exactly; never add it to staging or include it in commits.

- [ ] **Step 4: Commit documentation**

```bash
git add docs/data-execution-clients/paper-acceptance.md docs/data-execution-clients/config-driven-client-builders-implementation-plan.md docs/superpowers/specs/2026-12-13-task7-offline-paper-acceptance-design.md
git commit -m "docs: record Paper acceptance evidence and limits"
```

### Task 7: Verify feature boundaries and final acceptance

**Files:**
- All files changed above; do not modify `README.md`.

- [ ] **Step 1: Run default offline checks**

Run: `cargo test --workspace --offline`
Expected: default workspace tests pass; no LiveNode build/run occurs in default feature set.

- [ ] **Step 2: Run feature-on unit and integration checks**

Run: `cargo test -p mountainsea-nautilus --features paper-live-node --offline`
Run: `cargo test -p mountainsea-worker --features paper-live-node --offline`
Expected: readiness, bounded lifecycle, worker boundary, and Sandbox order/fill tests pass offline. These commands must not invoke the Binance `paper-run` CLI path.

- [ ] **Step 3: Run formatting, lint, and diff review**

Run: `cargo fmt --all -- --check`
Run: `cargo clippy -p mountainsea-nautilus -p mountainsea-worker --features paper-live-node --all-targets -- -D warnings`
Run: `git diff --check`
Expected: all pass. Review `git status --short` and stage/commit only intended TASK7 files; retain the user's pre-existing `README.md` modification unstaged and uncommitted.

- [ ] **Step 4: Confirm acceptance boundaries**

Verify the manual acceptance document remains `Not run / blocked`, TASK8 remains unstarted, no real credential was read, no external network test ran, and the test binary's only execution client is Nautilus Sandbox simulated execution.

- [ ] **Step 5: Commit any final test/documentation corrections**

```bash
git add <only-reviewed-TASK7-files>
git commit -m "test: finalize offline Paper readiness acceptance"
```

---

## Execution notes

- Every test step is offline and uses `--offline`; do not invoke `paper-run`.
- Preserve the user-edited root `README.md` unstaged, unmodified, and uncommitted.
- Do not add Python, credentials, proxy features, Binance live execution, or TASK8 work.
- Follow TDD: for each behavior, observe RED before implementation and GREEN after; if a seam cannot be tested with public APIs, document the blocker and narrow the claim instead of claiming full end-to-end integration.
- Use the fixed sibling Nautilus checkout only as a dependency/source of public Rust APIs. Do not modify that checkout.

## Current implementation status (2026-12-13)

- Completed and verified: test-only Sandbox fixture per-run sender/counters; callback barriers for strategy `on_start` and Sandbox fill; two sequential fixture runs in one integration test. No fixed startup/fill sleeps remain.
- Existing readiness transition model tests remain pure unit tests. Production lifecycle wiring is blocked because public downstream callbacks do not expose every required connection/instrument-ready phase.
- Production bounded shutdown remains blocked: `LiveNode::run_with_mode` drives its event loop and calls `finalize_stop()` internally. Cancelling that future at a caller timeout can prevent Nautilus teardown, so no generic timeout/drop wrapper was added or claimed as safe.
- A separately executed historical `paper-run` was later identified in `docs/data-execution-clients/test001.txt`. It proves public WebSocket and Sandbox client connectivity/startup only; the partial capture has no first market data, instrument readiness, exit code, or shutdown completion. A controlled repeat remains blocked by local proxy routing. TASK8 remains unstarted.
