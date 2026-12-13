# TASK7 Paper Run Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 提供仅由显式 `paper-run <run-spec.toml>` 触发的 Binance 公共行情 + Sandbox simulated execution Paper node smoke run，并在 Idle node 上挂载无下单 smoke strategy。

**Architecture:** `mountainsea-nautilus` 在现有纯静态 registrations 上增加单独 runtime consumer：build node 后 add native strategy，再调用固定 Nautilus API 的 run。worker 提供无凭证本地 Paper prepare 路径，绝不伪造 fenced controller metadata；CLI 的 `validate-paper` 继续纯静态，显式 `paper-run` 才消费配置、prepare、打印安全提示并运行。

**Tech Stack:** Rust workspace，Nautilus 固定 sibling checkout Rust API，Cargo feature gates，TOML，Rust unit tests。

---

## 文件职责

- `crates/nautilus/src/node/mod.rs`：保留纯静态 builder 注册职责，不加入网络启动副作用。
- `crates/nautilus/src/runtime.rs`：新建运行时消费函数；执行 build、Idle add_strategy、run 的顺序。
- `crates/nautilus/src/smoke.rs`：保留 MountainSea registry adapter；确保 DataActor hooks 不订阅、不下单。
- `crates/nautilus/src/lib.rs`：只在 `paper-live-node` 暴露 runtime API。
- `crates/nautilus/src/tests/runtime.rs`：新增生命周期/安全边界单元或可离线集成测试。
- `crates/worker/src/bootstrap.rs`：新增明确的本地、匿名 Paper prepare API，不伪造 generation/fence。
- `crates/worker/src/task7_tests.rs`：覆盖本地 prepare 的 profile、credential、无秘密 provider 等策略。
- `crates/worker/src/lib.rs`：feature gate TASK7 测试和公开模块。
- `crates/worker/src/bin/trading-worker.rs`：将命令解析分离为纯函数；保留 `validate-paper`，新增显式 `paper-run` dispatch。
- `crates/worker/src/bin` 测试位置：验证参数/dispatch 纯逻辑，不运行真实 node。
- `crates/nautilus/Cargo.toml`、`crates/worker/Cargo.toml`：显式 feature/dependency wiring；禁止默认 feature 启动或联网。
- `docs/data-execution-clients/config-driven-client-builders.md`：记录 TASK7 实际运行行为和限制。

## Task 1: 固定 Nautilus 生命周期 API 和可离线测试接缝

**Files:**
- Inspect: `/Volumes/wdata/trader/nautilus_trader/crates/live/src/node/`
- Create: `crates/nautilus/src/runtime.rs`
- Modify: `crates/nautilus/src/lib.rs`
- Test: `crates/nautilus/src/tests/runtime.rs`

- [x] **Step 1: 检查固定 checkout 的精确方法签名**

运行：

```bash
rtk grep -n -E 'pub fn build\(|fn add_strategy|pub fn run\(|fn run\(' /Volumes/wdata/trader/nautilus_trader/crates/live/src/node/*.rs
```

逐个读取命中源码，确认 `LiveNodeBuilder::build`、`LiveNode::add_strategy`、`LiveNode::run` 的返回类型、错误类型、节点状态限制与所有权；不假设 `run` 是阻塞或 async。

- [ ] **Step 2: 先写失败测试，锁定 runtime 操作顺序的可测接口**

采用一个窄的私有生命周期 helper/trait，把 sequence 映射为 build -> add strategy -> run；测试 fake 记录顺序且 builder consume 语义与上游一致。测试应断言顺序 `build, add_strategy, run`，并断言 build 失败时后两步均未调用。若固定 Nautilus 类型无法注入 fake，改用私有泛型 sequence helper，只暴露一个生产函数接真类型。

运行：

```bash
rtk cargo test -p mountainsea-nautilus --features paper-live-node --lib runtime
```

预期：测试因 `runtime` helper/API 不存在而失败。

- [ ] **Step 3: 添加最小 runtime consumer**

`runtime.rs` 中消费 `PaperNodeRegistrations`，只实现构建 builder、build node、用 `NautilusSmokeStrategy::new` 构造 strategy、在 build 后 Idle node 上 add_strategy、再调用公开 run API。传播错误，不吞错、不fallback。不要改变 `assemble_paper_node` 的静态语义。

- [ ] **Step 4: 验证 RED 转 GREEN**

运行上述命令。预期 lifecycle sequence 测试通过；额外确认 runtime API 的 `build` 只在显式 runtime 函数内出现。

- [x] **Step 5: 检查 smoke adapter 不含订单或订阅副作用**

源码审查确认 `crates/nautilus/src/smoke.rs` 仅通过 `nautilus_strategy!` 声明 native adapter 和空 `DataActor` impl；没有 subscribe、submit/place order 或订单对象创建。adapter 只校验 registry key/version 与空参数配置。

## Task 2: 添加不依赖伪造 fencing 的本地匿名 Paper prepare

**Files:**
- Modify: `crates/worker/src/bootstrap.rs`
- Modify: `crates/worker/src/lib.rs`
- Create: `crates/worker/src/task7_tests.rs`

- [ ] **Step 1: 写失败测试覆盖本地无凭证 prepare**

从当前测试 fixture 构造 Paper Sandbox `RunSpec`。测试期待一个无 provider/fence 参数的明确本地 API 能返回 opaque bootstrap/registrations；确认输入包含 `credential_ref: None`，data profile 为 `PublicStream`，执行为 `Sandbox`。另测修改为 credential reference 后被拒绝。

运行：

```bash
rtk cargo test -p mountainsea-worker --features paper-live-node --lib task7
```

预期：本地 API 不存在而失败。

- [ ] **Step 2: 添加本地 prepare API**

提供名称明确的 API，例如 `prepare_local_public_paper(spec)`。在创建 Nautilus factory/config 前检查 run kind/profile/execution mode、data public profile、无 credential refs、strategy key/version；然后复用 `build_paper_clients` 与 `assemble_paper_node`。不得调用 `prepare_paper_worker`，不得生成虚构 generation、hash fence、授权或 SecretProvider。

- [x] **Step 3: 验证 RED 转 GREEN**

运行 Task 1 命令及：

```bash
rtk cargo test -p mountainsea-worker --features paper-live-node --lib task7
```

预期匿名 Paper prepare 通过，credential ref 与非 Paper/Sandbox 在 builder/node runtime 前失败；现有 fenced TASK6 测试继续通过。

## Task 3: 纯命令解析与显式 paper-run dispatch

**Files:**
- Modify: `crates/worker/src/bin/trading-worker.rs`
- Modify: `crates/worker/Cargo.toml`
- Test: `crates/worker/src/bin/trading-worker.rs` 内纯 parser tests 或独立 CLI module

- [ ] **Step 1: 写命令 parser 失败测试**

覆盖：`validate-paper path` -> Validate；`paper-run path` -> PaperRun；未知 command、缺 path、多余 args -> usage error。Parser 只解析 `OsString`/字符串，不触发 IO、build 或 run。

运行：

```bash
rtk cargo test -p mountainsea-worker --features paper-live-node --bin mountainsea-trading-worker
```

预期：新 parser/API 缺失导致测试失败。

- [ ] **Step 2: 实现纯 parser 和 dispatch**

`validate-paper` 路径继续仅 parse/validate/报告，不创建 builder。`paper-run` 路径读取文件，调用安全 TOML parser/static validation，调用 `prepare_local_public_paper`，在启动前打印固定提示“Paper/Sandbox; Binance public market data; no credentials; no live execution”，将 registrations 交给 Task 1 runtime consumer。错误返回非零并只输出安全错误。

- [x] **Step 3: 验证 parser 测试**

运行上述命令，预期 parser cases 全通过。CLI 测试不得调用 paper-run runtime，也不得发出网络请求。

- [x] **Step 4: 验证无参数行为**

运行 `cargo run -p mountainsea-worker --features paper-live-node --bin mountainsea-trading-worker --`，预期只输出 usage 并非零退出；不得 build node。

## Task 4: Feature wiring 和端到端静态边界回归

**Files:**
- Modify: `crates/nautilus/Cargo.toml`
- Modify: `crates/worker/Cargo.toml`
- Modify: `crates/nautilus/src/lib.rs`
- Modify: `crates/worker/src/lib.rs`

- [ ] **Step 1: 默认构建边界检查**

运行：

```bash
rtk cargo check --workspace --all-targets --offline
rtk cargo test -p mountainsea-worker --all-targets --offline
```

预期默认 feature 不启用 TASK7 runtime/API 和 trading binary；显式启用 `paper-live-node` 可构建binary，但除显式 `paper-run` 分支外不执行节点启动。

- [x] **Step 2: Paper feature 测试**

运行：

```bash
rtk cargo test -p mountainsea-nautilus --features 'paper-live-node binance-usdm-data' --lib --offline
rtk cargo test -p mountainsea-worker --features paper-live-node --all-targets --offline
rtk cargo test -p mountainsea-strategy --offline
```

预期所有测试通过。测试进程不得启动 Binance client 或尝试网络连接。

## Task 5: 文档、审查和提交

**Files:**
- Modify: `docs/data-execution-clients/config-driven-client-builders.md`
- Modify: `docs/superpowers/specs/2026-12-13-task7-paper-run-design.md`

- [ ] **Step 1: 更新 TASK 状态和命令文档**

准确记录 `validate-paper` 仍静态且无副作用；`paper-run` 才 build/add_strategy/run 并连接公网行情。记录 Sandbox-only、无 credential refs、测试不联网；明确本实现不执行该命令，不宣称公网运行已验收。

- [x] **Step 2: 最终验证**

运行：

```bash
rtk cargo fmt --all -- --check
rtk git diff --check
rtk cargo clippy -p mountainsea-nautilus -p mountainsea-worker -p mountainsea-strategy --features mountainsea-nautilus/paper-live-node,mountainsea-nautilus/binance-usdm-data,mountainsea-worker/paper-live-node --lib --bins --tests -- -D warnings
```

并重跑 Task 4 的测试命令。Clippy 对固定 Nautilus sibling checkout 的已知 rustls deprecation warning 单独记录，不将外部 crate warning 误归为本任务告警。

- [x] **Step 3: 审查安全范围**

检查 `git diff` 确认：无 `nautilus_strategy!` 以外订单提交、无 Binance live execution factory/config 注册、无真实凭证、无 TASK8/command transport、无测试联网或测试 node start；只有显式 CLI 分支调用 runtime consumer。

- [ ] **Step 4: 提交**

```bash
git add crates/nautilus crates/worker docs/data-execution-clients/config-driven-client-builders.md docs/superpowers/specs/2026-12-13-task7-paper-run-design.md
git commit -m "feat: add explicit Paper smoke run"
```

若用户要求推送，确认 `dev` 工作树干净后推送 `origin/dev`；不得自动运行 `paper-run`。

## Spec coverage and self-review

- Explicit-only public data runtime connection: Tasks 1 and 3.
- Paper/Sandbox and no credentials: Task 2, plus Task 3 and 4 regression checks.
- Build -> add strategy -> run order and safe errors: Task 1 lifecycle tests.
- Smoke strategy has no order/subscription behavior: Task 1 review/test.
- Static validate unchanged; argument errors never start runtime: Task 3 parser tests.
- Tests remain offline and no real public data command is invoked: Tasks 4 and 5.
- No TASK8/live execution/transport scope: Task 5 diff review.
